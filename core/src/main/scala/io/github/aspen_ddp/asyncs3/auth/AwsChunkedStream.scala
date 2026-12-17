package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.US_ASCII
import java.security.MessageDigest
import java.util.Locale
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

/** What verifying an aws-chunked body's signatures needs: the request's signing key, date and scope, its (seed)
  * signature, and, for error reports, the access key id and the seed request's canonical request.
  */
final case class ChunkSigning(
  accessKeyId: String,
  signingKey: Array[Byte],
  amzDate: String,
  scope: String,
  seedSignature: String,
  canonicalRequest: String)

/** Decodes an `aws-chunked` body: `hex;chunk-signature=sig\r\n` + data + `\r\n` per chunk when `signing` is set,
  * `hex\r\n` + data + `\r\n` when not, then a final zero-size chunk, the trailer section (`name:value\r\n` lines,
  * when `trailer` is set) and an empty line (which may be missing at EOF).
  *
  * Data is returned as slices of the inner buffers (each limited to its own bytes), never copied. Each chunk's signature is checked when its last
  * byte is consumed, before the slice holding that byte is returned; the final chunk's, and the trailer's, at the
  * end. Earlier slices of a bad chunk have been returned by then, so a handler must read to the end before
  * committing. Signed data chunks other than the last are at least 8 KiB (`InvalidChunkSizeError`, at the next
  * chunk's header, as AWS); unsigned ones have no minimum. Lines are capped at 4096 bytes, the trailer section at
  * 16 lines. The sizes must add up to
  * `decodedLength` (`x-amz-decoded-content-length`). Any failure fails that read and every later one.
  */
final class AwsChunkedStream(
  inner: ByteStream,
  signing: Option[ChunkSigning],
  trailer: Option[ChecksumAlgorithm],
  decodedLength: Long)(using ExecutionContext) extends ByteStream:
  import AwsChunkedStream.*

  // Reads are sequential (ByteStream contract); each may complete on a different thread, and Future completion
  // orders them. The fields are @volatile all the same, as in PayloadSha256Stream.
  @volatile private var state: State = State.Header
  @volatile private var buf: ByteBuffer = ByteBuffer.allocate(0)
  @volatile private var failure: Option[Throwable] = None
  @volatile private var remaining = 0L // data bytes left in the current chunk
  @volatile private var total = 0L // sum of the chunk sizes so far
  @volatile private var chunks = 0 // data chunks so far
  @volatile private var lastSize = 0L // the size of the latest data chunk
  @volatile private var previous = signing.map(_.seedSignature).getOrElse("")
  @volatile private var chunkSignature = ""
  @volatile private var sawCr = false
  @volatile private var result: Option[String] = None
  private val line = new java.lang.StringBuilder
  private val chunkDigest = MessageDigest.getInstance("SHA-256")
  private val trailers = ArrayBuffer.empty[Trailer]

  /** The declared trailer's value (trimmed, as sent) once `read()` has returned `None`; `None` before then. */
  def trailerValue: Option[String] = result

  def read(): Future[Option[ByteBuffer]] =
    failure match
      case Some(e) => Future.failed(e)
      case None if state == State.Ended => Future.successful(None)
      case None => pump()

  def cancel(): Unit =
    if failure.isEmpty then failure = Some(new StreamAborted("Stream cancelled"))
    inner.cancel()

  private def pump(): Future[Option[ByteBuffer]] =
    try
      process() match
        case Some(slice) => Future.successful(Some(slice))
        case None =>
          inner.read().transformWith:
            // cancel() may have come while the inner read was pending: its failure wins over any outcome.
            case _ if failure.isDefined => Future.failed(failure.get)
            case Success(Some(b)) =>
              buf = b
              pump()
            case Success(None) =>
              try
                endOfInput()
                Future.successful(None)
              catch case NonFatal(e) => fail(e)
            case Failure(e) => fail(e)
    catch case NonFatal(e) => fail(e)

  private def fail(e: Throwable): Future[Nothing] =
    if failure.isEmpty then failure = Some(e)
    Future.failed(failure.get)

  /** Consumes the current buffer: a data slice to return, or `None` once the buffer is used up. Throws S3Errors. */
  private def process(): Option[ByteBuffer] =
    var out: Option[ByteBuffer] = None
    while out.isEmpty && buf.hasRemaining do
      state match
        case State.Data =>
          val n = math.min(remaining, buf.remaining.toLong).toInt
          // A slice of exactly n bytes: the caller owns it, and reusing it cannot reach the rest of `buf`.
          val slice = buf.slice(buf.position(), n)
          buf.position(buf.position() + n)
          chunkDigest.update(slice.duplicate())
          remaining -= n
          if remaining == 0 then
            verifyChunk(SigV4.hex(chunkDigest.digest()))
            state = State.DataCrlf
          out = Some(slice)
        case State.Drain | State.Ended => throw malformed
        case _ => lineByte(buf.get())
    out

  private def lineByte(b: Byte): Unit =
    if sawCr then
      if b != '\n' then throw malformed
      sawCr = false
      val s = line.toString
      line.setLength(0)
      handleLine(s)
    else if b == '\r' then sawCr = true
    else if b == '\n' then throw malformed
    else
      if line.length >= MaxLine then throw malformed
      line.append((b & 0xFF).toChar)

  private def handleLine(s: String): Unit =
    state match
      case State.Header => header(s)
      case State.DataCrlf =>
        if s.nonEmpty then throw malformed
        state = State.Header
      case State.Trailer =>
        if s.isEmpty then
          finishTrailers()
          state = State.Drain
        else
          if trailers.size >= MaxTrailerLines then throw S3Error.MalformedTrailerError()
          val colon = s.indexOf(':')
          if colon <= 0 then throw S3Error.MalformedTrailerError()
          val sentName = s.substring(0, colon)
          trailers += Trailer(sentName.trim.toLowerCase(Locale.ROOT), sentName, s.substring(colon + 1))
      case _ => throw malformed

  private def header(s: String): Unit =
    val (hex, sig) = (signing, s) match
      case (Some(_), SignedHeader(h, g)) => (h, g)
      case (None, UnsignedHeader(h)) => (h, "")
      case _ => throw malformed
    val size = java.lang.Long.parseUnsignedLong(hex, 16)
    chunkSignature = sig
    if size == 0 then
      if total != decodedLength then throw wrongLength
      verifyChunk(SigV4.EmptySha256)
      state = State.Trailer
    else
      // A signed chunk may be under 8 KiB only if it is the last: known once another data chunk follows it.
      if signing.isDefined && chunks > 0 && lastSize < MinSignedChunk then
        throw S3Error.InvalidChunkSizeError(chunks, lastSize)
      if java.lang.Long.compareUnsigned(size, decodedLength - total) > 0 then throw wrongLength
      chunks += 1
      lastSize = size
      total += size
      remaining = size
      state = State.Data

  private def verifyChunk(dataSha256Hex: String): Unit =
    signing.foreach: s =>
      val sts = SigV4.chunkStringToSign(s.amzDate, s.scope, previous, dataSha256Hex)
      previous = check(s, sts, chunkSignature)

  /** The expected signature of `sts`, if `sent` matches it (compared in constant time, case-insensitively). */
  private def check(s: ChunkSigning, sts: String, sent: String): String =
    val expected = SigV4.signature(s.signingKey, sts)
    if !matches(expected, sent) then throw S3Error.SignatureDoesNotMatch(s.accessKeyId, sts, sent, s.canonicalRequest)
    expected

  private def matches(expected: String, sent: String): Boolean =
    MessageDigest.isEqual(expected.getBytes(US_ASCII), sent.toLowerCase(Locale.ROOT).getBytes(US_ASCII))

  private def finishTrailers(): Unit =
    val signed = signing.filter(_ => trailer.isDefined)
    val expected = trailer.map(_.headerName).toSeq ++ signed.map(_ => TrailerSignature)
    if trailers.map(_.name).sorted != expected.sorted then throw S3Error.MalformedTrailerError()
    signed.foreach: s =>
      // AWS's canonical form (lowercase name, trimmed value) or the lines exactly as sent (as rgw signs them).
      // SDKs send no spaces and lowercase names, so the two agree; either needs the secret key.
      val signedLines = trailers.filter(_.name != TrailerSignature).sortBy(_.name)
      val canonical = signedLines.map(t => s"${t.name}:${t.value}\n").mkString
      val asSent = signedLines.map(t => s"${t.sentName}:${t.sentValue}\n").mkString
      val sent = trailers.collectFirst { case t if t.name == TrailerSignature => t.value }.get
      val sts = SigV4.trailerStringToSign(s.amzDate, s.scope, previous, canonical)
      val asSentSts = SigV4.trailerStringToSign(s.amzDate, s.scope, previous, asSent)
      if !matches(SigV4.signature(s.signingKey, asSentSts), sent) then check(s, sts, sent)
    result = trailer.flatMap(t => trailers.collectFirst { case l if l.name == t.headerName => l.value })

  private def endOfInput(): Unit =
    state match
      case State.Drain =>
        state = State.Ended
      case State.Trailer if line.length == 0 && !sawCr =>
        finishTrailers()
        state = State.Ended
      case _ => throw S3Error.IncompleteBody()

object AwsChunkedStream:
  private val MaxLine = 4096
  private val MaxTrailerLines = 16
  private val TrailerSignature = "x-amz-trailer-signature"
  private val SignedHeader = "([0-9a-fA-F]{1,16});chunk-signature=([0-9a-fA-F]{64})".r
  private val UnsignedHeader = "([0-9a-fA-F]{1,16})".r
  /** The least size of a signed chunk other than the last data chunk (AWS's `InvalidChunkSizeError`). */
  val MinSignedChunk = 8192L

  /** A trailer line: its name lowercased and trimmed, and its name and value exactly as sent. */
  private final case class Trailer(name: String, sentName: String, sentValue: String):
    def value: String = sentValue.trim

  private enum State:
    case Header, Data, DataCrlf, Trailer, Drain, Ended

  private def malformed = S3Error.InvalidRequest("The aws-chunked body is malformed.")
  private def wrongLength =
    S3Error.IncompleteBody("The decoded length of the aws-chunked body does not match x-amz-decoded-content-length.")
