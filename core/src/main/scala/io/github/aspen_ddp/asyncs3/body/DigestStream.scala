package io.github.aspen_ddp.asyncs3.body

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.Base64
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

/** What a body's digests came to: its length, its MD5 (for the ETag) and its checksum: the one the client sent or
  * asked for, or, with `checksumDefaulted`, one the server chose because the client sent none (CRC64NVME for
  * PutObject and UploadPart, as S3 does).
  */
final case class BodyDigests(length: Long, md5: Array[Byte], checksum: Option[(ChecksumAlgorithm, Array[Byte])],
  checksumDefaulted: Boolean = false):
  def md5Hex: String = md5.map(b => f"${b & 0xFF}%02x").mkString
  def checksumBase64: Option[String] = checksum.map((alg, d) => alg.encode(d))

object BodyDigests:
  /** Those of a body held in memory that was sent without a checksum: its MD5 and, defaulted, its CRC64NVME. */
  def of(bytes: Array[Byte]): BodyDigests =
    val checksum = ChecksumAlgorithm.CRC64NVME.newDigest()
    checksum.update(ByteBuffer.wrap(bytes))
    BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes),
      Some(ChecksumAlgorithm.CRC64NVME -> checksum.result()), checksumDefaulted = true)

/** A checksum sent as a trailer of an aws-chunked body: `value` is the trailer as sent, readable once the stream
  * carrying it has ended.
  */
final case class TrailingChecksum(algorithm: ChecksumAlgorithm, value: () => Option[String])

/** Passes `inner` through unchanged while computing its length, MD5 and (if set) `checksum`. At the first end of
  * stream it verifies `contentMd5` and the `expected` checksum; a failure fails that read, every later one and
  * [[digests]]. Otherwise `digests` completes with the values. It completes only if the body is read to its end.
  */
final class DigestStream(
  inner: ByteStream,
  contentMd5: Option[Array[Byte]],
  checksum: Option[ChecksumAlgorithm],
  expected: Option[DigestStream.Expected],
  defaulted: Boolean = false)(using ExecutionContext) extends ByteStream:
  import DigestStream.Expected

  private val md5 = MessageDigest.getInstance("MD5")
  private val digest = checksum.map(_.newDigest())
  private val promise = Promise[BodyDigests]()
  // Reads are sequential (ByteStream contract); @volatile because each may complete on a different thread.
  @volatile private var length = 0L
  @volatile private var finished = false
  @volatile private var failure: Option[Throwable] = None

  def digests: Future[BodyDigests] = promise.future

  def read(): Future[Option[ByteBuffer]] =
    failure match
      case Some(e) => Future.failed(e)
      case None =>
        val next =
          try inner.read()
          catch case NonFatal(e) => Future.failed(e)
        next.transform:
          // cancel() may have come while the inner read was pending: its failure wins over any outcome.
          case _ if failure.isDefined => Failure(failure.get)
          case Success(Some(buf)) =>
            md5.update(buf.duplicate())
            digest.foreach(_.update(buf))
            length += buf.remaining()
            Success(Some(buf))
          case Success(None) if !finished =>
            finished = true
            verify() match
              case Left(e) => fail(e); Failure(e)
              case Right(d) => promise.trySuccess(d); Success(None)
          case Success(None) => Success(None)
          case Failure(e) => fail(e); Failure(e)

  def cancel(): Unit =
    fail(new StreamAborted("Stream cancelled"))
    inner.cancel()

  private def fail(e: Throwable): Unit =
    if failure.isEmpty then failure = Some(e)
    promise.tryFailure(e)

  private def verify(): Either[S3Error, BodyDigests] =
    val md5Result = md5.digest()
    val computed = digest.map(_.result())
    def same(a: Array[Byte], b: Array[Byte]) = MessageDigest.isEqual(a, b)
    for
      _ <- contentMd5 match
        case Some(m) if !same(m, md5Result) => Left(S3Error.BadDigest())
        case _ => Right(())
      sent <- expected match
        case None => Right(None)
        case Some(Expected.Header(v)) => Right(Some(v))
        case Some(Expected.Trailer(header, value)) =>
          value() match
            case None => Left(S3Error.MalformedTrailerError())
            case Some(v) =>
              checksum.flatMap(_.parse(v))
                .toRight(S3Error.BadDigest(s"Value for $header trailing header is invalid."))
                .map(Some(_))
      _ <- (checksum, computed, sent) match
        case (Some(alg), Some(c), Some(s)) if !same(c, s) =>
          Left(S3Error.BadDigest(s"The ${alg.name} you specified did not match the calculated checksum."))
        case _ => Right(())
    yield BodyDigests(length, md5Result, checksum.zip(computed), defaulted && computed.isDefined)

object DigestStream:
  /** The checksum the client sent: in a header (already decoded), or in a trailer read at end of stream. */
  enum Expected:
    case Header(value: Array[Byte])
    case Trailer(header: String, value: () => Option[String])

/** Builds a request body's [[DigestStream]] from its checksum headers (and trailer, if any). With
  * `bodyChecksumHeaders` false (CompleteMultipartUpload, whose `x-amz-checksum-*` header is the whole object's),
  * the `x-amz-checksum-*` and `x-amz-sdk-checksum-algorithm` headers are not applied to the body; `Content-MD5` and
  * a trailer still are. `defaultChecksum` is computed (unchecked, and marked defaulted) when the request names no
  * checksum.
  */
object RequestBody:
  import S3Error.*

  private val SdkAlgorithm = "x-amz-sdk-checksum-algorithm"

  def prepare(headers: Headers, body: ByteStream, trailing: Option[TrailingChecksum],
    bodyChecksumHeaders: Boolean = true, defaultChecksum: Option[ChecksumAlgorithm] = None)(using ExecutionContext)
    : Either[S3Error, DigestStream] =
    val checksumHeaders =
      if !bodyChecksumHeaders then Nil
      else ChecksumAlgorithm.values.toSeq.flatMap(a => headers.get(a.headerName).map(a -> _))
    val sdkAlgorithm = if bodyChecksumHeaders then headers.get(SdkAlgorithm) else None
    for
      md5 <- headers.get("Content-MD5") match
        case None => Right(None)
        case Some(v) =>
          // Canonical Base64 only: unused bits in the last character must be zero.
          (try Some(Base64.getDecoder.decode(v)) catch case _: IllegalArgumentException => None)
            .filter(d => d.length == 16 && Base64.getEncoder.encodeToString(d) == v)
            .map(Some(_)).toRight(InvalidDigest())
      _ <- Either.cond(checksumHeaders.size + trailing.size <= 1, (),
        InvalidRequest("Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed."))
      fromHeader <- checksumHeaders.headOption match
        case None => Right(None)
        case Some((alg, v)) =>
          alg.parse(v).map(d => Some(alg -> DigestStream.Expected.Header(d)))
            // BadDigest, as rgw answers (AWS does not document this case).
            .toRight(S3Error.BadDigest(s"Value for ${alg.headerName} header is invalid."))
      chosen = fromHeader.orElse(trailing.map(t =>
        t.algorithm -> DigestStream.Expected.Trailer(t.algorithm.headerName, t.value)))
      _ <- sdkAlgorithm match
        case None => Right(())
        case Some(v) =>
          ChecksumAlgorithm.fromName(v.trim) match
            case None => Left(InvalidRequest("Value for x-amz-sdk-checksum-algorithm header is invalid."))
            case Some(alg) if chosen.map(_._1).contains(alg) => Right(())
            case Some(_) =>
              Left(InvalidRequest("x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* " +
                "or x-amz-trailer headers were found."))
    yield chosen match
      case Some((alg, expected)) => DigestStream(body, md5, Some(alg), Some(expected))
      case None => DigestStream(body, md5, defaultChecksum, None, defaulted = defaultChecksum.isDefined)
