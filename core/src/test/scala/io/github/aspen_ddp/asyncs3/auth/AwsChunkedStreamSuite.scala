package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm.*
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

class AwsChunkedStreamSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def await[T](f: Future[T]): T = Await.result(f, 10.seconds)
  private def b(s: String) = s.getBytes(ISO_8859_1)

  // AWS's aws-chunked example: keys, seed and signatures as published (checked in Python).
  private val Key = SigV4.signingKey("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "20130524", "us-east-1", "s3")
  private val AmzDate = "20130524T000000Z"
  private val Scope = "20130524/us-east-1/s3/aws4_request"
  private val Seed = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"
  private val Sig1 = "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648"
  private val Sig2 = "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497"
  private val SigFinal = "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9"
  private val TrailerSig = "838d1eeafd0ec086f3e98ef47cfb73e3cf6fea3c489e22a61089fa643e8b4b61"
  private val Signing = ChunkSigning("AKIAIOSFODNN7EXAMPLE", Key, AmzDate, Scope, Seed, "the canonical request")
  private val Data1 = Array.fill(65536)('a'.toByte)
  private val Data2 = Array.fill(1024)('a'.toByte)
  private val Decoded = 66560L

  private def chunks(tail: String): Array[Byte] =
    b(s"10000;chunk-signature=$Sig1\r\n") ++ Data1 ++ b(s"\r\n400;chunk-signature=$Sig2\r\n") ++ Data2 ++
      b(s"\r\n0;chunk-signature=$SigFinal\r\n$tail")
  private val AwsExample = chunks("\r\n")
  private val SignedTrailer =
    chunks(s"x-amz-checksum-crc32c:sOO8/Q==\r\nx-amz-trailer-signature:$TrailerSig\r\n\r\n")
  private def unsignedTrailer(tail: String) =
    b("10000\r\n") ++ Data1 ++ b("\r\n400\r\n") ++ Data2 ++ b(s"\r\n0\r\n$tail")

  /** The encoding split at `cuts` (sorted offsets). */
  private def pieces(bytes: Array[Byte], cuts: Seq[Int]): Seq[Array[Byte]] =
    val bounds = (0 +: cuts.filter(c => c > 0 && c < bytes.length).distinct.sorted) :+ bytes.length
    bounds.sliding(2).map(p => bytes.slice(p(0), p(1))).toSeq

  private final case class Outcome(data: Array[Byte], end: Try[Unit], stream: AwsChunkedStream)

  private def run(s: AwsChunkedStream): Outcome =
    val out = new ByteArrayOutputStream()
    def loop(): Try[Unit] =
      Try(await(s.read())) match
        case Success(Some(buf)) =>
          assert(buf.remaining() > 0)
          val a = new Array[Byte](buf.remaining()); buf.get(a); out.write(a); loop()
        case Success(None) => Success(())
        case Failure(e) => Failure(e)
    val end = loop()
    Outcome(out.toByteArray, end, s)

  private def decode(bytes: Array[Byte], cuts: Seq[Int] = Nil, signing: Option[ChunkSigning] = Some(Signing),
    trailer: Option[ChecksumAlgorithm] = None, decoded: Long = Decoded): Outcome =
    run(AwsChunkedStream(ByteStream(pieces(bytes, cuts)*), signing, trailer, decoded))

  private def assertOk(o: Outcome, expected: Array[Byte]): Unit =
    assert(o.end.isSuccess, o.end)
    assert(o.data.sameElements(expected), s"${o.data.length} bytes")
    assert(await(o.stream.read()).isEmpty)

  /** The outcome failed with `check`, and the next read fails the same way. */
  private def assertFails(o: Outcome)(check: PartialFunction[Throwable, Boolean]): Unit =
    assert(o.end.isFailure, "expected a failure")
    val e = o.end.failed.get
    assert(check.applyOrElse(e, _ => false), e)
    val again = Try(await(o.stream.read()))
    assert(again.isFailure && check.applyOrElse(again.failed.get, _ => false), again)

  private val Malformed: PartialFunction[Throwable, Boolean] =
    case e: S3Error.InvalidRequest => e.getMessage == "The aws-chunked body is malformed."
  private val Incomplete: PartialFunction[Throwable, Boolean] =
    case e: S3Error.IncompleteBody => e.getMessage == S3Error.IncompleteBody().getMessage
  private val WrongLength: PartialFunction[Throwable, Boolean] =
    case e: S3Error.IncompleteBody =>
      e.getMessage == "The decoded length of the aws-chunked body does not match x-amz-decoded-content-length."
  private val BadTrailer: PartialFunction[Throwable, Boolean] =
    case _: S3Error.MalformedTrailerError => true
  private val BadSignature: PartialFunction[Throwable, Boolean] =
    case _: S3Error.SignatureDoesNotMatch => true

  private val All = Data1 ++ Data2

  test("AWS example in one buffer"):
    assert(AwsExample.length == 66824)
    assertOk(decode(AwsExample), All)

  test("AWS example split every 997 bytes"):
    assertOk(decode(AwsExample, 997 until AwsExample.length by 997), All)

  test("AWS example split around every CRLF and semicolon"):
    val marks = AwsExample.indices.filter(i => AwsExample(i) == '\r' || AwsExample(i) == ';')
      .filter(i => i < 100 || i > 65500)
    assertOk(decode(AwsExample, marks.flatMap(i => Seq(i, i + 1, i + 2))), All)

  test("signed trailer"):
    val o = decode(SignedTrailer, 997 until SignedTrailer.length by 997, trailer = Some(CRC32C))
    assertOk(o, All)
    assert(o.stream.trailerValue == Some("sOO8/Q=="))

  test("trailerValue is None before the end"):
    val s = AwsChunkedStream(ByteStream(SignedTrailer), Some(Signing), Some(CRC32C), Decoded)
    assert(s.trailerValue.isEmpty)
    await(s.read())
    assert(s.trailerValue.isEmpty)

  test("unsigned trailer, mixed-case name and a space after the colon"):
    val o = decode(unsignedTrailer("X-Amz-Checksum-Crc32c: sOO8/Q==\r\n\r\n"), signing = None, trailer = Some(CRC32C))
    assertOk(o, All)
    assert(o.stream.trailerValue == Some("sOO8/Q=="))

  test("unsigned trailer without the final CRLF"):
    val o = decode(unsignedTrailer("x-amz-checksum-crc32c:sOO8/Q==\r\n"), signing = None, trailer = Some(CRC32C))
    assertOk(o, All)
    assert(o.stream.trailerValue == Some("sOO8/Q=="))

  test("signed body without the final CRLF"):
    assertOk(decode(chunks("")), All)

  test("every split position of a small body"):
    val body = b("3\r\nabc\r\n0\r\nx-amz-checksum-crc32:wrong-but-unchecked\r\n\r\n")
    for cut <- 0 to body.length do
      val o = decode(body, Seq(cut), signing = None, trailer = Some(CRC32), decoded = 3)
      assertOk(o, b("abc"))
      assert(o.stream.trailerValue == Some("wrong-but-unchecked"), cut)
    val o = decode(body, 1 until body.length, signing = None, trailer = Some(CRC32), decoded = 3)
    assertOk(o, b("abc"))
    assert(o.stream.trailerValue == Some("wrong-but-unchecked"))

  test("a flipped byte in chunk 2 fails when its last byte is reached, after chunk 1 passed"):
    val bad = AwsExample.clone()
    val chunk2Data = AwsExample.length - Data2.length - s"\r\n0;chunk-signature=$SigFinal\r\n\r\n".length
    bad(chunk2Data + 10) = 'b'
    val o = decode(bad)
    assert(o.data.length == 65536)
    assertFails(o):
      case e: S3Error.SignatureDoesNotMatch =>
        e.extraFields.toMap.get("StringToSign").exists(_.contains(Sig1)) &&
          e.extraFields.toMap.get("SignatureProvided").contains(Sig2) &&
          e.extraFields.toMap.get("CanonicalRequest").contains("the canonical request")

  test("swapped chunks fail"):
    def sig(prev: String, data: String) =
      SigV4.signature(Key, SigV4.chunkStringToSign(AmzDate, Scope, prev, SigV4.sha256Hex(b(data))))
    val (d1, d2) = ("a" * 8192, "b" * 8192)
    val s1 = sig(Seed, d1)
    val s2 = sig(s1, d2)
    val fin = SigV4.signature(Key, SigV4.chunkStringToSign(AmzDate, Scope, s2, SigV4.EmptySha256))
    val good = b(s"2000;chunk-signature=$s1\r\n$d1\r\n2000;chunk-signature=$s2\r\n$d2\r\n0;chunk-signature=$fin\r\n\r\n")
    assertOk(decode(good, decoded = 16384), b(d1 + d2))
    val swapped = b(s"2000;chunk-signature=$s2\r\n$d2\r\n2000;chunk-signature=$s1\r\n$d1\r\n0;chunk-signature=$fin\r\n\r\n")
    assertFails(decode(swapped, decoded = 16384))(BadSignature)

  /** A validly signed body of `data` chunks, then the final chunk. */
  private def signedChunks(data: Seq[Array[Byte]]): Array[Byte] =
    val out = new ByteArrayOutputStream()
    var prev = Seed
    for d <- data :+ Array.emptyByteArray do
      prev = SigV4.signature(Key, SigV4.chunkStringToSign(AmzDate, Scope, prev, SigV4.sha256Hex(d)))
      out.write(b(s"${d.length.toHexString};chunk-signature=$prev\r\n")); out.write(d); out.write(b("\r\n"))
    out.toByteArray

  test("a signed chunk under 8 KiB that is not the last is InvalidChunkSizeError, at the next chunk's header"):
    val small = signedChunks(Seq(b("abcd"), Array.fill(9000)('x'.toByte)))
    val o = decode(small, decoded = 9004)
    assert(o.data.sameElements(b("abcd")))
    assertFails(o):
      case e: S3Error.InvalidChunkSizeError =>
        e.status == 403 && e.getMessage == "Only the last chunk is allowed to have a size less than 8192 bytes" &&
          e.extraFields == Seq("Chunk" -> "1", "BadChunkSize" -> "4")
    val third = signedChunks(Seq(Array.fill(8192)('x'.toByte), b("ab"), b("cd")))
    assertFails(decode(third, decoded = 8196)):
      case e: S3Error.InvalidChunkSizeError => e.extraFields == Seq("Chunk" -> "2", "BadChunkSize" -> "2")

  test("signed chunks of 8 KiB and a smaller last one pass; unsigned chunks have no minimum"):
    val ok = Array.fill(8192)('x'.toByte) ++ b("tail")
    assertOk(decode(signedChunks(Seq(ok.take(8192), b("tail"))), decoded = ok.length), ok)
    assertOk(decode(signedChunks(Seq(b("only"))), decoded = 4), b("only"))
    assertOk(decode(b("2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n"), signing = None, decoded = 4), b("abcd"))

  test("a wrong final chunk signature"):
    val bad = b(new String(AwsExample, ISO_8859_1).replace(s"0;chunk-signature=$SigFinal", "0;chunk-signature=" + "0" * 64))
    val o = decode(bad)
    assert(o.data.length == 66560)
    assertFails(o)(BadSignature)

  test("a wrong trailer signature"):
    val bad = chunks(s"x-amz-checksum-crc32c:sOO8/Q==\r\nx-amz-trailer-signature:${"1" * 64}\r\n\r\n")
    assertFails(decode(bad, trailer = Some(CRC32C)))(BadSignature)

  test("a tampered trailer value fails the trailer signature"):
    val bad = chunks(s"x-amz-checksum-crc32c:AAAAAA==\r\nx-amz-trailer-signature:$TrailerSig\r\n\r\n")
    assertFails(decode(bad, trailer = Some(CRC32C)))(BadSignature)

  test("signed trailer without its signature line"):
    assertFails(decode(chunks("x-amz-checksum-crc32c:sOO8/Q==\r\n\r\n"), trailer = Some(CRC32C)))(BadTrailer)

  test("trailer problems are MalformedTrailerError"):
    val unsigned = (tail: String, t: Option[ChecksumAlgorithm]) =>
      decode(unsignedTrailer(tail), signing = None, trailer = t)
    assertFails(unsigned("x-amz-checksum-crc32c:sOO8/Q==\r\n\r\n", None))(BadTrailer)
    assertFails(decode(chunks("x-amz-checksum-crc32c:sOO8/Q==\r\n\r\n")))(BadTrailer)
    assertFails(unsigned("x-amz-checksum-crc32:sOO8/Q==\r\n\r\n", Some(CRC32C)))(BadTrailer)
    assertFails(unsigned("x-amz-checksum-crc32c:a\r\nx-amz-checksum-crc32c:b\r\n\r\n", Some(CRC32C)))(BadTrailer)
    assertFails(unsigned("\r\n", Some(CRC32C)))(BadTrailer)
    assertFails(unsigned("no colon here\r\n\r\n", Some(CRC32C)))(BadTrailer)
    assertFails(unsigned("x-amz-checksum-crc32c:sOO8/Q==\r\n" + "x-amz-meta-a:b\r\n" * 16 + "\r\n", Some(CRC32C)))(
      BadTrailer)

  test("EOF before the framing is complete is IncompleteBody"):
    val u = (s: String) => decode(b(s), signing = None, decoded = 3)
    assertFails(u("3\r\nab"))(Incomplete)
    assertFails(u("3\r"))(Incomplete)
    assertFails(u("3\r\nabc\r\n"))(Incomplete)
    assertFails(u("3\r\nabc\r"))(Incomplete)
    assertFails(u(""))(Incomplete)
    assertFails(decode(b("3\r\nabc\r\n0\r\nx-amz-checksum-crc32:abc"), signing = None, trailer = Some(CRC32),
      decoded = 3))(Incomplete)

  test("a chunk past x-amz-decoded-content-length fails at its header"):
    val o = decode(AwsExample, decoded = 66559)
    assert(o.data.length == 65536)
    assertFails(o)(WrongLength)

  test("a final chunk short of x-amz-decoded-content-length fails"):
    val o = decode(AwsExample, decoded = 66561)
    assert(o.data.length == 66560)
    assertFails(o)(WrongLength)

  test("a 16-digit size beyond Long is a length error, not an overflow"):
    assertFails(decode(b("ffffffffffffffff\r\nabc"), signing = None, decoded = 3))(WrongLength)

  test("malformed framing is InvalidRequest"):
    val u = (s: String) => decode(b(s), signing = None, decoded = 3)
    assertFails(u("zz\r\nabc\r\n0\r\n\r\n"))(Malformed)
    assertFails(decode(b("10000;chunk-signature=short\r\n")))(Malformed)
    assertFails(decode(b(s"10000\r\n")))(Malformed)
    assertFails(u(s"3;chunk-signature=$Sig1\r\nabc\r\n0\r\n\r\n"))(Malformed)
    assertFails(u("3\r\nabcX\r\n0\r\n\r\n"))(Malformed)
    assertFails(u("00000000000000003\r\nabc\r\n0\r\n\r\n"))(Malformed)
    assertFails(u("3\r\nabc\r\n0\r\n\r\nextra"))(Malformed)
    assertFails(u("3\nabc\r\n0\r\n\r\n"))(Malformed)
    assertFails(u("3\r\nabc\r\n0\r\n\n"))(Malformed)

  test("an endless line fails at 4096 bytes without waiting for more input"):
    val never = Promise[Option[ByteBuffer]]()
    val inner = new ByteStream:
      private var n = 0
      def read(): Future[Option[ByteBuffer]] =
        if n < 5000 then
          n += 1
          Future.successful(Some(ByteBuffer.wrap(b("1"))))
        else never.future
      def cancel(): Unit = ()
    assertFails(run(AwsChunkedStream(inner, None, None, 3)))(Malformed)

  test("cancel cancels the inner stream"):
    val inner = ByteStream(AwsExample)
    val s = AwsChunkedStream(inner, Some(Signing), None, Decoded)
    s.cancel()
    assert(Try(await(inner.read())).failed.get.isInstanceOf[StreamAborted])
    assert(Try(await(s.read())).failed.get.isInstanceOf[StreamAborted])

  test("returned slices own only their bytes: reusing one cannot touch the rest of the body"):
    val s = AwsChunkedStream(ByteStream(AwsExample), Some(Signing), None, Decoded)
    val out = new ByteArrayOutputStream()
    def loop(): Unit =
      await(s.read()) match
        case Some(buf) =>
          assert(buf.capacity() == buf.remaining() && buf.position() == 0)
          val a = new Array[Byte](buf.remaining()); buf.get(a); out.write(a)
          // A caller may reuse the buffer it was given.
          buf.clear()
          while buf.hasRemaining do buf.put('z'.toByte)
          loop()
        case None => ()
    loop()
    assert(out.toByteArray.sameElements(All))

  // A trailer signature over `canonical` exactly as given, hashed byte for byte (one char per byte).
  private def trailerSig(canonical: String): String =
    SigV4.signature(Key, s"AWS4-HMAC-SHA256-TRAILER\n$AmzDate\n$Scope\n$SigFinal\n" +
      SigV4.sha256Hex(canonical.getBytes(ISO_8859_1)))

  test("trailer bytes above 0x7F are signed as the bytes sent"):
    val o = decode(chunks(s"x-amz-checksum-crc32c:\u00e9\r\nx-amz-trailer-signature:" +
      trailerSig("x-amz-checksum-crc32c:\u00e9\n") + "\r\n\r\n"), trailer = Some(CRC32C))
    assertOk(o, All)
    assert(o.stream.trailerValue == Some("\u00e9"))

  test("a trailer signed as sent verifies, as rgw signs it, as does one signed in canonical form"):
    val asSent = Seq("x-amz-checksum-crc32c: sOO8/Q==", "X-Amz-Checksum-Crc32c:sOO8/Q==", "x-amz-checksum-crc32c:sOO8/Q== ")
    for line <- asSent do
      val o = decode(chunks(s"$line\r\nx-amz-trailer-signature:${trailerSig(line + "\n")}\r\n\r\n"), trailer = Some(CRC32C))
      assertOk(o, All)
      assert(o.stream.trailerValue == Some("sOO8/Q=="), line)
      // The canonical form (lowercase name, trimmed value) verifies too.
      assertOk(decode(chunks(s"$line\r\nx-amz-trailer-signature:$TrailerSig\r\n\r\n"), trailer = Some(CRC32C)), All)

  /** An inner stream: the first read yields `first`, the second stays pending on `pending`. */
  private class PendingSecond(first: Array[Byte], pending: Promise[Option[ByteBuffer]]) extends ByteStream:
    @volatile private var reads = 0
    def read(): Future[Option[ByteBuffer]] =
      reads += 1
      if reads == 1 then Future.successful(Some(ByteBuffer.wrap(first))) else pending.future
    def cancel(): Unit = () // completes nothing: a third-party stream may let a pending read succeed

  test("a read pending at cancel() fails with StreamAborted even if the inner read then succeeds"):
    val pending = Promise[Option[ByteBuffer]]()
    val s = AwsChunkedStream(PendingSecond(b("0\r\n\r\n"), pending), None, None, 0)
    val r = s.read()
    Thread.sleep(50)
    s.cancel()
    pending.success(None)
    assert(Try(await(r)).failed.toOption.exists(_.isInstanceOf[StreamAborted]))
    assert(Try(await(s.read())).failed.toOption.exists(_.isInstanceOf[StreamAborted]))

  test("an inner read that throws fails the read, and every later one, without escaping"):
    val boom = new IllegalStateException("boom")
    @volatile var calls = 0
    val inner = new ByteStream:
      def read(): Future[Option[ByteBuffer]] = { calls += 1; throw boom }
      def cancel(): Unit = ()
    val s = AwsChunkedStream(inner, None, None, 3)
    val first = Try(s.read())
    assert(first.isSuccess, "read() threw instead of returning a failed future")
    assert(Try(await(first.get)).failed.get eq boom)
    assert(Try(await(s.read())).failed.get eq boom)
    assert(calls == 1)
