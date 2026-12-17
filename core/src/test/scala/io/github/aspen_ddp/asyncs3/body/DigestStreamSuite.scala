package io.github.aspen_ddp.asyncs3.body

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.Try

class DigestStreamSuite extends AnyFunSuite:
  import ChecksumAlgorithm.*
  import DigestStream.Expected

  given ExecutionContext = ExecutionContext.global

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)
  private def b(s: String) = s.getBytes(UTF_8)
  private def b64(s: String) = Base64.getDecoder.decode(s)
  private def str(buf: ByteBuffer): String =
    val a = new Array[Byte](buf.remaining()); buf.get(a); new String(a, UTF_8)

  private val md5Digits = b64("JfnnlDI7RTiF9RgfG2JNCw==") // MD5 of 123456789
  private val wrongMd5 = b64("1B2M2Y8AsgTpgAmY7PhCfg==") // MD5 of the empty string

  /** Reads to the end; returns the text read and the end-of-stream outcome. */
  private def drain(s: ByteStream): (String, Try[Unit]) =
    val sb = new StringBuilder
    def loop(): Try[Unit] =
      Try(await(s.read())) match
        case scala.util.Success(Some(buf)) => sb.append(str(buf)); loop()
        case scala.util.Success(None) => scala.util.Success(())
        case scala.util.Failure(e) => scala.util.Failure(e)
    val r = loop()
    (sb.toString, r)

  test("passes bytes through and computes MD5, length and the checksum"):
    val s = DigestStream(ByteStream(b("1234"), b("56789")), None, Some(CRC32), None)
    val (text, end) = drain(s)
    assert(text == "123456789" && end.isSuccess)
    assert(await(s.read()).isEmpty)
    val d = await(s.digests)
    assert(d.length == 9)
    assert(d.md5.toSeq == md5Digits.toSeq)
    assert(d.md5Hex == "25f9e794323b453885f5181f1b624d0b")
    assert(d.checksumBase64 == Some("y/Q5Jg=="))
    assert(d.checksum.map(_._1) == Some(CRC32))

  test("MD5 only when no checksum is requested"):
    val s = DigestStream(ByteStream(Array.fill(66560)('a'.toByte)), None, None, None)
    drain(s)
    val d = await(s.digests)
    assert(Base64.getEncoder.encodeToString(d.md5) == "2g0uF81ajxRjPGtK661+Ag==")
    assert(d.checksum.isEmpty && d.checksumBase64.isEmpty)

  test("empty body"):
    val s = DigestStream(ByteStream.empty, Some(b64("1B2M2Y8AsgTpgAmY7PhCfg==")), None, None)
    assert(await(s.read()).isEmpty)
    assert(await(s.digests).length == 0)

  test("matching Content-MD5 and header checksum succeed"):
    val s = DigestStream(ByteStream(b("123456789")), Some(md5Digits), Some(SHA256),
      Some(Expected.Header(b64("FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="))))
    assert(drain(s)._2.isSuccess)
    assert(await(s.digests).checksumBase64 == Some("FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="))

  private def assertFailsAtEnd(s: DigestStream)(check: Throwable => Boolean): Unit =
    val (text, end) = drain(s)
    assert(text == "123456789")
    assert(end.isFailure && check(end.failed.get), end)
    val again = Try(await(s.read()))
    assert(again.isFailure && check(again.failed.get), again)
    val d = Try(await(s.digests))
    assert(d.isFailure && check(d.failed.get), d)

  test("a wrong Content-MD5 is BadDigest"):
    assertFailsAtEnd(DigestStream(ByteStream(b("1234"), b("56789")), Some(wrongMd5), None, None)):
      case e: S3Error.BadDigest => e.getMessage == "The Content-MD5 you specified did not match what we received."
      case _ => false

  test("a wrong header checksum is BadDigest naming the algorithm"):
    assertFailsAtEnd(DigestStream(ByteStream(b("123456789")), None, Some(CRC32), Some(Expected.Header(b64("AAAAAA=="))))):
      case e: S3Error.BadDigest => e.getMessage == "The CRC32 you specified did not match the calculated checksum."
      case _ => false

  test("Content-MD5 is checked before the checksum"):
    assertFailsAtEnd(DigestStream(ByteStream(b("123456789")), Some(wrongMd5), Some(CRC32),
      Some(Expected.Header(b64("AAAAAA=="))))):
      case e: S3Error.BadDigest => e.getMessage.contains("Content-MD5")
      case _ => false

  test("a trailer that never arrived is MalformedTrailerError"):
    assertFailsAtEnd(DigestStream(ByteStream(b("123456789")), None, Some(CRC32),
      Some(Expected.Trailer("x-amz-checksum-crc32", () => None)))):
      case _: S3Error.MalformedTrailerError => true
      case _ => false

  test("an invalid trailer value is BadDigest (as rgw)"):
    assertFailsAtEnd(DigestStream(ByteStream(b("123456789")), None, Some(CRC32),
      Some(Expected.Trailer("x-amz-checksum-crc32", () => Some("rosUhgp5mIg="))))):
      case e: S3Error.BadDigest => e.getMessage == "Value for x-amz-checksum-crc32 trailing header is invalid."
      case _ => false

  test("a wrong trailer value is BadDigest"):
    assertFailsAtEnd(DigestStream(ByteStream(b("123456789")), None, Some(CRC64NVME),
      Some(Expected.Trailer("x-amz-checksum-crc64nvme", () => Some("AAAAAAAAAAA="))))):
      case e: S3Error.BadDigest => e.getMessage == "The CRC64NVME you specified did not match the calculated checksum."
      case _ => false

  test("the trailer value is read only at end of stream"):
    @volatile var trailer: Option[String] = None
    val inner = new ByteStream:
      private var sent = false
      def read(): Future[Option[ByteBuffer]] =
        if sent then
          trailer = Some("rosUhgp5mIg=")
          Future.successful(None)
        else
          sent = true
          Future.successful(Some(ByteBuffer.wrap(b("123456789"))))
      def cancel(): Unit = ()
    val s = DigestStream(inner, None, Some(CRC64NVME), Some(Expected.Trailer("x-amz-checksum-crc64nvme", () => trailer)))
    assert(drain(s)._2.isSuccess)
    assert(await(s.digests).checksumBase64 == Some("rosUhgp5mIg="))

  test("cancel cancels the inner stream and fails digests with StreamAborted"):
    val inner = ByteStream(b("abc"))
    val s = DigestStream(inner, None, None, None)
    s.cancel()
    assert(Try(await(inner.read())).failed.get.isInstanceOf[StreamAborted])
    assert(Try(await(s.digests)).failed.get.isInstanceOf[StreamAborted])

  test("a failure of the inner stream fails digests with it"):
    val boom = new RuntimeException("boom")
    val inner = new ByteStream:
      def read(): Future[Option[ByteBuffer]] = Future.failed(boom)
      def cancel(): Unit = ()
    val s = DigestStream(inner, None, None, None)
    assert(Try(await(s.read())).failed.get eq boom)
    assert(Try(await(s.digests)).failed.get eq boom)

  // RequestBody.prepare

  private def prepare(headers: (String, String)*)(trailing: Option[TrailingChecksum] = None) =
    RequestBody.prepare(Headers(headers*), ByteStream(b("123456789")), trailing)

  private def invalidRequest(r: Either[S3Error, DigestStream], message: String): Unit =
    r match
      case Left(e: S3Error.InvalidRequest) => assert(e.getMessage == message)
      case other => fail(s"expected InvalidRequest($message), got $other")

  test("prepare: a malformed Content-MD5 is InvalidDigest"):
    assert(prepare("Content-MD5" -> "abc")().left.toOption.exists(_.isInstanceOf[S3Error.InvalidDigest]))
    assert(prepare("Content-MD5" -> "y/Q5Jg==")().left.toOption.exists(_.isInstanceOf[S3Error.InvalidDigest]))
    // The MD5 of "bar" with non-zero unused bits in its last character: the same 16 bytes, not canonical Base64.
    assert(prepare("Content-MD5" -> "N7UdGUp1E+RbVvZSTy1R8g==")().isRight)
    assert(prepare("Content-MD5" -> "N7UdGUp1E+RbVvZSTy1R8h==")().left.toOption.exists(_.isInstanceOf[S3Error.InvalidDigest]))

  test("prepare: two checksum headers, or a header and a trailer, are InvalidRequest"):
    val msg = "Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed."
    invalidRequest(prepare("x-amz-checksum-crc32" -> "y/Q5Jg==", "x-amz-checksum-crc32c" -> "4waSgw==")(), msg)
    invalidRequest(prepare("x-amz-checksum-crc32" -> "y/Q5Jg==")(Some(TrailingChecksum(CRC32C, () => None))), msg)

  test("prepare: an invalid checksum header value is BadDigest (as rgw)"):
    prepare("X-Amz-Checksum-Sha1" -> "y/Q5Jg==")() match
      case Left(e: S3Error.BadDigest) => assert(e.getMessage == "Value for x-amz-checksum-sha1 header is invalid.")
      case other => fail(s"expected BadDigest, got $other")

  test("prepare: an unknown x-amz-sdk-checksum-algorithm is InvalidRequest"):
    invalidRequest(prepare("x-amz-sdk-checksum-algorithm" -> "SHA384")(),
      "Value for x-amz-sdk-checksum-algorithm header is invalid.")

  test("prepare: x-amz-sdk-checksum-algorithm without or unlike the checksum is InvalidRequest"):
    val msg = "x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found."
    invalidRequest(prepare("x-amz-sdk-checksum-algorithm" -> "CRC32")(), msg)
    invalidRequest(prepare("x-amz-sdk-checksum-algorithm" -> "SHA1", "x-amz-checksum-crc32" -> "y/Q5Jg==")(), msg)

  test("prepare: header checksum is verified, with a matching lowercase x-amz-sdk-checksum-algorithm"):
    val s = prepare("x-amz-sdk-checksum-algorithm" -> "crc32", "x-amz-checksum-crc32" -> "y/Q5Jg==",
      "Content-MD5" -> "JfnnlDI7RTiF9RgfG2JNCw==")().toOption.get
    assert(drain(s)._2.isSuccess)
    assert(await(s.digests).checksumBase64 == Some("y/Q5Jg=="))
    val bad = prepare("x-amz-checksum-crc32" -> "AAAAAA==")().toOption.get
    assert(drain(bad)._2.failed.get.isInstanceOf[S3Error.BadDigest])

  test("prepare: a trailer is verified, with a matching x-amz-sdk-checksum-algorithm"):
    val s = prepare("x-amz-sdk-checksum-algorithm" -> "CRC32C")(
      Some(TrailingChecksum(CRC32C, () => Some("4waSgw==")))).toOption.get
    assert(drain(s)._2.isSuccess)
    assert(await(s.digests).checksumBase64 == Some("4waSgw=="))

  test("prepare: no checksum headers computes MD5 only"):
    val s = prepare()().toOption.get
    assert(drain(s)._2.isSuccess)
    val d = await(s.digests)
    assert(d.checksum.isEmpty && d.md5.toSeq == md5Digits.toSeq)

  test("prepare: a default checksum is computed, marked defaulted, when the request sends none"):
    def run(headers: Headers, trailing: Option[TrailingChecksum] = None) =
      val s = RequestBody.prepare(headers, ByteStream(b("123456789")), trailing, defaultChecksum = Some(CRC64NVME))
        .toOption.get
      assert(drain(s)._2.isSuccess)
      await(s.digests)
    val d = run(Headers("Content-MD5" -> "JfnnlDI7RTiF9RgfG2JNCw=="))
    assert(d.checksumBase64 == Some("rosUhgp5mIg=") && d.checksum.map(_._1) == Some(CRC64NVME) && d.checksumDefaulted)
    val sent = run(Headers("x-amz-checksum-crc32" -> "y/Q5Jg=="))
    assert(sent.checksumBase64 == Some("y/Q5Jg==") && !sent.checksumDefaulted)
    val trailer = run(Headers.empty, Some(TrailingChecksum(CRC32C, () => Some("4waSgw=="))))
    assert(trailer.checksumBase64 == Some("4waSgw==") && !trailer.checksumDefaulted)
    val asked = run(Headers("x-amz-checksum-crc64nvme" -> "rosUhgp5mIg="))
    assert(asked.checksumBase64 == Some("rosUhgp5mIg=") && !asked.checksumDefaulted)

  /** An inner stream whose first read stays pending on `pending`; cancel() completes nothing. */
  private class Pending(pending: Promise[Option[ByteBuffer]]) extends ByteStream:
    def read(): Future[Option[ByteBuffer]] = pending.future
    def cancel(): Unit = ()

  test("a read pending at cancel() fails with StreamAborted even if the inner read then succeeds"):
    for outcome <- Seq(Some(ByteBuffer.wrap(b("abc"))), None) do
      val pending = Promise[Option[ByteBuffer]]()
      val s = DigestStream(Pending(pending), None, None, None)
      val r = s.read()
      s.cancel()
      pending.success(outcome)
      assert(Try(await(r)).failed.toOption.exists(_.isInstanceOf[StreamAborted]), outcome)
      assert(Try(await(s.read())).failed.toOption.exists(_.isInstanceOf[StreamAborted]), outcome)

  test("an inner read that throws fails the read, digests and every later read, without escaping"):
    val boom = new IllegalStateException("boom")
    @volatile var calls = 0
    val inner = new ByteStream:
      def read(): Future[Option[ByteBuffer]] = { calls += 1; throw boom }
      def cancel(): Unit = ()
    val s = DigestStream(inner, None, None, None)
    val first = Try(s.read())
    assert(first.isSuccess, "read() threw instead of returning a failed future")
    assert(Try(await(first.get)).failed.get eq boom)
    assert(Try(await(s.read())).failed.get eq boom)
    assert(Try(await(s.digests)).failed.get eq boom)
    assert(calls == 1)
