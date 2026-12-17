package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Try

class PayloadSha256StreamSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)
  private def b(s: String) = s.getBytes(UTF_8)
  private def str(buf: ByteBuffer): String =
    val a = new Array[Byte](buf.remaining()); buf.get(a); new String(a, UTF_8)
  private val abc = SigV4.sha256Hex(b("abc"))

  test("passes buffers through unchanged when the hash matches"):
    val s = PayloadSha256Stream(ByteStream(b("ab"), b("c")), abc)
    assert(str(await(s.read()).get) == "ab")
    assert(str(await(s.read()).get) == "c")
    assert(await(s.read()).isEmpty)
    assert(await(s.read()).isEmpty)

  test("a wrong hash fails the end of stream, and every later read"):
    val wrong = SigV4.sha256Hex(b("abd"))
    val s = PayloadSha256Stream(ByteStream(b("abc")), wrong)
    assert(str(await(s.read()).get) == "abc")
    val e = intercept[S3Error.XAmzContentSHA256Mismatch](await(s.read()))
    assert(e.extraFields == Seq("ClientComputedContentSHA256" -> wrong, "S3ComputedContentSHA256" -> abc))
    intercept[S3Error.XAmzContentSHA256Mismatch](await(s.read()))

  test("an empty body matches the empty hash"):
    assert(await(PayloadSha256Stream(ByteStream.empty, SigV4.EmptySha256).read()).isEmpty)

  test("uppercase expected hex matches"):
    val s = PayloadSha256Stream(ByteStream(b("abc")), abc.toUpperCase)
    await(s.read())
    assert(await(s.read()).isEmpty)

  test("cancel cancels the inner stream"):
    val inner = ByteStream(b("abc"))
    PayloadSha256Stream(inner, abc).cancel()
    assert(Try(await(inner.read())).failed.get.isInstanceOf[StreamAborted])
