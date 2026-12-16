package io.github.aspen_ddp.asyncs3.http

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

class ByteStreamSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  private def str(b: Option[ByteBuffer]): Option[String] =
    b.map(bb => UTF_8.decode(bb).toString)

  test("apply yields chunks in order, then None"):
    val s = ByteStream("ab".getBytes(UTF_8), "c".getBytes(UTF_8))
    assert(str(await(s.read())) == Some("ab"))
    assert(str(await(s.read())) == Some("c"))
    assert(await(s.read()).isEmpty)
    assert(await(s.read()).isEmpty)

  test("readAll concatenates"):
    val s = ByteStream("ab".getBytes(UTF_8), "c".getBytes(UTF_8))
    assert(new String(await(ByteStream.readAll(s, 100)), UTF_8) == "abc")

  test("readAll fails with BodyTooLarge past the limit"):
    val s = ByteStream(Array.fill[Byte](10)(1))
    assertThrows[BodyTooLarge](await(ByteStream.readAll(s, 9)))
    assertThrows[StreamAborted](await(s.read()))

  test("readAll accepts a body exactly at the limit"):
    val s = ByteStream(Array.fill[Byte](9)(1))
    assert(await(ByteStream.readAll(s, 9)).length == 9)

  test("read after cancel fails with StreamAborted"):
    val s = ByteStream("ab".getBytes(UTF_8))
    s.cancel()
    s.cancel()
    assertThrows[StreamAborted](await(s.read()))

  test("empty returns None immediately"):
    assert(await(ByteStream.empty.read()).isEmpty)

  test("cancelling the shared empty stream does not affect later reads"):
    ByteStream.empty.cancel()
    assert(await(ByteStream.empty.read()).isEmpty)

  test("apply skips empty arrays, so buffers are never empty"):
    val s = ByteStream(Array.empty[Byte], "a".getBytes(UTF_8), Array.empty[Byte])
    assert(str(await(s.read())) == Some("a"))
    assert(await(s.read()).isEmpty)

  test("cancel after end of stream makes later reads fail"):
    val s = ByteStream("a".getBytes(UTF_8))
    await(s.read())
    assert(await(s.read()).isEmpty)
    s.cancel()
    assertThrows[StreamAborted](await(s.read()))
