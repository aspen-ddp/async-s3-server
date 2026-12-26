package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, HttpResponse, StreamAborted}
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

class KeepAliveResponseSuite extends AnyFunSuite:
  private given ExecutionContext = ExecutionContext.parasitic

  private val Declaration = """<?xml version="1.0" encoding="UTF-8"?>"""

  /** A timer the test fires: `asked` holds the delays asked for, `fire()` ends the oldest one still waiting,
    * and one cancelled waits no more.
    */
  private class Timer:
    var asked = Vector.empty[FiniteDuration]
    private var waiting = Vector.empty[Promise[Unit]]
    def pending: Int = waiting.size
    def fire(): Unit =
      val first = waiting.head
      waiting = waiting.tail
      first.success(())
    def apply(delay: FiniteDuration): KeepAlive.Timer =
      asked :+= delay
      val p = Promise[Unit]()
      waiting :+= p
      KeepAlive.Timer(p.future, () => waiting = waiting.filterNot(_ eq p))

  private class Fixture(cancels: Boolean = true):
    val timer = Timer()
    val result = Promise[HttpResponse]()
    val answer: Future[HttpResponse] = KeepAliveResponse(result.future, KeepAlive(3.seconds, 7.seconds,
      delay => if cancels then timer(delay) else KeepAlive.Timer(timer(delay).done, () => ())))
    /** The body of the late answer, whose head must be there. */
    def body: ByteStream = now(answer).body

  private def now[T](f: Future[T]): T =
    assert(f.isCompleted)
    Await.result(f, Duration.Zero)

  private def text(read: Future[Option[java.nio.ByteBuffer]]): Option[String] =
    now(read).map(b => UTF_8.decode(b).toString)

  private def rest(s: ByteStream): String = String(now(ByteStream.readAll(s, 1 << 20)), UTF_8)

  // Each a new response: a body is read once.
  private def success = S3Handler.xmlResponse(200,
    XmlWriter().open("CopyPartResult").leaf("ETag", "\"é\"").close().toBytes)
  private def failure = ErrorResponse(S3Error.NoSuchKey("k"), "/b/k", "ID", "HOST", headRequest = false)

  for (name, make) <- Seq("success" -> (() => success), "failure" -> (() => failure)) do

    test(s"an early $name is the answer itself, and nothing is sent before it"):
      val f = Fixture()
      val response = make()
      assert(!f.answer.isCompleted && f.timer.asked == Vector(3.seconds))
      f.result.success(response)
      assert(now(f.answer) eq response)
      assert(f.timer.pending == 0, "the timer goes on after the answer")

    test(s"an early $name whose timer fires all the same, too late to be cancelled, keeps its body"):
      val f = Fixture(cancels = false)
      val response = make()
      f.result.success(response)
      f.timer.fire()
      assert(now(f.answer) eq response)
      assert(rest(response.body).endsWith(">"), "the late answer took the body of this one")

    test(s"a late $name follows a 200, the declaration and a space per tick, as one XML document"):
      val f = Fixture()
      f.timer.fire()
      val head = now(f.answer)
      assert(head.status == 200 && head.contentLength.isEmpty)
      assert(head.headers.get("Content-Type").contains("application/xml"))
      val first = text(head.body.read())
      assert(first.exists(_.stripTrailing == Declaration))
      val second = head.body.read()
      assert(!second.isCompleted)
      f.timer.fire()
      assert(text(second).contains(" "))
      val third = head.body.read()
      f.timer.fire()
      assert(text(third).contains(" "))
      val fourth = head.body.read()
      assert(!fourth.isCompleted)
      f.result.success(make())
      val document = text(fourth).get + rest(head.body)
      assert(f.timer.pending == 0, "the timer goes on after the result")
      assert(text(head.body.read()).isEmpty)
      val original = String(now(ByteStream.readAll(make().body, 1 << 20)), UTF_8)
      assert(!document.contains("<?xml") && original.endsWith(document))
      val whole = first.get + "  " + document
      assert(TestXml.parse(whole.getBytes(UTF_8)).getTagName == TestXml.parse(original.getBytes(UTF_8)).getTagName)
      assert(f.timer.asked.take(3) == Vector(3.seconds, 7.seconds, 7.seconds))

  test("the result's body is read once, however many spaces came before it"):
    val f = Fixture()
    f.timer.fire()
    val body = f.body
    text(body.read())
    for _ <- 1 to 3 do
      val space = body.read()
      f.timer.fire()
      assert(text(space).contains(" "))
    val last = body.read()
    val inner = success.body
    var reads = 0
    f.result.success(success.copy(body = new ByteStream:
      def read() = { reads += 1; inner.read() }
      def cancel() = inner.cancel()))
    assert(text(last).exists(_.contains("CopyPartResult")))
    assert(reads == 2, "the document, then its end")

  test("ticks that nobody reads do not pile up"):
    val f = Fixture()
    f.timer.fire()
    val body = f.body
    text(body.read())
    for _ <- 1 to 5 do if f.timer.pending > 0 then f.timer.fire()
    f.result.success(success)
    assert(rest(body).takeWhile(_ == ' ').length <= 1)

  test("cancel fails the read waiting, stops the timer and ignores the result"):
    val f = Fixture()
    f.timer.fire()
    val body = f.body
    text(body.read())
    val waiting = body.read()
    body.cancel()
    assert(waiting.value.exists(_.failed.toOption.exists(_.isInstanceOf[StreamAborted])))
    assert(f.timer.pending == 0, "the timer goes on after cancel")
    f.result.success(success)
    assert(body.read().value.exists(_.failed.toOption.exists(_.isInstanceOf[StreamAborted])))

  test("a late result that is not an XmlWriter document is sent whole"):
    for body <- Seq("<Other>of more bytes than the declaration has</Other>", "<a/>") do
      val f = Fixture()
      f.timer.fire()
      text(f.body.read())
      val bytes = body.getBytes(UTF_8)
      f.result.success(S3Handler.xmlResponse(200, bytes))
      assert(rest(f.body) == body)

  test("a default timer cancelled does not complete"):
    val timer = KeepAlive().timer(50.millis)
    timer.cancel()
    timer.cancel()
    Await.result(KeepAlive().timer(150.millis).done, 10.seconds)
    assert(!timer.done.isCompleted)

  test("the default timer completes after its delay, and not before"):
    val start = System.nanoTime()
    Await.result(KeepAlive().timer(50.millis).done, 10.seconds)
    assert(System.nanoTime() - start >= 50.millis.toNanos)
    assert(KeepAlive().first == 10.seconds && KeepAlive().every == 10.seconds)
