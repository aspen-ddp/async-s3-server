package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.*
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.zip.CRC32
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

class NettyResponseSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def withServer[T](handler: HttpHandler, config: NettyServerConfig = NettyServerConfig())(
    f: NettyServer => T): T =
    val server = NettyServer.start(handler, config)
    try f(server)
    finally server.close()

  /** A response body of `total` pseudo-random bytes in fresh buffers of `chunk` bytes, recording what it hands out. */
  private final class Generated(total: Long, chunk: Int = 65536) extends ByteStream:
    private val rnd = new java.util.Random(7)
    private val crc = new CRC32
    val handedOut = new AtomicLong
    val reads = new AtomicLong
    val cancelled = Promise[Unit]()

    def read(): Future[Option[ByteBuffer]] = synchronized:
      reads.incrementAndGet()
      if cancelled.isCompleted then Future.failed(new StreamAborted("Stream cancelled"))
      else
        val left = total - handedOut.get
        if left <= 0 then Future.successful(None)
        else
          val a = new Array[Byte](math.min(left, chunk.toLong).toInt)
          rnd.nextBytes(a)
          crc.update(a)
          handedOut.addAndGet(a.length)
          Future.successful(Some(ByteBuffer.wrap(a)))

    def cancel(): Unit = cancelled.trySuccess(())

    def crcValue: Long = synchronized(crc.getValue)

  private def text(s: String): ByteStream = ByteStream(s.getBytes(UTF_8))

  /** Reads a response body, returning its length and CRC32. */
  private def readCounted(c: TestClient, head: TestClient.Head): (Long, Long) =
    val crc = new CRC32
    val n = c.readBody(head)((b, off, len) => crc.update(b, off, len))
    (n, crc.getValue)

  test("streams a 1 GiB response with Content-Length"):
    val total = 1L << 30
    val body = new Generated(total)
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(total)))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /bkt/big HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 200)
        assert(head.header("content-length").contains(total.toString))
        assert(head.header("transfer-encoding").isEmpty)
        val (n, crc) = readCounted(c, head)
        assert(n == total)
        assert(crc == body.crcValue)

  test("unknown length uses chunked encoding"):
    val total = (10L << 20) + 12345
    val body = new Generated(total)
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, None))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /bkt/chunked HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 200)
        assert(head.header("transfer-encoding").exists(_.equalsIgnoreCase("chunked")))
        assert(head.header("content-length").isEmpty)
        val (n, crc) = readCounted(c, head)
        assert(n == total)
        assert(crc == body.crcValue)

  test("response body applies backpressure"):
    val total = 512L << 20
    val body = new Generated(total)
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(total)))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /bkt/slow HTTP/1.1\r\nHost: h\r\n\r\n")
        Thread.sleep(2000)
        val handedOut = body.handedOut.get
        assert(handedOut < (64L << 20), s"body handed out $handedOut bytes while the client read nothing")
        val head = c.readHead()
        assert(head.status == 200)
        val (n, crc) = readCounted(c, head)
        assert(n == total)
        assert(body.handedOut.get == total)
        assert(crc == body.crcValue)

  test("writability gate pauses the body pull"):
    // The writer pulls while the channel is writable, not after each write completes: only the water marks stop it.
    val total = 64L << 20
    val body = new Generated(total, 4096)
    val config = NettyServerConfig(writeBufferLowWaterMark = 8 * 1024, writeBufferHighWaterMark = 16 * 1024)
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(total))), config): server =>
      TestClient.using(server.port): c =>
        c.send("GET /bkt/gated HTTP/1.1\r\nHost: h\r\n\r\n")
        Thread.sleep(1000)
        val first = body.reads.get
        val handedOut = body.handedOut.get
        assert(handedOut < (8L << 20), s"body handed out $handedOut bytes while the client read nothing")
        Thread.sleep(500)
        val second = body.reads.get
        assert(second == first, s"body reads grew from $first to $second while the client read nothing")
        val head = c.readHead()
        assert(head.status == 200)
        val (n, crc) = readCounted(c, head)
        assert(n == total)
        assert(crc == body.crcValue)

  test("a slow first body read does not hold back the status and headers"):
    val released = new AtomicBoolean
    val body = new ByteStream:
      private var reads = 0
      def read(): Future[Option[ByteBuffer]] = synchronized:
        reads += 1
        if reads == 1 then
          Future:
            Thread.sleep(500)
            released.set(true)
            Some(ByteBuffer.wrap("late".getBytes(UTF_8)))
        else Future.successful(None)
      def cancel(): Unit = ()
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(4L)))): server =>
      TestClient.using(server.port): c =>
        val start = System.nanoTime()
        c.send("GET /bkt/slow HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        val elapsedMillis = (System.nanoTime() - start) / 1_000_000
        assert(head.status == 200)
        assert(!released.get, "the head arrived only with the body")
        assert(elapsedMillis < 200, s"the head took $elapsedMillis ms")
        val out = new java.io.ByteArrayOutputStream()
        assert(c.readBody(head)((b, off, len) => out.write(b, off, len)) == 4)
        assert(out.toString(UTF_8) == "late")

  test("HEAD keeps Content-Length and sends no body; connection stays usable"):
    val headBody = new Generated(12345)
    val handler: HttpHandler = req =>
      if req.method == "HEAD" then
        Future.successful(HttpResponse(200, Headers("Content-Length" -> "12345"), headBody, Some(0)))
      else Future.successful(HttpResponse(200, Headers.empty, text("got it"), Some(6)))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("HEAD /bkt/obj HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 200)
        assert(head.headers.count((n, _) => n.equalsIgnoreCase("content-length")) == 1)
        assert(head.header("content-length").contains("12345"))
        assert(head.header("transfer-encoding").isEmpty)
        // If any body bytes were sent they would be parsed as the next status line and fail.
        c.send("GET /bkt/obj HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "got it")
        assert(headBody.reads.get == 0)
        assert(headBody.cancelled.isCompleted)

  test("304 keeps the handler's Content-Length and sends no body; connection stays usable"):
    val notModified = new Generated(12345)
    val handler: HttpHandler = req =>
      if req.rawPath == "/cached" then
        Future.successful(HttpResponse(304, Headers("Content-Length" -> "12345", "ETag" -> "\"e\""), notModified))
      else Future.successful(HttpResponse(200, Headers.empty, text("got it"), Some(6)))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("GET /cached HTTP/1.1\r\nHost: h\r\nIf-None-Match: \"e\"\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 304)
        assert(head.headers.count((n, _) => n.equalsIgnoreCase("content-length")) == 1)
        assert(head.header("content-length").contains("12345"))
        assert(head.header("transfer-encoding").isEmpty)
        // If any body bytes were sent they would be parsed as the next status line and fail.
        c.send("GET /obj HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "got it")
        assert(notModified.reads.get == 0)
        assert(notModified.cancelled.isCompleted)

  test("304 without a handler Content-Length sends neither Content-Length nor Transfer-Encoding"):
    val handler: HttpHandler = req =>
      if req.rawPath == "/cached" then Future.successful(HttpResponse(304))
      else if req.rawPath == "/chunked" then Future.successful(HttpResponse(304, Headers.empty, text("x"), None))
      else Future.successful(HttpResponse(200, Headers.empty, text("got it"), Some(6)))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        for path <- Seq("/cached", "/chunked") do
          c.send(s"GET $path HTTP/1.1\r\nHost: h\r\n\r\n")
          val head = c.readHead()
          assert(head.status == 304)
          assert(head.header("content-length").isEmpty, path)
          assert(head.header("transfer-encoding").isEmpty, path)
          assert(head.header("connection").isEmpty, path)
        c.send("GET /obj HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "got it")

  test("204 sends no body and cancels its body stream unread"):
    val noContent = new Generated(500)
    val handler: HttpHandler = req =>
      if req.rawPath == "/del" then Future.successful(HttpResponse(204, Headers.empty, noContent, Some(500)))
      else Future.successful(HttpResponse(200, Headers.empty, text("got it"), Some(6)))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("DELETE /del HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 204)
        assert(head.header("content-length").isEmpty)
        assert(head.header("transfer-encoding").isEmpty)
        c.send("GET /obj HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "got it")
        assert(noContent.reads.get == 0)
        assert(noContent.cancelled.isCompleted)

  test("205 is bodiless"):
    val reset = new Generated(500)
    val handler: HttpHandler = req =>
      if req.rawPath == "/form" then Future.successful(HttpResponse(205, Headers.empty, reset, Some(500)))
      else Future.successful(HttpResponse(200, Headers.empty, text("got it"), Some(6)))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("POST /form HTTP/1.1\r\nHost: h\r\nContent-Length: 0\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 205)
        assert(head.header("content-length").contains("0")) // set by Netty's encoder (RFC 7230 §3.3.3)
        assert(head.header("transfer-encoding").isEmpty)
        c.send("GET /obj HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "got it")
        assert(reset.reads.get == 0)
        assert(reset.cancelled.isCompleted)

  test("client disconnect during download cancels the response body"):
    val body = new Generated(Long.MaxValue)
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, None))): server =>
      val c = new TestClient(server.port)
      try
        c.send("GET /bkt/endless HTTP/1.1\r\nHost: h\r\n\r\n")
        c.readHead()
        val buf = new Array[Byte](65536)
        var got = 0L
        while got < (1L << 20) do
          val r = c.in.read(buf)
          assert(r > 0)
          got += r
      finally c.close()
      Await.result(body.cancelled.future, 5.seconds)

  test("writer owns framing: handler Transfer-Encoding and conflicting Content-Length are replaced"):
    val handler: HttpHandler = req =>
      req.rawPath match
        case "/known" =>
          val conflicting = Headers("Transfer-Encoding" -> "chunked", "Content-Length" -> "3")
          Future.successful(HttpResponse(200, conflicting, text("hello"), Some(5)))
        case _ =>
          Future.successful(HttpResponse(200, Headers("Content-Length" -> "999"), text("world"), None))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("GET /known HTTP/1.1\r\nHost: h\r\n\r\n")
        val r1 = c.readResponse()
        assert(r1.header("transfer-encoding").isEmpty)
        assert(r1.headers.count((n, _) => n.equalsIgnoreCase("content-length")) == 1)
        assert(r1.header("content-length").contains("5"))
        assert(r1.bodyString == "hello")
        c.send("GET /unknown HTTP/1.1\r\nHost: h\r\n\r\n")
        val r2 = c.readResponse()
        assert(r2.header("content-length").isEmpty)
        assert(r2.headers.count((n, _) => n.equalsIgnoreCase("transfer-encoding")) == 1)
        assert(r2.header("transfer-encoding").exists(_.equalsIgnoreCase("chunked")))
        assert(r2.bodyString == "world")

  test("body shorter than contentLength closes the connection"):
    val body = ByteStream(new Array[Byte](50))
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(100)))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /short HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        assert(head.header("content-length").contains("100"))
        val rest = c.in.readAllBytes()
        assert(rest.length == 50)

  test("body longer than contentLength closes the connection without sending the excess"):
    val body = ByteStream(new Array[Byte](8), new Array[Byte](8))
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(10)))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /long HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        assert(head.header("content-length").contains("10"))
        val rest = c.in.readAllBytes()
        assert(rest.length == 8)

  test("an invalid response header gives 500 instead of hanging"):
    val handler: HttpHandler = req =>
      if req.rawPath == "/bad" then
        Future.successful(HttpResponse(200, Headers("Bad Header" -> "x"), text("nope"), Some(4)))
      else Future.successful(HttpResponse(200, Headers.empty, text("ok"), Some(2)))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("GET /bad HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 500)
        assert(r.body.isEmpty)
      TestClient.using(server.port): c =>
        c.send("GET /good HTTP/1.1\r\nHost: h\r\n\r\n")
        assert(c.readResponse().bodyString == "ok")

  test("a body whose read() throws closes the connection and is cancelled"):
    val cancelled = Promise[Unit]()
    val body = new ByteStream:
      def read(): Future[Option[ByteBuffer]] = throw new RuntimeException("boom")
      def cancel(): Unit = cancelled.trySuccess(())
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, None))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /throws HTTP/1.1\r\nHost: h\r\n\r\n")
        c.in.readAllBytes() // returns at EOF; the head may or may not have been flushed before the close
        Await.result(cancelled.future, 5.seconds)
