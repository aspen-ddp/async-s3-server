package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.*
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicLong
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

class NettyFailureSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def withServer[T](handler: HttpHandler, config: NettyServerConfig = NettyServerConfig())(
    f: NettyServer => T): T =
    val server = NettyServer.start(handler, config)
    try f(server)
    finally server.close()

  private def textResponse(s: String): HttpResponse =
    val bytes = s.getBytes(UTF_8)
    HttpResponse(200, Headers("Content-Type" -> "text/plain"), ByteStream(bytes), Some(bytes.length.toLong))

  /** Reads a stream to its end, discarding what it yields. */
  private def drain(s: ByteStream): Future[Long] =
    def loop(n: Long): Future[Long] = s.read().flatMap:
      case None => Future.successful(n)
      case Some(buf) => loop(n + buf.remaining())
    loop(0L)

  /** Reads until EOF, returning the number of bytes read. */
  private def readToEnd(c: TestClient): Long =
    val buf = new Array[Byte](65536)
    var total = 0L
    var r = c.in.read(buf)
    while r >= 0 do
      total += r
      r = c.in.read(buf)
    total

  /** Writes `total` bytes in the background until done or the connection breaks, counting what was written. */
  private def backgroundWriter(c: TestClient, total: Long): (Thread, AtomicLong) =
    val written = new AtomicLong
    val t = new Thread(() =>
      try
        val block = new Array[Byte](65536)
        while written.get < total do
          c.out.write(block, 0, math.min(block.length.toLong, total - written.get).toInt)
          written.addAndGet(math.min(block.length.toLong, total - written.get))
        c.out.flush()
      catch case _: IOException => () // the server closed the connection
    )
    t.setDaemon(true)
    t.start()
    (t, written)

  test("client disconnect mid-upload fails the pending read with StreamAborted"):
    val readFailure = Promise[Throwable]()
    val handler: HttpHandler = req =>
      drain(req.body).transform:
        case Failure(e) =>
          readFailure.trySuccess(e)
          Failure(e)
        case Success(n) =>
          readFailure.tryFailure(new IllegalStateException(s"body ended normally after $n bytes"))
          Success(textResponse(n.toString))
    withServer(handler): server =>
      val c = new TestClient(server.port)
      c.send(s"PUT /bkt/up HTTP/1.1\r\nHost: h\r\nContent-Length: ${10L << 20}\r\n\r\n")
      c.send(new Array[Byte](1 << 20))
      c.close()
      val e = Await.result(readFailure.future, 5.seconds)
      assert(e.isInstanceOf[StreamAborted], e.toString)

  test("early response without reading the body closes the connection"):
    val total = 100L << 20
    val handler: HttpHandler = _ => Future.successful(HttpResponse(403))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send(s"PUT /bkt/denied HTTP/1.1\r\nHost: h\r\nContent-Length: $total\r\n\r\n")
        c.send(new Array[Byte](1 << 20))
        val (writer, written) = backgroundWriter(c, total - (1 << 20))
        val head = c.readHead()
        assert(head.status == 403)
        assert(head.header("connection").exists(_.equalsIgnoreCase("close")))
        assert(c.readBody(head)((_, _, _) => ()) == 0)
        assert(c.in.read() == -1)
        writer.join(10000)
        val sent = (1L << 20) + written.get
        assert(sent < (32L << 20), s"client managed to send $sent bytes; the server must not drain the body")

  test("handler failure gives 500 and the server keeps serving"):
    val handler: HttpHandler = req =>
      if req.rawPath == "/fail" then Future.failed(new RuntimeException("boom (expected by the test)"))
      else Future.successful(textResponse("ok"))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("GET /fail HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 500)
        assert(r.body.isEmpty)
      TestClient.using(server.port): c =>
        c.send("GET /ok HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "ok")

  test("a handler that throws gives 500"):
    val handler: HttpHandler = _ => throw new RuntimeException("thrown (expected by the test)")
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("GET /throws HTTP/1.1\r\nHost: h\r\n\r\n")
        assert(c.readResponse().status == 500)

  test("oversized headers get 431"):
    withServer(_ => Future.successful(textResponse("ok")), NettyServerConfig(maxHeaderBytes = 16384)): server =>
      TestClient.using(server.port): c =>
        c.send(s"GET /x HTTP/1.1\r\nHost: h\r\nX-Big: ${"a" * (20 * 1024)}\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 431)
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assert(c.in.read() == -1)

  test("an oversized request line gets 414"):
    withServer(_ => Future.successful(textResponse("ok")), NettyServerConfig(maxInitialLineBytes = 8192)): server =>
      TestClient.using(server.port): c =>
        c.send(s"GET /${"a" * 10000} HTTP/1.1\r\nHost: h\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 414)
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assert(c.in.read() == -1)

  test("response body failure mid-stream closes the connection"):
    val oneMiB = 1 << 20
    val body = new ByteStream:
      private val reads = new AtomicLong
      def read(): Future[Option[ByteBuffer]] =
        if reads.getAndIncrement() < 16 then Future.successful(Some(ByteBuffer.allocate(oneMiB / 16)))
        else Future.failed(new RuntimeException("body failed (expected by the test)"))
      def cancel(): Unit = ()
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(10L * oneMiB)))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /broken HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 200)
        assert(head.header("content-length").contains((10L * oneMiB).toString))
        val n = readToEnd(c)
        assert(n == oneMiB)

  test("Connection: close from the client closes after the response"):
    withServer(_ => Future.successful(textResponse("ok"))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /x HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assert(c.in.read() == -1)

  test("HTTP/1.0 without keep-alive closes after the response; with keep-alive it stays open"):
    withServer(_ => Future.successful(textResponse("ok"))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /x HTTP/1.0\r\nHost: h\r\n\r\n")
        assert(c.readResponse().bodyString == "ok")
        assert(c.in.read() == -1)
      TestClient.using(server.port): c =>
        c.send("GET /x HTTP/1.0\r\nHost: h\r\nConnection: keep-alive\r\n\r\n")
        val r = c.readResponse()
        assert(r.bodyString == "ok")
        assert(r.header("connection").exists(_.equalsIgnoreCase("keep-alive")))
        c.send("GET /y HTTP/1.0\r\nHost: h\r\nConnection: keep-alive\r\n\r\n")
        assert(c.readResponse().bodyString == "ok")

  test("HTTP/1.0 gets an unknown-length body unchunked, ended by closing the connection"):
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, ByteStream("abc".getBytes(UTF_8)), None))):
      server =>
        TestClient.using(server.port): c =>
          c.send("GET /x HTTP/1.0\r\nHost: h\r\nConnection: keep-alive\r\n\r\n")
          val head = c.readHead()
          assert(head.header("transfer-encoding").isEmpty)
          assert(head.header("connection").exists(_.equalsIgnoreCase("close")))
          assert(new String(c.in.readAllBytes(), UTF_8) == "abc")

  test("an absolute-form request target gives a rawPath starting with /"):
    val handler: HttpHandler = req => Future.successful(textResponse(s"${req.rawPath} ${req.rawQuery}"))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("GET http://host:9000/bkt/key%20x?a=1 HTTP/1.1\r\nHost: host:9000\r\n\r\n")
        assert(c.readResponse().bodyString == "/bkt/key%20x a=1")
        c.send("GET HTTP://host?a=2 HTTP/1.1\r\nHost: host\r\n\r\n")
        assert(c.readResponse().bodyString == "/ a=2")

  test("a request target that is neither origin-form nor absolute-form gets 400"):
    val called = new AtomicLong
    val handler: HttpHandler = _ =>
      called.incrementAndGet()
      Future.successful(textResponse("ok"))
    withServer(handler): server =>
      for target <- Seq("foo", "*") do
        TestClient.using(server.port): c =>
          c.send(s"GET $target HTTP/1.1\r\nHost: h\r\n\r\n")
          val r = c.readResponse()
          assert(r.status == 400, target)
          assert(r.header("connection").exists(_.equalsIgnoreCase("close")), target)
          assert(c.in.read() == -1, target)
      assert(called.get == 0)

  test("a second read() while the first is pending fails with IllegalStateException"):
    val handler: HttpHandler = req =>
      val first = req.body.read() // no body bytes have been sent, so this stays pending
      val second = req.body.read()
      second.transformWith: r =>
        first.transform(_ => Success(textResponse(r.failed.map(_.getClass.getSimpleName).getOrElse("succeeded"))))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /bkt/up HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\n")
        val r = c.readResponse()
        assert(r.bodyString == "IllegalStateException")

  /** Sends each request on its own connection and checks it gets `400`, `Connection: close` and EOF, without the
    * handler being called.
    */
  private def assertFramingRejected(requests: Seq[String]): Unit =
    val called = new AtomicLong
    val handler: HttpHandler = req =>
      called.incrementAndGet()
      drain(req.body).map(n => textResponse(n.toString))
    withServer(handler): server =>
      for request <- requests do
        TestClient.using(server.port): c =>
          c.send(request)
          val r = c.readResponse()
          assert(r.status == 400, request)
          assert(r.header("connection").exists(_.equalsIgnoreCase("close")), request)
          assert(c.in.read() == -1, request)
    assert(called.get == 0)

  test("Transfer-Encoding with Content-Length gets 400"):
    val chunkedBody = "5\r\nhello\r\n0\r\n\r\n"
    assertFramingRejected(Seq(
      s"PUT /bkt/k HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n$chunkedBody",
      s"PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n$chunkedBody",
      s"PUT /bkt/k HTTP/1.0\r\nHost: h\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n$chunkedBody"))

  test("two Content-Length values get 400"):
    assertFramingRejected(Seq(
      "PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\nhello",
      "PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\nhello!",
      "PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5, 5\r\n\r\nhello"))

  test("the decoder rejects ambiguous framing whatever Netty's system properties say"):
    val dc = NettyServer.decoderConfig(NettyServerConfig())
    assert(dc.isUseRfc9112TransferEncoding)
    assert(!dc.isAllowDuplicateContentLengths)
