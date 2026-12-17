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
        // The server discards at most lingerBytes (4 MiB) after the response, then closes; it never drains the body.
        val sent = (1L << 20) + written.get
        assert(sent < (32L << 20), s"client managed to send $sent bytes; the server must not drain the body")

  test("client that keeps sending after an early 403 reads it and a clean EOF"):
    val handler: HttpHandler = _ => Future.successful(HttpResponse(403))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send(s"PUT /bkt/denied HTTP/1.1\r\nHost: h\r\nContent-Length: ${100L << 20}\r\n\r\n")
        c.send(new Array[Byte](1 << 20))
        val statusLine = new String(c.in.readNBytes(12), UTF_8)
        assert(statusLine == "HTTP/1.1 403")
        // Sent while the server has already answered and may be closing: it must read and discard them, not reset.
        c.send(new Array[Byte](2 << 20))
        readToEnd(c) // throws SocketException ("Connection reset") if the server reset the connection

  test("linger stops after lingerBytes"):
    val handler: HttpHandler = _ => Future.successful(HttpResponse(403))
    withServer(handler, NettyServerConfig(lingerBytes = 1L << 20, lingerTimeout = 30.seconds)): server =>
      TestClient.using(server.port): c =>
        c.send(s"PUT /bkt/denied HTTP/1.1\r\nHost: h\r\nContent-Length: ${100L << 20}\r\n\r\n")
        val (writer, written) = backgroundWriter(c, 50L << 20)
        val head = c.readHead()
        assert(head.status == 403)
        writer.join(10000)
        assert(!writer.isAlive, "the server must close the connection once lingerBytes are discarded")
        assert(written.get < (16L << 20), s"client managed to send ${written.get} bytes")

  test("linger stops after lingerTimeout"):
    val handler: HttpHandler = _ => Future.successful(HttpResponse(403))
    withServer(handler, NettyServerConfig(lingerTimeout = 600.millis)): server =>
      TestClient.using(server.port): c =>
        // Timed from before the request: the response, and so the linger timer, cannot start before it.
        val start = System.nanoTime()
        c.send(s"PUT /bkt/denied HTTP/1.1\r\nHost: h\r\nContent-Length: ${100L << 20}\r\n\r\n")
        c.send(new Array[Byte](1024))
        val head = c.readHead()
        assert(head.status == 403)
        val closed =
          try
            while (System.nanoTime() - start) < 5_000_000_000L do
              c.send(new Array[Byte](1024))
              Thread.sleep(100)
            false
          catch case _: IOException => true
        val elapsedMillis = (System.nanoTime() - start) / 1_000_000
        assert(closed, "the connection was still open after 5 s")
        assert(elapsedMillis < 3000, s"closed after $elapsedMillis ms")
        // The close comes at least lingerTimeout after the request was sent. A server that closed at once (no linger)
        // makes the trickle fail within ~100-200 ms.
        assert(elapsedMillis >= 550, s"closed after only $elapsedMillis ms: the server did not linger")

  test("a rejected client that never reads the response is closed within lingerTimeout"):
    withServer(_ => Future.successful(HttpResponse(200)), NettyServerConfig(lingerTimeout = 300.millis)): server =>
      TestClient.using(server.port): c =>
        c.send(s"PUT /x HTTP/1.1\r\nHost: h\r\nExpect: something-else\r\nContent-Length: ${100L << 20}\r\n\r\n")
        val start = System.nanoTime()
        val closed =
          try
            while (System.nanoTime() - start) < 5_000_000_000L do
              c.send(new Array[Byte](1024))
              Thread.sleep(100)
            false
          catch case _: IOException => true
        val elapsedMillis = (System.nanoTime() - start) / 1_000_000
        assert(closed, "the connection was still open after 5 s")
        assert(elapsedMillis < 2000, s"closed after $elapsedMillis ms")

  test("bytes the decoder skips after a rejected request count towards lingerBytes"):
    withServer(_ => Future.successful(HttpResponse(200)), NettyServerConfig(lingerBytes = 1L << 20,
      lingerTimeout = 30.seconds)): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /x HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n")
        val (writer, written) = backgroundWriter(c, 50L << 20)
        val head = c.readHead()
        assert(head.status == 400)
        writer.join(10000)
        assert(!writer.isAlive, "the server must close the connection once lingerBytes are discarded")
        assert(written.get < (16L << 20), s"client managed to send ${written.get} bytes")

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

  test("closing the server with a handler in flight prints no stack trace"):
    val started = Promise[Unit]()
    val respond = Promise[HttpResponse]()
    val cancelled = Promise[Unit]()
    val body = new ByteStream:
      def read(): Future[Option[ByteBuffer]] = Future.successful(None)
      def cancel(): Unit = cancelled.trySuccess(())
    val handler: HttpHandler = _ =>
      started.trySuccess(())
      respond.future
    val server = NettyServer.start(handler)
    val captured = new java.io.ByteArrayOutputStream
    val err = System.err
    System.setErr(new java.io.PrintStream(captured, true))
    try
      val c = new TestClient(server.port)
      try
        c.send("GET /pending HTTP/1.1\r\nHost: h\r\n\r\n")
        Await.result(started.future, 5.seconds)
        server.close()
        respond.success(HttpResponse(200, Headers.empty, body, None))
        Await.result(cancelled.future, 5.seconds)
        Thread.sleep(500) // lets the rest of the request's callbacks run
      finally c.close()
    finally System.setErr(err)
    val text = captured.toString(UTF_8)
    assert(!text.contains("RejectedExecutionException"), text)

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

  test("a pipelined request still in the kernel does not reset a Connection: close response"):
    // The second request reaches the server while the first is in flight, so the server never reads it: it sits in
    // the kernel, not the backlog. The response is larger than the client's receive buffer, so most of it is still
    // in the server's send buffer when the server closes; closing over unread input sends RST, which discards it.
    val total = 1 << 20
    val response = HttpResponse(200, Headers.empty, ByteStream(new Array[Byte](total)), Some(total.toLong))
    val handler: HttpHandler = _ => Future(Thread.sleep(200)).map(_ => response)
    withServer(handler): server =>
      val c = new TestClient(server.port, receiveBufferSize = 65536)
      try
        c.send("GET /x HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
        Thread.sleep(50)
        c.send(s"PUT /y HTTP/1.1\r\nHost: h\r\nContent-Length: 65536\r\n\r\n")
        c.send(new Array[Byte](65536))
        Thread.sleep(600) // the server has answered and closed by now; the client reads only afterwards
        val head = c.readHead()
        assert(head.status == 200)
        assert(head.header("connection").exists(_.equalsIgnoreCase("close")))
        // Throws SocketException ("Connection reset") if the server reset the connection.
        assert(c.readBody(head)((_, _, _) => ()) == total)
        assert(c.in.read() == -1)
      finally c.close()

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
    val config = NettyServerConfig(maxInitialLineBytes = 1234, maxHeaderBytes = 5678, maxChunkBytes = 4321)
    val dc = NettyServer.decoderConfig(config)
    assert(dc.isUseRfc9112TransferEncoding)
    assert(!dc.isAllowDuplicateContentLengths)
    assert(dc.getMaxChunkSize == 4321)
    assert(dc.getMaxInitialLineLength == 1234)
    assert(dc.getMaxHeaderSize == 5678)
