package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.*
import java.net.SocketTimeoutException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicBoolean
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.{ExecutionContext, Future, Promise}

class NettyExpectSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def withServer[T](handler: HttpHandler)(f: NettyServer => T): T =
    val server = NettyServer.start(handler)
    try f(server)
    finally server.close()

  private def textResponse(s: String): HttpResponse =
    val bytes = s.getBytes(UTF_8)
    HttpResponse(200, Headers("Content-Type" -> "text/plain"), ByteStream(bytes), Some(bytes.length.toLong))

  private val echoLength: HttpHandler = req =>
    ByteStream.readAll(req.body, 1 << 20).map(b => textResponse(s"${b.length}"))

  /** Asserts that nothing arrives on the connection within `millis`. */
  private def assertSilent(c: TestClient, millis: Int): Unit =
    c.socket.setSoTimeout(millis)
    try
      val b = c.in.read()
      fail(s"expected no bytes, got ${if b < 0 then "EOF" else s"byte $b"}")
    catch case _: SocketTimeoutException => ()
    finally c.socket.setSoTimeout(30000)

  test("100 is sent on the first read, then the body flows"):
    val readNow = Promise[Unit]()
    val handler: HttpHandler = req => readNow.future.flatMap(_ => echoLength.handle(req))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
        assertSilent(c, 500)
        readNow.success(())
        val interim = c.readHead()
        assert(interim.status == 100)
        c.send("hello")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "5")

  test("the handler sees the Expect header"):
    val handler: HttpHandler = req =>
      ByteStream.readAll(req.body, 1 << 20).map(_ => textResponse(req.headers.get("expect").getOrElse("<none>")))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
        assert(c.readHead().status == 100)
        c.send("hello")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "100-continue")

  test("rejecting without reading sends no 100"):
    withServer(_ => Future.successful(HttpResponse(403))): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 403)
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assert(c.in.read() == -1)

  test("unknown Expect value gets 417"):
    val called = new AtomicBoolean(false)
    val handler: HttpHandler = req =>
      called.set(true)
      echoLength.handle(req)
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: something-else\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 417)
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assert(c.in.read() == -1)
        assert(!called.get)

  test("a comma-joined or empty Expect gets 417"):
    val called = new AtomicBoolean(false)
    val handler: HttpHandler = req =>
      called.set(true)
      echoLength.handle(req)
    withServer(handler): server =>
      for expect <- Seq("100-continue, foo", "") do
        TestClient.using(server.port): c =>
          c.send(s"PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: $expect\r\n\r\n")
          val r = c.readResponse()
          assert(r.status == 417, s"Expect: '$expect'")
          assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
      assert(!called.get)

  test("no 100 for HTTP/1.0"):
    withServer(echoLength): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /bkt/k HTTP/1.0\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\nhello")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "5")

  test("a handler that starts its response and then reads gets no 100"):
    // The response body is the request body: its first read() comes after the response head was written.
    val handler: HttpHandler = req => Future.successful(HttpResponse(200, Headers.empty, req.body, Some(5)))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
        // The head is flushed with the first body bytes, so send the body unasked, as clients do after a while.
        Thread.sleep(200)
        c.send("hello")
        val head = c.readHead()
        assert(head.status == 200)
        val r = new java.io.ByteArrayOutputStream
        c.readBody(head)((b, off, len) => r.write(b, off, len))
        assert(r.toString(UTF_8) == "hello") // a late 100 would appear here instead

  test("a pipelined Expect request behind a streaming response gets its 100 after that response"):
    val finish = Promise[Unit]()
    val streaming = new ByteStream:
      private var sentPart = false
      def read(): Future[Option[ByteBuffer]] = synchronized:
        if !sentPart then
          sentPart = true
          Future.successful(Some(ByteBuffer.wrap("part".getBytes(UTF_8))))
        else finish.future.map(_ => None)
      def cancel(): Unit = ()
    val handler: HttpHandler = req =>
      if req.rawPath == "/stream" then Future.successful(HttpResponse(200, Headers.empty, streaming, None))
      else echoLength.handle(req)
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send(
          "GET /stream HTTP/1.1\r\nHost: h\r\n\r\n" +
            "PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 200)
        val chunk = new String(c.in.readNBytes("4\r\npart\r\n".length), UTF_8)
        assert(chunk == "4\r\npart\r\n")
        assertSilent(c, 500) // no 100 in the middle of the streaming response
        finish.success(())
        assert(new String(c.in.readNBytes("0\r\n\r\n".length), UTF_8) == "0\r\n\r\n")
        assert(c.readHead().status == 100)
        c.send("hello")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "5")
        assert(r.header("connection").isEmpty)
        c.send("PUT /bkt/k2 HTTP/1.1\r\nHost: h\r\nContent-Length: 2\r\n\r\nhi")
        assert(c.readResponse().bodyString == "2")
