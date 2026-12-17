package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.*
import java.io.IOException
import java.net.{InetSocketAddress, Socket}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

class NettyTimeoutSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val config = NettyServerConfig(
    idleTimeout = 300.millis,
    headerTimeout = 300.millis,
    bodyReadTimeout = 300.millis,
    writeTimeout = 300.millis)

  private def withServer[T](handler: HttpHandler, config: NettyServerConfig = config)(f: NettyServer => T): T =
    val server = NettyServer.start(handler, config)
    try f(server)
    finally server.close()

  private def textResponse(s: String): HttpResponse =
    val bytes = s.getBytes(UTF_8)
    HttpResponse(200, Headers("Content-Type" -> "text/plain"), ByteStream(bytes), Some(bytes.length.toLong))

  /** Reads a stream to its end, returning its length. */
  private def drain(s: ByteStream): Future[Long] =
    def loop(n: Long): Future[Long] = s.read().flatMap:
      case None => Future.successful(n)
      case Some(buf) => loop(n + buf.remaining())
    loop(0L)

  private val countBody: HttpHandler = req => drain(req.body).map(n => textResponse(n.toString))

  /** Reads until EOF, failing if it takes longer than `millis`. */
  private def assertEofWithin(c: TestClient, millis: Int): Unit =
    c.socket.setSoTimeout(millis)
    val buf = new Array[Byte](65536)
    try while c.in.read(buf) >= 0 do ()
    catch case _: IOException => () // a reset after the response also ends the connection

  test("idle connection is closed"):
    withServer(countBody): server =>
      TestClient.using(server.port): c =>
        c.socket.setSoTimeout(2000)
        assert(c.in.read() == -1)

  /** Only `timeout` is short; the others are long enough never to fire in these tests. */
  private def only(timeout: NettyServerConfig => NettyServerConfig): NettyServerConfig =
    timeout(NettyServerConfig(idleTimeout = 5.seconds, headerTimeout = 5.seconds, bodyReadTimeout = 5.seconds,
      writeTimeout = 5.seconds))

  test("slow headers get 408"):
    withServer(countBody, only(_.copy(headerTimeout = 300.millis))): server =>
      TestClient.using(server.port): c =>
        c.socket.setSoTimeout(2000)
        c.send("PUT /x HTTP/1.1\r\n")
        val r = c.readResponse()
        assert(r.status == 408)
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assert(c.in.read() == -1)

  test("stalled upload fails the pending read"):
    val failure = Promise[Throwable]()
    val handler: HttpHandler = req =>
      drain(req.body)
        .map(n => textResponse(n.toString))
        .recover:
          case e =>
            failure.trySuccess(e)
            HttpResponse(400)
    withServer(handler, only(_.copy(bodyReadTimeout = 300.millis))): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /x HTTP/1.1\r\nHost: h\r\nContent-Length: 1048576\r\n\r\n")
        c.send(new Array[Byte](1024))
        val e = Await.result(failure.future, 3.seconds)
        assert(e.isInstanceOf[StreamAborted])
        assert(e.getMessage == "body read timed out")
        c.socket.setSoTimeout(3000)
        val r = c.readResponse()
        assert(r.status == 400)
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assertEofWithin(c, 3000)

  test("slow but steady upload survives"):
    withServer(countBody, config.copy(bodyReadTimeout = 1.second)): server =>
      TestClient.using(server.port): c =>
        val chunk = new Array[Byte](65536)
        val chunks = 20 // 20 x 150 ms = 3 s
        c.send(s"PUT /x HTTP/1.1\r\nHost: h\r\nContent-Length: ${chunks.toLong * chunk.length}\r\n\r\n")
        for _ <- 1 to chunks do
          Thread.sleep(150)
          c.send(chunk)
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == (chunks.toLong * chunk.length).toString)

  test("stalled download is closed and the body cancelled"):
    val total = 256L << 20
    val cancelled = Promise[Unit]()
    val body = new ByteStream:
      private var sent = 0L
      def read(): Future[Option[ByteBuffer]] = synchronized:
        if cancelled.isCompleted then Future.failed(new StreamAborted("cancelled"))
        else if sent >= total then Future.successful(None)
        else
          sent += 65536
          Future.successful(Some(ByteBuffer.allocate(65536)))
      def cancel(): Unit = cancelled.trySuccess(())
    withServer(_ => Future.successful(HttpResponse(200, Headers.empty, body, Some(total)))): server =>
      TestClient.using(server.port): c =>
        c.send("GET /x HTTP/1.1\r\nHost: h\r\n\r\n")
        Await.result(cancelled.future, 3.seconds)

  test("a keep-alive connection's second request is not hit by the first's timers"):
    // Request 1's header timer (armed at 0 ms, due at 1500) and the idle timer armed after its response (~800 ms,
    // due ~1800) would both fire inside request 2's header phase (~1300-2000 ms) if left running; every real
    // deadline has at least 500 ms of slack.
    val keepAliveConfig = config.copy(idleTimeout = 1.second, headerTimeout = 1500.millis)
    val handler: HttpHandler = req =>
      Future(Thread.sleep(100)).flatMap(_ => countBody.handle(req))
    withServer(handler, keepAliveConfig): server =>
      TestClient.using(server.port): c =>
        for i <- 1 to 2 do
          if i > 1 then Thread.sleep(500)
          c.send("GET /x HTTP/1.1\r\n")
          Thread.sleep(700)
          c.send("Host: h\r\n\r\n")
          val r = c.readResponse()
          assert(r.status == 200)
          assert(r.bodyString == "0")

  test("a slow but steady download of one large buffer survives"):
    // The client drains at most ~5 MiB/s, so the 24 MiB buffer takes ~5 s to flush and its one write completes only
    // once all but the kernel buffers (up to ~4 MiB here) has drained, ~4 s in: well past the 2 s writeTimeout, so
    // only partial-flush progress keeps it alive. The timeout is not 300 ms: the kernel send buffer only reports
    // writable again once about half of it has drained, which at this rate can take ~400 ms with no flush progress
    // visible to Netty.
    val total = 24 << 20
    val body = ByteStream(new Array[Byte](total))
    val response = HttpResponse(200, Headers.empty, body, Some(total.toLong))
    withServer(_ => Future.successful(response), config.copy(writeTimeout = 2.seconds)): server =>
      val socket = new Socket()
      try
        socket.setReceiveBufferSize(65536)
        socket.connect(new InetSocketAddress("127.0.0.1", server.port), 5000)
        socket.setSoTimeout(5000)
        socket.getOutputStream.write("GET /x HTTP/1.1\r\nHost: h\r\n\r\n".getBytes(UTF_8))
        val in = socket.getInputStream
        val buf = new Array[Byte](65536)
        // The head and the first body bytes go out in one flush, so the first read holds the whole head.
        val first = in.read(buf)
        val head = new String(buf, 0, first, UTF_8)
        assert(head.startsWith("HTTP/1.1 200 "))
        val headEnd = head.indexOf("\r\n\r\n")
        assert(headEnd > 0)
        var received = (first - headEnd - 4).toLong
        var eof = false
        while !eof && received < total do
          Thread.sleep(100)
          var batch = 0
          while !eof && batch < (512 << 10) && received + batch < total do
            val n = in.read(buf)
            if n < 0 then eof = true else batch += n
          received += batch
        assert(!eof, s"connection closed after $received body bytes")
        assert(received == total)
      finally socket.close()

  test("a body read timeout after the response started lets the response finish"):
    val handler: HttpHandler = req =>
      val readFailed = drain(req.body).failed
      val body = new ByteStream:
        private var step = 0
        def read(): Future[Option[ByteBuffer]] = synchronized:
          step += 1
          step match
            case 1 => Future.successful(Some(ByteBuffer.wrap("start;".getBytes(UTF_8))))
            case 2 => readFailed.map(e => Some(ByteBuffer.wrap(e.getMessage.getBytes(UTF_8))))
            case _ => Future.successful(None)
        def cancel(): Unit = ()
      Future.successful(HttpResponse(200, Headers.empty, body, None))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.socket.setSoTimeout(3000)
        c.send("PUT /x HTTP/1.1\r\nHost: h\r\nContent-Length: 1048576\r\n\r\n")
        c.send(new Array[Byte](1024))
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "start;body read timed out")
        assert(r.header("connection").exists(_.equalsIgnoreCase("close")))
        assertEofWithin(c, 3000)
