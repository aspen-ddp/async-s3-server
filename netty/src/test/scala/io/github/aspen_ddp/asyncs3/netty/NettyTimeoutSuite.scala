package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.*
import java.io.IOException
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

  private def withServer[T](handler: HttpHandler)(f: NettyServer => T): T =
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

  test("slow headers get 408"):
    withServer(countBody): server =>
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
    withServer(handler): server =>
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
    withServer(countBody): server =>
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
    val handler: HttpHandler = req =>
      Future(Thread.sleep(100)).flatMap(_ => countBody.handle(req))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        for _ <- 1 to 2 do
          // Each request's head arrives in two parts 100 ms apart, so header phases overlap stale timers' deadlines.
          c.send("GET /x HTTP/1.1\r\n")
          Thread.sleep(100)
          c.send("Host: h\r\n\r\n")
          val r = c.readResponse()
          assert(r.status == 200)
          assert(r.bodyString == "0")
          Thread.sleep(250)
