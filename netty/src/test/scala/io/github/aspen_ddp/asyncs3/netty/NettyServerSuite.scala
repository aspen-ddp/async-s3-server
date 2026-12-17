package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.*
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import java.util.zip.CRC32
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.{ExecutionContext, Future, Promise}

class NettyServerSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def withServer[T](handler: HttpHandler)(f: NettyServer => T): T =
    val server = NettyServer.start(handler)
    try f(server)
    finally server.close()

  private def textResponse(s: String): HttpResponse =
    val bytes = s.getBytes(UTF_8)
    HttpResponse(200, Headers("Content-Type" -> "text/plain"), ByteStream(bytes), Some(bytes.length.toLong))

  /** Reads a stream to its end, passing each buffer to `f`; never holds the whole body. */
  private def drain(s: ByteStream)(f: ByteBuffer => Unit): Future[Unit] =
    s.read().flatMap:
      case None => Future.unit
      case Some(buf) =>
        f(buf)
        drain(s)(f)

  /** A deterministic, non-repeating byte pattern, generated a block at a time. */
  private final class Pattern(blockSize: Int):
    private val rnd = new java.util.Random(42)
    val block = new Array[Byte](blockSize)
    def next(): Array[Byte] =
      rnd.nextBytes(block)
      block

  test("passes method, raw path, raw query and headers through undecoded"):
    val handler: HttpHandler = req =>
      Future.successful(textResponse(s"${req.method} ${req.rawPath} ${req.rawQuery} ${req.headers.get("x-test")}"))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("GET /bkt/a%2Fb%20c?list-type=2&prefix=x%2F HTTP/1.1\r\nHost: h\r\nX-Test: v\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == "GET /bkt/a%2Fb%20c list-type=2&prefix=x%2F Some(v)")

  test("streams a 1 GiB request body to the handler"):
    val total = 1L << 30
    val handler: HttpHandler = req =>
      val crc = new CRC32
      var count = 0L
      drain(req.body) { buf =>
        count += buf.remaining()
        crc.update(buf)
      }.map(_ => textResponse(s"$count ${crc.getValue}"))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send(s"PUT /bkt/big HTTP/1.1\r\nHost: h\r\nContent-Length: $total\r\n\r\n")
        val pattern = new Pattern(65536)
        val crc = new CRC32
        var sent = 0L
        while sent < total do
          val b = pattern.next()
          c.out.write(b)
          crc.update(b)
          sent += b.length
        c.out.flush()
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == s"$total ${crc.getValue}")

  test("maxChunkBytes bounds the pieces the handler reads"):
    val total = 1 << 20
    val maxSeen = new java.util.concurrent.atomic.AtomicInteger
    val handler: HttpHandler = req =>
      var count = 0L
      drain(req.body) { buf =>
        maxSeen.accumulateAndGet(buf.remaining(), math.max)
        count += buf.remaining()
      }.map(_ => textResponse(count.toString))
    val server = NettyServer.start(handler, NettyServerConfig(maxChunkBytes = 4096))
    try
      TestClient.using(server.port): c =>
        c.send(s"PUT /bkt/k HTTP/1.1\r\nHost: h\r\nContent-Length: $total\r\n\r\n")
        c.out.write(new Array[Byte](total))
        c.out.flush()
        val r = c.readResponse()
        assert(r.bodyString == total.toString)
        assert(maxSeen.get() > 0 && maxSeen.get() <= 4096)
    finally server.close()

  test("request body applies backpressure"):
    val total = 256L << 20
    val release = Promise[Unit]()
    val received = new AtomicLong
    val handler: HttpHandler = req =>
      release.future
        .flatMap(_ => drain(req.body)(buf => received.addAndGet(buf.remaining())))
        .map(_ => textResponse(received.get.toString))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        val written = new AtomicLong
        val writerFailure = new AtomicReference[Throwable]
        val writer = new Thread(() =>
          try
            c.send(s"PUT /bkt/slow HTTP/1.1\r\nHost: h\r\nContent-Length: $total\r\n\r\n")
            val block = new Array[Byte](65536)
            while written.get < total do
              c.out.write(block)
              written.addAndGet(block.length)
            c.out.flush()
          catch case e: Exception => writerFailure.set(e)
        )
        writer.setDaemon(true)
        writer.start()
        Thread.sleep(2000)
        val writtenWhilePaused = written.get
        assert(
          writtenWhilePaused < (64L << 20),
          s"client wrote $writtenWhilePaused bytes while the handler waited; writer failure: ${writerFailure.get}")
        release.success(())
        writer.join(60000)
        assert(written.get == total, s"writer failure: ${writerFailure.get}")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == total.toString)

  test("serves sequential requests on one connection"):
    val handler: HttpHandler = req =>
      ByteStream.readAll(req.body, 1 << 20).map(b => textResponse(s"${req.rawPath}:${new String(b, UTF_8)}"))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send("PUT /one HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello")
        val r1 = c.readResponse()
        assert(r1.status == 200)
        assert(r1.bodyString == "/one:hello")
        c.send("PUT /two HTTP/1.1\r\nHost: h\r\nContent-Length: 3\r\n\r\nbye")
        val r2 = c.readResponse()
        assert(r2.status == 200)
        assert(r2.bodyString == "/two:bye")

  test("pipelined requests are answered in order"):
    val handler: HttpHandler = req =>
      ByteStream.readAll(req.body, 1 << 20).map(b => textResponse(s"${req.rawPath}:${new String(b, UTF_8)}"))
    withServer(handler): server =>
      TestClient.using(server.port): c =>
        c.send(
          "PUT /a HTTP/1.1\r\nHost: h\r\nContent-Length: 1\r\n\r\nx" +
            "GET /b HTTP/1.1\r\nHost: h\r\n\r\n" +
            "PUT /c HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nyz\r\n0\r\n\r\n")
        assert(c.readResponse().bodyString == "/a:x")
        assert(c.readResponse().bodyString == "/b:")
        assert(c.readResponse().bodyString == "/c:yz")
