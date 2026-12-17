package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.*
import java.lang.management.ManagementFactory
import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future}

/** Loopback throughput by `maxChunkBytes`, not part of `sbt test`. Args: [totalMiB (default 2048)] [runs (3)].
  * Run: `sbt "netty/Test/runMain io.github.aspen_ddp.asyncs3.netty.ThroughputBenchmark"`
  */
object ThroughputBenchmark:
  given ExecutionContext = ExecutionContext.global

  private val sizes = Seq(8 << 10, 64 << 10, 256 << 10, 1 << 20)
  private val block = new Array[Byte](1 << 20)

  private def drain(s: ByteStream, n: Long): Future[Long] =
    s.read().flatMap:
      case None => Future.successful(n)
      case Some(b: ByteBuffer) => drain(s, n + b.remaining())

  private def cpuNanos: Long =
    ManagementFactory.getOperatingSystemMXBean.asInstanceOf[com.sun.management.OperatingSystemMXBean].getProcessCpuTime

  /** A body of `total` bytes served as 64 KiB buffers. */
  private def generated(total: Long): ByteStream = new ByteStream:
    private var left = total
    def read(): Future[Option[ByteBuffer]] = synchronized:
      if left <= 0 then Future.successful(None)
      else
        val n = math.min(left, 65536L).toInt
        left -= n
        Future.successful(Some(ByteBuffer.wrap(block, 0, n)))
    def cancel(): Unit = synchronized { left = 0 }

  private val handler: HttpHandler = req =>
    if req.method == "PUT" then
      drain(req.body, 0L).map(_ => HttpResponse(200, Headers(), ByteStream.empty, Some(0L)))
    else
      val n = req.rawQuery.toLong
      Future.successful(HttpResponse(200, Headers(), generated(n), Some(n)))

  /** Returns (MiB/s, CPU seconds) for one transfer of `total` bytes. */
  private def run(port: Int, upload: Boolean, total: Long): (Double, Double) =
    TestClient.using(port): c =>
      val cpu0 = cpuNanos
      val t0 = System.nanoTime()
      if upload then
        c.send(s"PUT /b/k HTTP/1.1\r\nHost: h\r\nContent-Length: $total\r\n\r\n")
        var sent = 0L
        while sent < total do
          val n = math.min(block.length.toLong, total - sent).toInt
          c.out.write(block, 0, n)
          sent += n
        c.out.flush()
        c.readResponse()
      else
        c.send(s"GET /b/k?$total HTTP/1.1\r\nHost: h\r\n\r\n")
        val head = c.readHead()
        c.readBody(head)((_, _, _) => ())
      val secs = (System.nanoTime() - t0) / 1e9
      ((total / 1048576.0) / secs, (cpuNanos - cpu0) / 1e9)

  def main(args: Array[String]): Unit =
    val mib = args.headOption.map(_.toLong).getOrElse(2048L)
    val runs = args.lift(1).map(_.toInt).getOrElse(3)
    val total = mib << 20
    println(s"${mib} MiB per transfer, $runs runs (mean), after a warm-up")
    println(f"${"chunk"}%10s ${"dir"}%9s ${"MiB/s"}%10s ${"cpu s"}%8s")
    for size <- sizes; upload <- Seq(true, false) do
      val server = NettyServer.start(handler, NettyServerConfig(maxChunkBytes = size))
      try
        run(server.port, upload, math.min(total, 256L << 20))
        val rs = (1 to runs).map(_ => run(server.port, upload, total))
        val dir = if upload then "upload" else "download"
        println(f"${size / 1024}%7d KiB $dir%9s ${rs.map(_._1).sum / runs}%10.0f ${rs.map(_._2).sum / runs}%8.2f")
      finally server.close()
