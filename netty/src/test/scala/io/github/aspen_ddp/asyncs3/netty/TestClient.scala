package io.github.aspen_ddp.asyncs3.netty

import java.io.{BufferedInputStream, ByteArrayOutputStream, EOFException, InputStream, OutputStream}
import java.net.{InetSocketAddress, Socket}
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}

/** Raw-socket HTTP/1.1 client for tests: sends bytes as given and parses responses by hand, so tests see exactly
  * what is on the wire. A positive `receiveBufferSize` is set on the socket before it connects.
  */
final class TestClient(port: Int, timeoutMillis: Int = 30000, receiveBufferSize: Int = 0):
  import TestClient.*

  val socket: Socket = new Socket()
  if receiveBufferSize > 0 then socket.setReceiveBufferSize(receiveBufferSize)
  socket.connect(new InetSocketAddress("127.0.0.1", port), timeoutMillis)
  socket.setSoTimeout(timeoutMillis)

  val in: InputStream = new BufferedInputStream(socket.getInputStream, 65536)
  val out: OutputStream = socket.getOutputStream

  def send(bytes: Array[Byte]): Unit =
    out.write(bytes)
    out.flush()

  def send(s: String): Unit = send(s.getBytes(ISO_8859_1))

  /** Reads a status line and headers. */
  def readHead(): Head =
    val statusLine = readLine()
    val parts = statusLine.split(" ", 3)
    if parts.length < 2 || !parts(0).startsWith("HTTP/") then
      throw new IllegalStateException(s"Bad status line: $statusLine")
    val headers = Vector.newBuilder[(String, String)]
    var line = readLine()
    while line.nonEmpty do
      val i = line.indexOf(':')
      headers += (line.substring(0, i).trim -> line.substring(i + 1).trim)
      line = readLine()
    Head(parts(1).toInt, headers.result())

  /** Streams the body of a response with the given head to `consume(buf, off, len)`, returning its length. Uses
    * Content-Length, chunked encoding, or reads to EOF when neither is present.
    */
  def readBody(head: Head)(consume: (Array[Byte], Int, Int) => Unit): Long =
    val buf = new Array[Byte](65536)
    def copy(n: Long): Unit =
      var left = n
      while left > 0 do
        val r = in.read(buf, 0, math.min(left, buf.length.toLong).toInt)
        if r < 0 then throw new EOFException(s"EOF with $left body bytes missing")
        consume(buf, 0, r)
        left -= r
    if head.header("transfer-encoding").exists(_.equalsIgnoreCase("chunked")) then
      var total = 0L
      var size = java.lang.Long.parseLong(readLine().takeWhile(_ != ';').trim, 16)
      while size > 0 do
        copy(size)
        total += size
        if readLine().nonEmpty then throw new IllegalStateException("Missing CRLF after chunk")
        size = java.lang.Long.parseLong(readLine().takeWhile(_ != ';').trim, 16)
      while readLine().nonEmpty do () // trailers
      total
    else head.header("content-length") match
      case Some(n) =>
        copy(n.toLong)
        n.toLong
      case None =>
        var total = 0L
        var r = in.read(buf)
        while r >= 0 do
          consume(buf, 0, r)
          total += r
          r = in.read(buf)
        total

  /** Reads a whole response; for small bodies only. */
  def readResponse(): Response =
    val head = readHead()
    val body = new ByteArrayOutputStream()
    readBody(head)((b, off, len) => body.write(b, off, len))
    Response(head.status, head.headers, body.toByteArray)

  def close(): Unit = socket.close()

  private def readLine(): String =
    val sb = new StringBuilder
    var c = in.read()
    while c != '\n' do
      if c < 0 then throw new EOFException("EOF while reading a line")
      if c != '\r' then sb.append(c.toChar)
      c = in.read()
    sb.toString

object TestClient:

  final case class Head(status: Int, headers: Vector[(String, String)]):
    def header(name: String): Option[String] =
      headers.collectFirst { case (n, v) if n.equalsIgnoreCase(name) => v }

  final case class Response(status: Int, headers: Vector[(String, String)], body: Array[Byte]):
    def header(name: String): Option[String] =
      headers.collectFirst { case (n, v) if n.equalsIgnoreCase(name) => v }
    def bodyString: String = new String(body, UTF_8)

  /** Opens a connection, runs `f`, and closes it. */
  def using[T](port: Int)(f: TestClient => T): T =
    val c = new TestClient(port)
    try f(c)
    finally c.close()
