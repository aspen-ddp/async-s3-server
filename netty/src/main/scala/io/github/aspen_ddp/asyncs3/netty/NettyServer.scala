package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.HttpHandler
import io.netty.bootstrap.ServerBootstrap
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.channel.{
  Channel, ChannelInitializer, ChannelOption, EventLoopGroup, MultiThreadIoEventLoopGroup, WriteBufferWaterMark
}
import io.netty.channel.nio.NioIoHandler
import io.netty.handler.codec.http.{HttpDecoderConfig, HttpServerCodec}
import java.net.InetSocketAddress
import java.util.concurrent.TimeUnit
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*

/** Listener settings. `maxChunkBytes` bounds the size of each buffer a request body delivers to the handler.
  * `ioThreads = 0` uses Netty's default number of event-loop threads. `writeBufferLowWaterMark` and
  * `writeBufferHighWaterMark` are each connection's write-buffer water marks: the response body is read while the
  * channel is writable (queued bytes under the high mark), overlapping with the writes, and is not read again once
  * the high mark is passed until the queue drains below the low mark.
  *
  * Timeouts:
  *  - `idleTimeout`: a connection with no request in progress and no bytes of a new one is closed silently.
  *  - `headerTimeout`: a request's head must be complete this long after its first byte arrived, else `408` with
  *    `Connection: close`.
  *  - `bodyReadTimeout`: a request-body `read()` that sees no bytes arrive for this long fails with
  *    `StreamAborted("body read timed out")`, and the connection is closed once the response is done.
  *  - `writeTimeout`: a response whose queued bytes make no flush progress (not even a partial write of a large
  *    buffer) for this long is abandoned: its body is cancelled and the connection closed.
  *
  * Lingering close: whenever the connection closes after a response (one sent before the body was fully received, a
  * `400`/`408`/`414`/`431` rejection, `Connection: close`, or a body ended by the close), request bytes may
  * still be unread (the rest of a body, or pipelined requests), so the output is shut down once the response is
  * flushed and input is read and discarded until EOF (a client that is done closes on the FIN), `lingerBytes`
  * discarded, or `lingerTimeout` elapsed since the response was written, whichever is first; then the connection
  * is closed. `lingerTimeout` also caps how long such a connection lives if the client never reads the response.
  * `lingerBytes` counts from the shutdown: bytes the decoder skips before a rejection is flushed are bounded only by
  * `lingerTimeout`.
  */
final case class NettyServerConfig(
  host: String = "127.0.0.1",
  port: Int = 0,
  maxInitialLineBytes: Int = 8192,
  maxHeaderBytes: Int = 16384,
  maxChunkBytes: Int = 65536,
  ioThreads: Int = 0,
  idleTimeout: FiniteDuration = 60.seconds,
  headerTimeout: FiniteDuration = 30.seconds,
  bodyReadTimeout: FiniteDuration = 60.seconds,
  writeTimeout: FiniteDuration = 60.seconds,
  lingerTimeout: FiniteDuration = 2.seconds,
  lingerBytes: Long = 4L * 1024 * 1024,
  writeBufferLowWaterMark: Int = 32 * 1024,
  writeBufferHighWaterMark: Int = 64 * 1024)

/** An HTTP/1.1 server running an [[HttpHandler]] on Netty.
  *
  *  - Request bodies are pulled: the socket is read only while the handler has a `read()` outstanding on the body.
  *  - Each connection serves one request at a time; pipelined requests wait for the response before them.
  *  - The raw path and query reach the handler undecoded; an absolute-form target (`http://host/p`) is reduced to
  *    its path, so the path always starts with `/`. Any other target not starting with `/` (`*`, `foo`) gets `400`
  *    with `Connection: close`.
  *
  * Failures and connection management:
  *  - Client disconnect (close or socket error) fails a pending body `read()` with `StreamAborted`, and every later
  *    read too.
  *  - A response sent before the request body was fully received carries `Connection: close`; the connection is
  *    closed after it, lingering (see [[NettyServerConfig]]) so that the client can read the response rather than
  *    a reset. The rest of the body never reaches the handler.
  *  - A handler whose `Future` fails, or that throws, or that returns a response that cannot be sent (an invalid
  *    header), gets a `500` with an empty body if no response byte was sent yet; otherwise (e.g. its body fails
  *    mid-stream) the connection is closed. Failures are logged to `System.err`.
  *  - `Expect: 100-continue` on an HTTP/1.1 request (alone or among comma-separated expectations) is answered with
  *    `100 Continue` when the handler first reads the body, and only if no response head was written yet: a handler
  *    that rejects without reading never invites the upload. The `Expect` header reaches the handler. Other
  *    expectations are ignored (no `417`), as S3 ignores them.
  *  - Responses that never have a body (to HEAD, or 1xx, 204, 205, 304) carry only the handler's own
  *    `Content-Length`, if any (a `205` always gets `Content-Length: 0`); their body is cancelled unread.
  *  - A request line over `maxInitialLineBytes` gets `414`, headers over `maxHeaderBytes` get `431`, any other
  *    undecodable request `400`, each with `Connection: close`, then the connection is closed, lingering.
  *  - A request with both `Transfer-Encoding` and `Content-Length`, or more than one `Content-Length` value (even
  *    equal ones), is undecodable: `400` with `Connection: close`, handler not called. The decoder never strips or
  *    merges framing headers, whatever Netty's system properties say.
  *  - `Connection: close` from the client, or HTTP/1.0 without `Connection: keep-alive`, closes the connection
  *    after the response (which says `Connection: close`). An HTTP/1.0 response of unknown length is sent without
  *    chunked encoding and ended by closing.
  *  - Idle connections, slow request heads, stalled uploads and stalled downloads time out as described on
  *    [[NettyServerConfig]]; a slow handler is never timed.
  */
final class NettyServer private (channel: Channel, groups: Seq[EventLoopGroup]):

  /** The port the listener is bound to. */
  def port: Int = channel.localAddress().asInstanceOf[InetSocketAddress].getPort

  /** Runs `task` on the given `ExecutionContext` every `period`, the first time one `period` from now, until the
    * server is closed.
    */
  private[netty] def repeat(period: FiniteDuration)(task: => Unit)(using ec: ExecutionContext): Unit =
    val due: Runnable = () => ec.execute(() => task)
    channel.eventLoop().scheduleAtFixedRate(due, period.toNanos, period.toNanos, TimeUnit.NANOSECONDS)

  /** Closes the listener and shuts down the event loops, closing every connection. */
  def close(): Unit =
    channel.close().syncUninterruptibly()
    NettyServer.shutdown(groups)

object NettyServer:

  /** Binds synchronously and starts serving; handler code runs on the given `ExecutionContext`. */
  def start(handler: HttpHandler, config: NettyServerConfig = NettyServerConfig())(using
    ExecutionContext): NettyServer =
    val factory = NioIoHandler.newFactory()
    val boss = new MultiThreadIoEventLoopGroup(1, factory)
    val workers = new MultiThreadIoEventLoopGroup(config.ioThreads, factory)
    val groups = Seq(boss, workers)
    try
      val bootstrap = new ServerBootstrap()
        .group(boss, workers)
        .channel(classOf[NioServerSocketChannel])
        .childOption(ChannelOption.AUTO_READ, java.lang.Boolean.FALSE)
        .childOption(
          ChannelOption.WRITE_BUFFER_WATER_MARK,
          new WriteBufferWaterMark(config.writeBufferLowWaterMark, config.writeBufferHighWaterMark))
        .childHandler(new ChannelInitializer[SocketChannel]:
          override def initChannel(ch: SocketChannel): Unit =
            ch.pipeline()
              .addLast("http-codec", new HttpServerCodec(decoderConfig(config)))
              .addLast("connection", new ConnectionHandler(handler, config)))
      val channel = bootstrap.bind(config.host, config.port).syncUninterruptibly().channel()
      new NettyServer(channel, groups)
    catch
      case e: Throwable =>
        shutdown(groups)
        throw e

  /** Decoder settings. Ambiguous framing is pinned to rejection rather than left to Netty's defaults: with the
    * system property `io.netty.handler.codec.http.rfc9112TransferEncoding=false` Netty would instead drop
    * `Content-Length` from a request that also has `Transfer-Encoding`, and pass it on.
    */
  private[netty] def decoderConfig(config: NettyServerConfig): HttpDecoderConfig =
    new HttpDecoderConfig()
      .setMaxInitialLineLength(config.maxInitialLineBytes)
      .setMaxHeaderSize(config.maxHeaderBytes)
      .setMaxChunkSize(config.maxChunkBytes)
      .setUseRfc9112TransferEncoding(true)
      .setAllowDuplicateContentLengths(false)

  private def shutdown(groups: Seq[EventLoopGroup]): Unit =
    val done = groups.map(_.shutdownGracefully(0, 2, TimeUnit.SECONDS))
    done.foreach(_.awaitUninterruptibly(10, TimeUnit.SECONDS))
