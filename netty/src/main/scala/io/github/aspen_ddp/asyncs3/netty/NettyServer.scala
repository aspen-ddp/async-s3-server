package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.HttpHandler
import io.netty.bootstrap.ServerBootstrap
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.channel.{Channel, ChannelInitializer, ChannelOption, EventLoopGroup, MultiThreadIoEventLoopGroup}
import io.netty.channel.nio.NioIoHandler
import io.netty.handler.codec.http.HttpServerCodec
import java.net.InetSocketAddress
import java.util.concurrent.TimeUnit
import scala.concurrent.ExecutionContext

/** Listener settings. `ioThreads = 0` uses Netty's default number of event-loop threads. */
final case class NettyServerConfig(
  host: String = "127.0.0.1",
  port: Int = 0,
  maxInitialLineBytes: Int = 8192,
  maxHeaderBytes: Int = 16384,
  ioThreads: Int = 0)

/** An HTTP/1.1 server running an [[HttpHandler]] on Netty.
  *
  *  - Request bodies are pulled: the socket is read only while the handler has a `read()` outstanding on the body.
  *  - Each connection serves one request at a time; pipelined requests wait for the response before them.
  *  - The raw path and query reach the handler undecoded.
  */
final class NettyServer private (channel: Channel, groups: Seq[EventLoopGroup]):

  /** The port the listener is bound to. */
  def port: Int = channel.localAddress().asInstanceOf[InetSocketAddress].getPort

  /** Closes the listener and shuts down the event loops, closing every connection. */
  def close(): Unit =
    channel.close().syncUninterruptibly()
    NettyServer.shutdown(groups)

object NettyServer:

  private val ChunkBytes = 8192

  /** Binds synchronously and starts serving; handler code runs on the given `ExecutionContext`. */
  def start(handler: HttpHandler, config: NettyServerConfig = NettyServerConfig())(using ExecutionContext): NettyServer =
    val factory = NioIoHandler.newFactory()
    val boss = new MultiThreadIoEventLoopGroup(1, factory)
    val workers = new MultiThreadIoEventLoopGroup(config.ioThreads, factory)
    val groups = Seq(boss, workers)
    try
      val bootstrap = new ServerBootstrap()
        .group(boss, workers)
        .channel(classOf[NioServerSocketChannel])
        .childOption(ChannelOption.AUTO_READ, java.lang.Boolean.FALSE)
        .childHandler(new ChannelInitializer[SocketChannel]:
          override def initChannel(ch: SocketChannel): Unit =
            ch.pipeline()
              .addLast("http-codec", new HttpServerCodec(config.maxInitialLineBytes, config.maxHeaderBytes, ChunkBytes))
              .addLast("connection", new ConnectionHandler(handler)))
      val channel = bootstrap.bind(config.host, config.port).syncUninterruptibly().channel()
      new NettyServer(channel, groups)
    catch
      case e: Throwable =>
        shutdown(groups)
        throw e

  private def shutdown(groups: Seq[EventLoopGroup]): Unit =
    val done = groups.map(_.shutdownGracefully(0, 2, TimeUnit.SECONDS))
    done.foreach(_.awaitUninterruptibly(10, TimeUnit.SECONDS))
