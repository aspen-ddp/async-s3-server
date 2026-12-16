package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.{Headers, HttpHandler, HttpRequest, StreamAborted}
import io.netty.channel.{ChannelHandlerContext, ChannelInboundHandlerAdapter}
import io.netty.handler.codec.http.{HttpContent, HttpObject, HttpRequest as NettyRequest}
import io.netty.util.ReferenceCountUtil
import java.util.ArrayDeque
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/** Serves one connection, one request at a time: decoded request -> [[HttpHandler]] (on the `ExecutionContext`) ->
  * response. The channel runs with auto-read off; while a request is in flight the socket is read only on behalf
  * of its [[RequestBody]], and once the response completes `ctx.read()` asks for the next request. Messages of
  * pipelined requests that arrive early wait in a backlog. All state here is confined to the channel's event loop.
  */
private[netty] final class ConnectionHandler(handler: HttpHandler)(using ec: ExecutionContext)
    extends ChannelInboundHandlerAdapter:
  /** Body of the request in flight; null when idle. */
  private var body: RequestBody | Null = null

  /** Messages that arrived after the in-flight request's body ended, belonging to later requests. */
  private val backlog = new ArrayDeque[HttpObject]

  override def channelActive(ctx: ChannelHandlerContext): Unit =
    ctx.read()
    ctx.fireChannelActive()

  override def channelRead(ctx: ChannelHandlerContext, msg: Any): Unit = msg match
    case o: HttpObject => dispatch(ctx, o)
    case other => ReferenceCountUtil.release(other)

  override def channelReadComplete(ctx: ChannelHandlerContext): Unit =
    if body != null then body.nn.readComplete()

  override def channelInactive(ctx: ChannelHandlerContext): Unit =
    if body != null then body.nn.fail(new StreamAborted("Connection closed"))
    while !backlog.isEmpty do ReferenceCountUtil.release(backlog.poll())
    ctx.fireChannelInactive()

  override def channelWritabilityChanged(ctx: ChannelHandlerContext): Unit =
    ResponseWriter.writabilityChanged(ctx)
    ctx.fireChannelWritabilityChanged()

  override def exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable): Unit =
    System.err.println(s"Closing connection ${ctx.channel().remoteAddress()}: $cause")
    if body != null then body.nn.fail(new StreamAborted("Connection failed", cause))
    ctx.close()

  private def dispatch(ctx: ChannelHandlerContext, o: HttpObject): Unit =
    val current = body
    if o.decoderResult().isFailure then
      ReferenceCountUtil.release(o)
      ctx.close()
    else if current != null && !current.fullyReceived then
      o match
        case c: HttpContent => current.offer(c)
        case other => ReferenceCountUtil.release(other)
    else if current != null then
      backlog.add(o)
    else
      o match
        case r: NettyRequest =>
          startRequest(ctx, r)
          r match
            case c: HttpContent => body.nn.offer(c)
            case _ => ()
        case other => ReferenceCountUtil.release(other)

  private def startRequest(ctx: ChannelHandlerContext, r: NettyRequest): Unit =
    val b = new RequestBody(ctx)
    body = b
    val uri = r.uri()
    val q = uri.indexOf('?')
    val (rawPath, rawQuery) = if q < 0 then (uri, "") else (uri.substring(0, q), uri.substring(q + 1))
    val headers = Headers(r.headers().iteratorAsString().asScala.map(e => e.getKey -> e.getValue).toVector)
    val request = HttpRequest(r.method().name(), rawPath, rawQuery, headers, b)
    Future(handler.handle(request)).flatten
      .flatMap(response => ResponseWriter.write(ctx, request, response))
      .onComplete(result => ctx.executor().execute(() => requestDone(ctx, b, result)))

  /** Runs on the event loop once the response is written (or failed). */
  private def requestDone(ctx: ChannelHandlerContext, b: RequestBody, result: Try[Unit]): Unit =
    result match
      case Failure(e) =>
        System.err.println(s"Request failed, closing connection ${ctx.channel().remoteAddress()}: $e")
        b.fail(new StreamAborted("Request failed", e))
        ctx.close()
      case Success(_) if !b.fullyReceived =>
        // The rest of the body is still on the wire, so the next request cannot be found.
        b.fail(new StreamAborted("Response sent before the request body was read"))
        ctx.close()
      case Success(_) =>
        body = null
        while !backlog.isEmpty && (body == null || !body.nn.fullyReceived) do dispatch(ctx, backlog.poll())
        if body == null then ctx.read()
