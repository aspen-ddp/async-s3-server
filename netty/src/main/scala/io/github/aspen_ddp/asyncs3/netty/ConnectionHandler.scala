package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.{Headers, HttpHandler, HttpRequest, HttpResponse, StreamAborted}
import io.netty.channel.{ChannelFuture, ChannelHandlerContext, ChannelInboundHandlerAdapter}
import io.netty.channel.socket.SocketChannel
import io.netty.handler.codec.http.{
  DefaultFullHttpResponse, HttpContent, HttpHeaderNames, HttpHeaderValues, HttpObject, HttpRequest as NettyRequest,
  HttpResponse as NettyResponse, HttpResponseStatus, HttpUtil, HttpVersion, TooLongHttpHeaderException,
  TooLongHttpLineException
}
import io.netty.util.ReferenceCountUtil
import java.util.ArrayDeque
import java.util.concurrent.RejectedExecutionException
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** Serves one connection, one request at a time: decoded request -> [[HttpHandler]] (on the `ExecutionContext`) ->
  * response. The channel runs with auto-read off; while a request is in flight the socket is read only on behalf
  * of its [[RequestBody]], and once the response completes `ctx.read()` asks for the next request. Messages of
  * pipelined requests that arrive early wait in a backlog. All state here is confined to the channel's event loop.
  *
  * Failure handling and connection management follow the rules listed on [[NettyServer]].
  */
private[netty] final class ConnectionHandler(handler: HttpHandler)(using ec: ExecutionContext)
    extends ChannelInboundHandlerAdapter:
  import ConnectionHandler.*

  /** Body of the request in flight; null when idle. */
  private var body: RequestBody | Null = null

  /** Messages that arrived after the in-flight request's body ended, belonging to later requests. */
  private val backlog = new ArrayDeque[HttpObject]

  /** Set once the connection is being closed: no further request is started. */
  private var closing = false

  override def channelActive(ctx: ChannelHandlerContext): Unit =
    ctx.read()
    ctx.fireChannelActive()

  override def channelRead(ctx: ChannelHandlerContext, msg: Any): Unit = msg match
    case o: HttpObject => dispatch(ctx, o)
    case other => ReferenceCountUtil.release(other)

  // While idle every message starts a request or closes the connection, and a read that yields only part of a
  // request head makes the codec (a ByteToMessageDecoder with auto-read off) ask for more itself.
  override def channelReadComplete(ctx: ChannelHandlerContext): Unit =
    if body != null then body.nn.readComplete()

  override def channelInactive(ctx: ChannelHandlerContext): Unit =
    closing = true
    if body != null then body.nn.fail(new StreamAborted("Connection closed"))
    releaseBacklog()
    ctx.fireChannelInactive()

  override def channelWritabilityChanged(ctx: ChannelHandlerContext): Unit =
    ResponseWriter.writabilityChanged(ctx)
    ctx.fireChannelWritabilityChanged()

  override def exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable): Unit =
    log(s"Closing connection ${ctx.channel().remoteAddress()}: $cause")
    closing = true
    if body != null then body.nn.fail(new StreamAborted("Connection failed", cause))
    ctx.close()

  private def dispatch(ctx: ChannelHandlerContext, o: HttpObject): Unit =
    val current = body
    if closing then
      ReferenceCountUtil.release(o)
    else if current != null && !current.fullyReceived then
      o match
        case c: HttpContent if c.decoderResult().isFailure =>
          val cause = c.decoderResult().cause()
          ReferenceCountUtil.release(c)
          log(s"Malformed request body, closing connection ${ctx.channel().remoteAddress()}: $cause")
          closing = true
          current.fail(new StreamAborted("Malformed request body", cause))
          ctx.close()
        case c: HttpContent => current.offer(c)
        case other => ReferenceCountUtil.release(other)
    else if current != null then
      backlog.add(o)
    else if o.decoderResult().isFailure then
      reject(ctx, o)
    else
      o match
        case r: NettyRequest =>
          splitTarget(r.uri()) match
            case None =>
              ReferenceCountUtil.release(r)
              rejectWith(ctx, HttpResponseStatus.BAD_REQUEST, s"invalid request target ${r.uri()}")
            case Some(_) if unsupportedExpectation(r) =>
              val expect = r.headers().getAll(HttpHeaderNames.EXPECT).asScala.mkString(", ")
              ReferenceCountUtil.release(r)
              rejectWith(ctx, HttpResponseStatus.EXPECTATION_FAILED, s"unsupported Expect: $expect")
            case Some(target) =>
              startRequest(ctx, r, target)
              r match
                case c: HttpContent => body.nn.offer(c)
                case _ => ()
        case other => ReferenceCountUtil.release(other)

  /** Answers a request the codec failed to decode, then closes. Only called while idle. */
  private def reject(ctx: ChannelHandlerContext, o: HttpObject): Unit =
    val cause = o.decoderResult().cause()
    ReferenceCountUtil.release(o)
    val status = cause match
      case _: TooLongHttpHeaderException => HttpResponseStatus.REQUEST_HEADER_FIELDS_TOO_LARGE
      case _: TooLongHttpLineException => HttpResponseStatus.REQUEST_URI_TOO_LONG
      case _ => HttpResponseStatus.BAD_REQUEST
    rejectWith(ctx, status, cause.toString)

  /** Answers `status` with `Connection: close` and closes, skipping whatever else arrives. Only called while idle. */
  private def rejectWith(ctx: ChannelHandlerContext, status: HttpResponseStatus, reason: String): Unit =
    log(s"Rejecting request from ${ctx.channel().remoteAddress()} with $status: $reason")
    closing = true
    releaseBacklog()
    val response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status)
    response.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0).set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
    ctx.writeAndFlush(response).addListener((_: ChannelFuture) => closeGracefully(ctx))

  private def startRequest(ctx: ChannelHandlerContext, r: NettyRequest, target: (String, String)): Unit =
    val b = new RequestBody(ctx, expectsContinue(r))
    body = b
    val (rawPath, rawQuery) = target
    val headers = Headers(r.headers().iteratorAsString().asScala.map(e => e.getKey -> e.getValue).toVector)
    val request = HttpRequest(r.method().name(), rawPath, rawQuery, headers, b)
    val prepare = connectionPolicy(b, HttpUtil.isKeepAlive(r), r.protocolVersion() == HttpVersion.HTTP_1_0)
    val remote = ctx.channel().remoteAddress()
    Future(handler.handle(request)).flatten
      .recover:
        case NonFatal(e) =>
          log(s"Handler failed for ${request.method} ${request.rawPath} from $remote, replying 500: $e")
          HttpResponse(500)
      .flatMap(response => ResponseWriter.write(ctx, request, response, prepare))
      .recoverWith:
        case f: ResponseWriter.WriteFailed if !f.committed =>
          log(s"Invalid response to ${request.method} ${request.rawPath} from $remote, replying 500: ${f.getCause}")
          ResponseWriter.write(ctx, request, HttpResponse(500), prepare)
      .onComplete: result =>
        try ctx.executor().execute(() => requestDone(ctx, b, result))
        catch case _: RejectedExecutionException => () // the event loop has shut down, taking the channel with it

  /** Runs on the event loop once the response is written (or failed). */
  private def requestDone(ctx: ChannelHandlerContext, b: RequestBody, result: Try[Boolean]): Unit =
    result match
      case Failure(e) =>
        log(s"Response failed, closing connection ${ctx.channel().remoteAddress()}: ${Option(e.getCause).getOrElse(e)}")
        closing = true
        b.fail(new StreamAborted("Request failed", e))
        ctx.close()
      case Success(false) =>
        // The client asked to close, or the rest of the body is still on the wire so the next request cannot be
        // found. The body is not drained.
        closing = true
        if !b.fullyReceived then b.fail(new StreamAborted("Response sent before the request body was read"))
        releaseBacklog()
        closeGracefully(ctx)
      case Success(true) =>
        body = null
        while !backlog.isEmpty && (body == null || !body.nn.fullyReceived) do dispatch(ctx, backlog.poll())
        if body == null && !closing then ctx.read()

  private def releaseBacklog(): Unit =
    while !backlog.isEmpty do ReferenceCountUtil.release(backlog.poll())

private[netty] object ConnectionHandler:

  private def log(msg: String): Unit = System.err.println(msg)

  /** Decides, just before the response head is written (on the event loop), whether the connection stays open, and
    * sets the `Connection` header to match. It stays open only if the client keeps it alive, the request body was
    * fully received, and the response neither says `Connection: close` nor needs the close to end its body.
    */
  private def connectionPolicy(b: RequestBody, clientKeepAlive: Boolean, http10: Boolean): NettyResponse => Boolean =
    head =>
      b.responseStarted()
      val h = head.headers()
      // HTTP/1.0 has no chunked encoding: send the body raw and end it by closing.
      val unframed = http10 && HttpUtil.isTransferEncodingChunked(head)
      if unframed then h.remove(HttpHeaderNames.TRANSFER_ENCODING)
      val keepAlive = clientKeepAlive && b.fullyReceived && !unframed && HttpUtil.isKeepAlive(head)
      if !keepAlive then h.set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
      else if http10 then h.set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE)
      keepAlive

  /** True for an HTTP/1.1 request whose `Expect` headers all say `100-continue` (case-insensitively). HTTP/1.0
    * requests never get a `100` (RFC 9110 §10.1.1).
    */
  private def expectsContinue(r: NettyRequest): Boolean =
    val values = r.headers().getAll(HttpHeaderNames.EXPECT).asScala
    r.protocolVersion() != HttpVersion.HTTP_1_0 && values.nonEmpty &&
      values.forall(_.trim.equalsIgnoreCase(HttpHeaderValues.CONTINUE.toString))

  /** True if the request has an `Expect` header with any value other than `100-continue`: it gets `417`. */
  private def unsupportedExpectation(r: NettyRequest): Boolean =
    r.headers().getAll(HttpHeaderNames.EXPECT).asScala
      .exists(v => !v.trim.equalsIgnoreCase(HttpHeaderValues.CONTINUE.toString))

  /** Sends FIN after what was written, then closes. Unread request bytes turn the close into a reset, but the FIN is
    * already ahead of it, so the client reads the response and then EOF rather than an error.
    */
  private def closeGracefully(ctx: ChannelHandlerContext): Unit =
    ctx.channel() match
      case ch: SocketChannel if ch.isActive => ch.shutdownOutput().addListener((_: ChannelFuture) => ctx.close())
      case _ => ctx.close()

  /** Splits a request target into undecoded path and query. An absolute-form target (`http://host/p?q`, as sent to
    * proxies) loses its scheme and authority, so the path starts with `/` (and is `/` when empty). Any other target
    * that does not start with `/` (`*`, `foo`, an authority) is invalid: `None`.
    */
  def splitTarget(uri: String): Option[(String, String)] =
    stripAuthority(uri).map: target =>
      val q = target.indexOf('?')
      if q < 0 then (target, "") else (target.substring(0, q), target.substring(q + 1))

  private def stripAuthority(uri: String): Option[String] =
    val s = uri.indexOf("://")
    val absolute = !uri.startsWith("/") && s > 0 &&
      uri.substring(0, s).forall(c => c.isLetterOrDigit || c == '+' || c == '-' || c == '.')
    if uri.startsWith("/") then Some(uri)
    else if !absolute then None
    else
      val end = uri.indexWhere(c => c == '/' || c == '?', s + 3) match
        case -1 => uri.length
        case i => i
      Some(if end < uri.length && uri.charAt(end) == '/' then uri.substring(end) else "/" + uri.substring(end))
