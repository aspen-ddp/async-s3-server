package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.{ByteStream, HttpRequest, HttpResponse, StreamAborted}
import io.netty.buffer.Unpooled
import io.netty.channel.{ChannelFuture, ChannelFutureListener, ChannelHandlerContext}
import io.netty.handler.codec.http.{
  DefaultHttpContent, DefaultHttpResponse, HttpHeaderNames, HttpHeaderValues, HttpResponseStatus, HttpVersion,
  LastHttpContent
}
import io.netty.util.AttributeKey
import java.nio.ByteBuffer
import java.util.concurrent.RejectedExecutionException
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** Writes one response to a channel, pulling its body with backpressure.
  *
  * The writer owns the framing headers: a handler's `Transfer-Encoding` is always dropped, and `Content-Length`
  * follows `contentLength` (`Some(n)`: `Content-Length: n`; `None`: chunked, no `Content-Length`). A HEAD response
  * is the exception: a handler-supplied `Content-Length` is kept as given, the body is cancelled unread, and only the
  * head is sent.
  *
  * The body is pulled one buffer at a time: the next `read()` is issued only once the previous buffer's write has
  * completed and the channel is writable, so a slow client stops the body from being read. A body that yields more
  * or fewer bytes than a known `contentLength` fails the write (the caller closes the connection); the excess is
  * never sent. If the channel closes first, the body is cancelled.
  *
  * All state is confined to the channel's event loop. [[ConnectionHandler]] must forward
  * `channelWritabilityChanged` to [[ResponseWriter.writabilityChanged]].
  */
private[netty] object ResponseWriter:

  private val Active = AttributeKey.valueOf[Writer]("asyncs3.responseWriter")

  /** Writes `response` to `request`; completes when the last byte is flushed, fails if the body or channel fails. */
  def write(ctx: ChannelHandlerContext, request: HttpRequest, response: HttpResponse)(using
    ExecutionContext): Future[Unit] =
    val isHead = request.method == "HEAD"
    Try(head(isHead, response)) match
      case Failure(e) =>
        cancelQuietly(response.body)
        Future.failed(e)
      case Success(h) =>
        val w = new Writer(ctx, isHead, h, response)
        try ctx.executor().execute(() => w.start())
        catch case e: RejectedExecutionException => w.abort(new StreamAborted("Connection closed", e))
        w.result

  /** Resumes the channel's active writer, if it was waiting for the channel to become writable. Event loop only. */
  def writabilityChanged(ctx: ChannelHandlerContext): Unit =
    val w = ctx.channel().attr(Active).get()
    if w != null then w.writabilityChanged()

  private def cancelQuietly(body: ByteStream): Unit =
    try body.cancel()
    catch case NonFatal(_) => ()

  /** Builds the response head, applying the framing rules. Throws on an invalid status or header. */
  private def head(isHead: Boolean, response: HttpResponse): DefaultHttpResponse =
    val h = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.valueOf(response.status))
    val headers = h.headers()
    response.headers.entries.foreach((n, v) => headers.add(n, v))
    headers.remove(HttpHeaderNames.TRANSFER_ENCODING)
    if !(isHead && headers.contains(HttpHeaderNames.CONTENT_LENGTH)) then
      response.contentLength match
        case Some(n) => headers.set(HttpHeaderNames.CONTENT_LENGTH, n)
        case None =>
          headers.remove(HttpHeaderNames.CONTENT_LENGTH)
          headers.set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED)
    h

  private final class Writer(
    ctx: ChannelHandlerContext,
    isHead: Boolean,
    head: DefaultHttpResponse,
    response: HttpResponse)(using ExecutionContext):
    private val promise = Promise[Unit]()
    private val body = response.body
    private val expected = response.contentLength
    private var sent = 0L
    private var waitingForWritable = false
    private var done = false
    private val onClose: ChannelFutureListener = _ => finish(Failure(new StreamAborted("Connection closed")))

    def result: Future[Unit] = promise.future

    /** Runs on the event loop. */
    def start(): Unit = guarded:
      ctx.write(head)
      if isHead then
        body.cancel()
        whenWritten(ctx.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT))(finish(Success(())))
      else
        ctx.channel().attr(Active).set(this)
        ctx.channel().closeFuture().addListener(onClose)
        if !done then pull()

    /** Event loop only. */
    def writabilityChanged(): Unit = guarded:
      if waitingForWritable && !done && ctx.channel().isWritable then
        waitingForWritable = false
        pull()

    /** Safe from any thread; used when the event loop can no longer run tasks. */
    def abort(cause: Throwable): Unit =
      cancelQuietly(body)
      promise.tryFailure(cause)

    private def pull(): Unit =
      val f =
        try body.read()
        catch case NonFatal(e) => Future.failed(e)
      f.onComplete: r =>
        try ctx.executor().execute(() => if !done then received(r))
        catch case e: RejectedExecutionException => abort(new StreamAborted("Connection closed", e))

    private def received(r: Try[Option[ByteBuffer]]): Unit = guarded:
      r match
        case Failure(e) => finish(Failure(e))
        case Success(None) =>
          expected match
            case Some(n) if sent != n =>
              finish(Failure(new IllegalStateException(s"Response body ended after $sent of $n bytes")))
            case _ => whenWritten(ctx.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT))(finish(Success(())))
        case Success(Some(buf)) if !buf.hasRemaining => pull()
        case Success(Some(buf)) =>
          sent += buf.remaining()
          expected match
            case Some(n) if sent > n =>
              finish(Failure(new IllegalStateException(s"Response body longer than Content-Length $n")))
            case _ =>
              whenWritten(ctx.writeAndFlush(new DefaultHttpContent(Unpooled.wrappedBuffer(buf)))):
                if ctx.channel().isWritable then pull()
                else waitingForWritable = true

    /** Runs `next` on the event loop once `f` succeeds; fails the write if it does not. */
    private def whenWritten(f: ChannelFuture)(next: => Unit): Unit =
      f.addListener((f: ChannelFuture) =>
        if done then ()
        else if f.isSuccess then guarded(next)
        else if f.isCancelled then finish(Failure(new StreamAborted("Write cancelled")))
        else finish(Failure(f.cause())))

    /** Runs `f` on the event loop, failing the write if it throws, since Netty would only log the exception. */
    private def guarded(f: => Unit): Unit =
      try f
      catch case NonFatal(e) => finish(Failure(e))

    private def finish(r: Try[Unit]): Unit =
      if !done then
        done = true
        waitingForWritable = false
        ctx.channel().closeFuture().removeListener(onClose)
        if ctx.channel().attr(Active).get() eq this then ctx.channel().attr(Active).set(null)
        if r.isFailure then cancelQuietly(body)
        promise.complete(r)
