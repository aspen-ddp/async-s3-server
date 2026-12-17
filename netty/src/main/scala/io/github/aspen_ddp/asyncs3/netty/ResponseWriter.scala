package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.{ByteStream, HttpRequest, HttpResponse, StreamAborted}
import io.netty.buffer.Unpooled
import io.netty.channel.{ChannelFuture, ChannelFutureListener, ChannelHandlerContext}
import io.netty.handler.codec.http.{
  DefaultHttpContent, DefaultHttpResponse, HttpHeaderNames, HttpHeaderValues, HttpResponse as NettyResponse,
  HttpResponseStatus, HttpVersion, LastHttpContent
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
  * follows `contentLength` (`Some(n)`: `Content-Length: n`; `None`: chunked, no `Content-Length`). A response that
  * never has a body (to HEAD, or with status 1xx, 204, 205 or 304) is the exception: `contentLength` is ignored, a
  * handler-supplied `Content-Length` is kept as given (none is synthesised), no `Transfer-Encoding` is set, the body
  * is cancelled unread, and only the head is sent; the connection stays usable.
  *
  * The body is pulled one `read()` at a time while the channel is writable: each buffer is written and flushed, and
  * the next `read()` is issued at once if the channel is still writable, else when it becomes writable again (queued
  * bytes back under the low water mark). Reading the body thus overlaps with sending what it yielded, and a slow
  * client stops the body from being read once the high water mark is passed. The response completes when the write
  * of its last content completes; any failed write fails it. A body that yields more or fewer bytes than a known
  * `contentLength` fails the write (the caller closes the connection); the excess is never sent. If the channel
  * closes first, the body is cancelled.
  *
  * The head is written unflushed, so it normally goes out together with the first body buffer. If the body's first
  * `read()` is not already complete when it returns, the head is flushed at once instead, so a slow backend does not
  * hold back the status and headers.
  *
  * Just before the head is written, on the event loop, `prepare` may adjust its headers (the connection-management
  * ones) and decides whether the connection can serve another request afterwards; the write completes with that
  * decision. A failed write fails with [[ResponseWriter.WriteFailed]], which tells whether the head had already been
  * handed to the channel.
  *
  * While response bytes are queued and waiting to be flushed (a write not yet complete, or the channel unwritable),
  * the connection's `write` timer runs. Each time it expires it checks for flush progress since it was armed: more
  * writes completed (a whole message flushed), a different entry at the head of the outbound queue (one message can
  * be several entries, such as a chunk's size line, data and CRLF), or more of the same head entry written (a
  * partial flush of a large buffer). With progress it is re-armed; without, the write fails, the body is cancelled
  * and the connection closed (by [[ConnectionHandler]], which owns every close). Time spent waiting for the body's
  * `read()` with nothing queued is not timed. A write that completes at once never arms the timer.
  *
  * All state is confined to the channel's event loop. [[ConnectionHandler]] must forward
  * `channelWritabilityChanged` to [[ResponseWriter.writabilityChanged]].
  */
private[netty] object ResponseWriter:

  /** Failure of a response write. `committed` is true once the head was handed to the channel: from then on no other
    * response can be sent on the connection.
    */
  final class WriteFailed(val committed: Boolean, cause: Throwable) extends Exception(cause.toString, cause)

  private val Active = AttributeKey.valueOf[Writer]("asyncs3.responseWriter")

  /** Writes `response` to `request`. Completes, once the last byte is flushed, with `prepare`'s keep-alive decision;
    * fails with [[WriteFailed]] if the response, its body or the channel fails.
    */
  def write(
    ctx: ChannelHandlerContext,
    request: HttpRequest,
    response: HttpResponse,
    timers: ConnectionTimers,
    prepare: NettyResponse => Boolean)(using ExecutionContext): Future[Boolean] =
    val bodiless = request.method == "HEAD" || neverHasBody(response.status)
    Try(head(bodiless, response)) match
      case Failure(e) =>
        cancelQuietly(response.body)
        Future.failed(new WriteFailed(false, e))
      case Success(h) =>
        val w = new Writer(ctx, bodiless, h, response, timers, prepare)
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

  /** Statuses whose responses never carry a body (RFC 9110 §6.4.1; 205 by §15.3.6). */
  private def neverHasBody(status: Int): Boolean =
    (status >= 100 && status < 200) || status == 204 || status == 205 || status == 304

  /** Builds the response head, applying the framing rules. Throws on an invalid status or header. */
  private def head(bodiless: Boolean, response: HttpResponse): DefaultHttpResponse =
    val h = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.valueOf(response.status))
    val headers = h.headers()
    response.headers.entries.foreach((n, v) => headers.add(n, v))
    headers.remove(HttpHeaderNames.TRANSFER_ENCODING)
    if !bodiless then
      response.contentLength match
        case Some(n) => headers.set(HttpHeaderNames.CONTENT_LENGTH, n)
        case None =>
          headers.remove(HttpHeaderNames.CONTENT_LENGTH)
          headers.set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED)
    h

  /** A snapshot of how far flushing has got: writes completed so far, the message at the head of the outbound queue
    * (compared by identity), and bytes written of it (grows with each partial flush).
    */
  private final case class FlushState(completed: Long, head: AnyRef | Null, headProgress: Long):

    /** True if anything was flushed since `earlier`. New writes join the tail of the queue, so the head changes only
      * once the old head is written out. Entries queued together are distinct objects, but a pooled buffer, once
      * flushed and released, can come back as a later entry: it can reach the head again only after everything
      * queued behind it has gone too, including the incomplete write that kept the timer armed, so `completed`
      * moved. An empty queue at `earlier` is no progress by itself: whatever is queued now arrived later.
      */
    def progressSince(earlier: FlushState): Boolean =
      completed > earlier.completed ||
        (earlier.head != null && !(head eq earlier.head)) ||
        ((head eq earlier.head) && headProgress > earlier.headProgress)

  private final class Writer(
    ctx: ChannelHandlerContext,
    bodiless: Boolean,
    head: DefaultHttpResponse,
    response: HttpResponse,
    timers: ConnectionTimers,
    prepare: NettyResponse => Boolean)(using ExecutionContext):
    private val promise = Promise[Boolean]()
    private val body = response.body
    private val expected = response.contentLength
    private var sent = 0L
    private var waitingForWritable = false
    private var inFlight = 0 // writes handed to the channel and not yet completed
    private var completedWrites = 0L
    private var done = false
    @volatile private var committed = false // read by abort() off the event loop
    private var keepAlive = false
    private var headUnflushed = true // until the first pull: the head waits to go out with the first body buffer
    private val onClose: ChannelFutureListener = _ => finish(Failure(new StreamAborted("Connection closed")))

    def result: Future[Boolean] = promise.future

    /** Runs on the event loop. */
    def start(): Unit = guarded:
      keepAlive = prepare(head)
      committed = true
      ctx.write(head)
      if bodiless then
        cancelQuietly(body)
        writeThen(LastHttpContent.EMPTY_LAST_CONTENT)(finish(Success(())))
      else
        ctx.channel().attr(Active).set(this)
        ctx.channel().closeFuture().addListener(onClose)
        if !done then pull()

    /** Event loop only. */
    def writabilityChanged(): Unit = guarded:
      if waitingForWritable && !done && ctx.channel().isWritable then
        waitingForWritable = false
        updateWriteTimer()
        pull()

    /** Safe from any thread; used when the event loop can no longer run tasks. */
    def abort(cause: Throwable): Unit =
      cancelQuietly(body)
      promise.tryFailure(new WriteFailed(committed, cause))

    private def pull(): Unit =
      val f =
        try body.read()
        catch case NonFatal(e) => Future.failed(e)
      if headUnflushed then
        headUnflushed = false
        // A body that is not ready yet must not hold back the status and headers.
        if !f.isCompleted then ctx.flush()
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
            case _ => writeThen(LastHttpContent.EMPTY_LAST_CONTENT)(finish(Success(())))
        case Success(Some(buf)) if !buf.hasRemaining => pull()
        case Success(Some(buf)) =>
          sent += buf.remaining()
          expected match
            case Some(n) if sent > n =>
              finish(Failure(new IllegalStateException(s"Response body longer than Content-Length $n")))
            case _ =>
              writeThen(new DefaultHttpContent(Unpooled.wrappedBuffer(buf)))(())
              if done then ()
              else if ctx.channel().isWritable then pull()
              else
                waitingForWritable = true
                updateWriteTimer()

    /** Writes and flushes `msg`, then runs `next` on the event loop once the write succeeds; fails the response if
      * it does not. The write timer is armed only if the write did not complete at once.
      */
    private def writeThen(msg: AnyRef)(next: => Unit): Unit =
      val f = ctx.writeAndFlush(msg)
      if f.isDone then written(f)(next)
      else
        inFlight += 1
        updateWriteTimer()
        f.addListener: (f: ChannelFuture) =>
          inFlight -= 1
          written(f)(next)

    private def written(f: ChannelFuture)(next: => Unit): Unit =
      if done then ()
      else if f.isSuccess then
        completedWrites += 1
        updateWriteTimer()
        guarded(next)
      else if f.isCancelled then finish(Failure(new StreamAborted("Write cancelled")))
      else finish(Failure(f.cause()))

    /** Keeps the write timer running exactly while a write is incomplete or the channel is unwritable. */
    private def updateWriteTimer(): Unit =
      if inFlight > 0 || waitingForWritable then
        if !timers.write.active then
          val armedAt = flushState
          timers.write.start(writeTimerExpired(armedAt))
      else timers.write.cancel()

    private def writeTimerExpired(armedAt: FlushState): Unit =
      if !done then
        val now = flushState
        if now.progressSince(armedAt) then timers.write.start(writeTimerExpired(now))
        else
          // The failed write makes ConnectionHandler close the connection at once.
          System.err.println(s"Response write timed out on connection ${ctx.channel().remoteAddress()}")
          finish(Failure(new StreamAborted("response write timed out")))

    private def flushState: FlushState =
      val b = ctx.channel().unsafe().outboundBuffer()
      if b == null then FlushState(completedWrites, null, 0L)
      else FlushState(completedWrites, b.current(), b.currentProgress())

    /** Runs `f` on the event loop, failing the write if it throws, since Netty would only log the exception. */
    private def guarded(f: => Unit): Unit =
      try f
      catch case NonFatal(e) => finish(Failure(e))

    private def finish(r: Try[Unit]): Unit =
      if !done then
        done = true
        waitingForWritable = false
        timers.write.cancel()
        ctx.channel().closeFuture().removeListener(onClose)
        if ctx.channel().attr(Active).get() eq this then ctx.channel().attr(Active).set(null)
        r match
          case Success(_) => promise.trySuccess(keepAlive)
          case Failure(e) =>
            cancelQuietly(body)
            promise.tryFailure(new WriteFailed(committed, e))
