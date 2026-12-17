package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.netty.channel.{ChannelFuture, ChannelHandlerContext}
import io.netty.handler.codec.http.{
  DefaultFullHttpResponse, HttpContent, HttpResponseStatus, HttpVersion, LastHttpContent
}
import java.nio.ByteBuffer
import java.util.ArrayDeque
import java.util.concurrent.RejectedExecutionException
import scala.concurrent.{Future, Promise}

/** A request body pulled from the channel, which runs with auto-read off.
  *
  * Each `HttpContent` is copied into a heap buffer and released at once. Content that arrives before anyone reads
  * is queued (one `ctx.read()` can decode several pieces); `ctx.read()` is called only while a `read()` is pending
  * and the queue is empty, so an unread body stops the socket from being read. All state is confined to the
  * channel's event loop: `read()` and `cancel()` hop onto it, and the `offer`/`fail`/`readComplete` methods are
  * called by [[ConnectionHandler]] on it.
  *
  * With `expectContinue` set (an HTTP/1.1 request with `Expect: 100-continue`), the first `read()` writes
  * `100 Continue` ahead of the `ctx.read()` that asks for the body, unless the response head was already written
  * ([[responseStarted]]) or the client has already started sending the body (RFC 9110 §10.1.1 lets the server omit
  * it then). A handler that answers without reading never invites the upload.
  *
  * While a `read()` is pending on the socket, the `bodyRead` timer runs, restarted by every channel read that does
  * not satisfy it. A `read()` made during a channel read (`inChannelRead`, as with a same-thread `ExecutionContext`)
  * may still be satisfied by the rest of that read's content, so it is not pending on the socket yet: `readComplete`
  * arms the timer and asks for more if it is still waiting then. When the timer expires the read, and every later
  * one, fails with `StreamAborted("body read timed out")`; the connection is then closed once the response is done
  * (the body was not fully received, so the response says `Connection: close`). A response already under way is not
  * cut short; `writeTimeout` bounds it if it stalls. A handler that is slow to call `read()` is not timed.
  */
private[netty] final class RequestBody(
  ctx: ChannelHandlerContext,
  expectContinue: Boolean,
  timers: ConnectionTimers,
  inChannelRead: () => Boolean) extends ByteStream:

  private val queue = new ArrayDeque[ByteBuffer]
  private var lastReceived = false
  private var failure: Throwable | Null = null
  private var pending: Promise[Option[ByteBuffer]] | Null = null
  private var continuePending = expectContinue

  def read(): Future[Option[ByteBuffer]] =
    val p = Promise[Option[ByteBuffer]]()
    onLoop(p.tryFailure(new StreamAborted("Connection closed")))(doRead(p))
    p.future

  def cancel(): Unit = onLoop(())(fail(new StreamAborted("Stream cancelled")))

  /** True once the request's `LastHttpContent` has arrived, whether or not it has been read. Event loop only. */
  def fullyReceived: Boolean = lastReceived

  /** Called just before the response head is written: from then on no `100 Continue` may be sent. Event loop only. */
  def responseStarted(): Unit = continuePending = false

  /** Accepts a decoded piece of this request's body and releases it. Event loop only. */
  def offer(content: HttpContent): Unit =
    try
      if failure == null then
        val data = content.content()
        if data.isReadable then
          val buf = ByteBuffer.allocate(data.readableBytes())
          data.readBytes(buf)
          buf.flip()
          takePending() match
            case null => queue.add(buf)
            case p => p.success(Some(buf))
      content match
        case _: LastHttpContent =>
          lastReceived = true
          if failure == null then
            takePending() match
              case null => ()
              case p => p.success(None)
        case _ => ()
    finally content.release()

  /** Fails the pending read and every later one with `cause`, unless the stream already failed. Event loop only. */
  def fail(cause: Throwable): Unit =
    if failure == null then
      failure = cause
      queue.clear()
      takePending() match
        case null => ()
        case p => p.failure(cause)

  /** Called at the end of each channel read: asks for more if a read is still waiting. Event loop only. */
  def readComplete(): Unit =
    if pending != null then
      timers.bodyRead.start(timedOut())
      ctx.read()

  private def doRead(p: Promise[Option[ByteBuffer]]): Unit =
    val firstRead = continuePending
    continuePending = false
    if pending != null then
      val e = new IllegalStateException("A read() is already outstanding on this stream")
      fail(e)
      p.failure(e)
    else if failure != null then
      p.failure(failure.nn)
    else if !queue.isEmpty then
      p.success(Some(queue.poll()))
    else if lastReceived then
      p.success(None)
    else
      pending = p
      if firstRead then sendContinue()
      if !inChannelRead() then
        timers.bodyRead.start(timedOut())
        ctx.read()

  /** Writes `100 Continue`; a failed write closes the connection, which fails the pending read. */
  private def sendContinue(): Unit =
    ctx
      .writeAndFlush(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.CONTINUE))
      .addListener((f: ChannelFuture) => if !f.isSuccess then ctx.close())

  private def takePending(): Promise[Option[ByteBuffer]] | Null =
    val p = pending
    if p != null then timers.bodyRead.cancel()
    pending = null
    p

  private def timedOut(): Unit =
    System.err.println(s"Request body read timed out on connection ${ctx.channel().remoteAddress()}")
    fail(new StreamAborted("body read timed out"))

  private def onLoop(rejected: => Unit)(f: => Unit): Unit =
    val loop = ctx.executor()
    if loop.inEventLoop then
      f
    else
      try loop.execute(() => f)
      catch case _: RejectedExecutionException => rejected
