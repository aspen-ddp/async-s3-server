package io.github.aspen_ddp.asyncs3.netty

import io.netty.channel.ChannelHandlerContext
import java.util.concurrent.{RejectedExecutionException, TimeUnit}
import scala.concurrent.duration.FiniteDuration

/** The timers of one connection, owned by [[ConnectionHandler]] and lent to the [[RequestBody]] and response writer
  * of each request. Timers run on the channel's event loop, and all methods must be called there.
  *
  * Each [[ConnectionTimers.Timer]] guards one phase: `start` (re)arms it for that phase, `cancel` ends the phase.
  * A timer that fires after its phase ended (a task cancelled too late to stop it from running, or a phase restarted
  * in between) is ignored: each arming has its own generation, and only the latest one's expiry runs. Once
  * [[stopAll]] is called, as the connection starts closing, every timer but `linger` is cancelled and none can be
  * armed again. `linger` bounds the close itself, so it is armed only once closing has begun and `stopAll` spares it.
  */
private[netty] final class ConnectionTimers(ctx: ChannelHandlerContext, config: NettyServerConfig):
  private var stopped = false

  /** No request in progress and no bytes of a new one received. */
  val idle: Timer = new Timer(config.idleTimeout)

  /** From the first byte of a request until its head is decoded. */
  val header: Timer = new Timer(config.headerTimeout)

  /** A request-body `read()` is pending and waits for bytes. */
  val bodyRead: Timer = new Timer(config.bodyReadTimeout)

  /** Response bytes are queued and waiting to be flushed. */
  val write: Timer = new Timer(config.writeTimeout)

  /** From a closing response's write until the connection closes: caps lingering for unread request bytes. */
  val linger: Timer = new Timer(config.lingerTimeout, stoppable = false)

  private val all = Seq(idle, header, bodyRead, write)

  /** Cancels every timer but `linger` for good: the connection is closing. */
  def stopAll(): Unit =
    stopped = true
    all.foreach(_.cancel())

  final class Timer(timeout: FiniteDuration, stoppable: Boolean = true):
    private var task: java.util.concurrent.Future[?] | Null = null
    private var generation = 0L

    /** True while armed and not yet expired. */
    def active: Boolean = task != null

    /** Arms the timer for `timeout` from now, replacing any earlier arming; `onExpiry` runs on the event loop if it
      * is neither cancelled nor re-armed before then. Does nothing once the timers are stopped, unless the timer is
      * not `stoppable`.
      */
    def start(onExpiry: => Unit): Unit =
      cancel()
      if !halted then
        val armed = generation
        try
          task = ctx.executor().schedule(
            (() =>
              if armed == generation && !halted then
                task = null
                generation += 1
                onExpiry
            ): Runnable,
            timeout.toNanos,
            TimeUnit.NANOSECONDS)
        catch case _: RejectedExecutionException => () // the event loop has shut down, taking the channel with it

    private def halted: Boolean = stopped && stoppable

    /** Disarms the timer; an expiry already on its way is ignored. */
    def cancel(): Unit =
      generation += 1
      val t = task
      task = null
      if t != null then t.cancel(false)
