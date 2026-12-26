package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse, StreamAborted}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{ScheduledThreadPoolExecutor, TimeUnit}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.*

/** When a slow answer is started before it is known ([[KeepAliveResponse]]): `first` after the request, then with a
  * sign of life every `every`. `timer` starts a timer of a delay, without blocking a thread.
  */
final case class KeepAlive(
  first: FiniteDuration = 10.seconds,
  every: FiniteDuration = 10.seconds,
  timer: FiniteDuration => KeepAlive.Timer = KeepAlive.daemonTimer)

object KeepAlive:
  /** A timer running: `done` completes when its delay has passed, unless `cancel`, which may be called at any time and
    * more than once, ended it before.
    */
  final class Timer(val done: Future[Unit], val cancel: () => Unit)

  private lazy val scheduler =
    val s = ScheduledThreadPoolExecutor(1, r =>
      val t = Thread(r, "asyncs3-keep-alive")
      t.setDaemon(true)
      t)
    // A timer cancelled is dropped at once, with all it holds, not when its delay would have passed.
    s.setRemoveOnCancelPolicy(true)
    s

  /** Timers on one daemon thread shared by the process. */
  val daemonTimer: FiniteDuration => Timer = delay =>
    val p = Promise[Unit]()
    val task = scheduler.schedule((() => p.success(())): Runnable, delay.toNanos, TimeUnit.NANOSECONDS)
    Timer(p.future, () => task.cancel(false))

/** An XML answer that may take longer than clients wait for a response, sent as S3 sends a slow copy's. */
object KeepAliveResponse:

  /** `result` itself if it is there within `keepAlive.first`. Otherwise a `200` whose body is the XML declaration, a
    * space every `keepAlive.every` until `result` is there, and then `result`'s document: a failure is by then an
    * `Error` document in a `200`, its status and headers lost. `result` never fails: its caller has rendered every
    * failure. A client that goes away stops the spaces, not whatever `result` waits for.
    */
  def apply(result: Future[HttpResponse], keepAlive: KeepAlive)(using ExecutionContext): Future[HttpResponse] =
    val timer = keepAlive.timer(keepAlive.first)
    val late = timer.done.map: _ =>
      HttpResponse(200, Headers("Content-Type" -> "application/xml"), Body(result, keepAlive), None)
    val answer = Future.firstCompletedOf(Seq(result, late))
    answer.onComplete(_ => timer.cancel())
    answer

  /** The late answer's body. It waits only inside a `read()`, so a client that does not read is sent no spaces. */
  private final class Body(result: Future[HttpResponse], keepAlive: KeepAlive)(using ExecutionContext)
    extends ByteStream:

    // Once for all reads, as `result`'s body can be read only once; and lazily, as a timer that fires after `result` was
    // answered in time makes a late answer too, which nobody reads.
    private lazy val known: Future[Option[Array[Byte]]] =
      result.flatMap(r => ByteStream.readAll(r.body, Int.MaxValue)).map(Some(_))

    private var declared = false
    // The rest of the document, once `result` was there for a read.
    private var document: Option[ByteStream] = None
    private var pending: Option[Promise[Option[ByteBuffer]]] = None
    // The timer of the latest space waited for.
    private var ticking: Option[KeepAlive.Timer] = None
    private var cancelled = false

    def read(): Future[Option[ByteBuffer]] = synchronized:
      if cancelled then
        Future.failed(StreamAborted("Stream cancelled"))
      else if pending.isDefined then
        Future.failed(IllegalStateException("A read was issued before the previous one completed"))
      else if !declared then
        declared = true
        Future.successful(Some(ByteBuffer.wrap(XmlWriter.Declaration.getBytes(UTF_8))))
      else
        val p = Promise[Option[ByteBuffer]]()
        pending = Some(p)
        next().onComplete: outcome =>
          synchronized:
            pending = None
          p.tryComplete(outcome)
        p.future

    /** Called by `read()`, holding the lock. */
    private def next(): Future[Option[ByteBuffer]] = document match
      case Some(rest) => rest.read()
      case None =>
        ticking = Option.when(!known.isCompleted)(keepAlive.timer(keepAlive.every))
        val timer = ticking
        val tick = timer.fold(Future.never)(_.done.map(_ => None))
        val first = Future.firstCompletedOf(Seq(known, tick))
        first.onComplete(_ => timer.foreach(_.cancel()))
        first.flatMap:
          case None => Future.successful(Some(ByteBuffer.wrap(Array[Byte](' '))))
          case Some(bytes) =>
            val declaration = XmlWriter.Declaration.getBytes(UTF_8)
            val rest = ByteStream(if bytes.startsWith(declaration) then bytes.drop(declaration.length) else bytes)
            synchronized:
              document = Some(rest)
            rest.read()

    def cancel(): Unit =
      val (waiting, timer) = synchronized:
        cancelled = true
        (pending, ticking)
      timer.foreach(_.cancel())
      waiting.foreach(_.tryFailure(StreamAborted("Stream cancelled")))
