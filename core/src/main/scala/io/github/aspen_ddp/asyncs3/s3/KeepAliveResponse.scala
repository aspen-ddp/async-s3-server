package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse, StreamAborted}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{Executors, TimeUnit}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.*

/** When a slow answer is started before it is known ([[KeepAliveResponse]]): `first` after the request, then with a
  * sign of life every `every`. `timer` completes a delay after it is called, without blocking a thread.
  */
final case class KeepAlive(
  first: FiniteDuration = 10.seconds,
  every: FiniteDuration = 10.seconds,
  timer: FiniteDuration => Future[Unit] = KeepAlive.daemonTimer)

object KeepAlive:
  private lazy val scheduler = Executors.newSingleThreadScheduledExecutor: r =>
    val t = Thread(r, "asyncs3-keep-alive")
    t.setDaemon(true)
    t

  /** Timers on one daemon thread shared by the process. */
  val daemonTimer: FiniteDuration => Future[Unit] = delay =>
    val p = Promise[Unit]()
    scheduler.schedule((() => p.success(())): Runnable, delay.toNanos, TimeUnit.NANOSECONDS)
    p.future

/** An XML answer that may take longer than clients wait for a response, sent as S3 sends a slow copy's. */
object KeepAliveResponse:

  /** `result` itself if it is there within `keepAlive.first`. Otherwise a `200` whose body is the XML declaration, a
    * space every `keepAlive.every` until `result` is there, and then `result`'s document: a failure is by then an
    * `Error` document in a `200`, its status and headers lost. `result` never fails: its caller has rendered every
    * failure. A client that goes away stops the spaces, not whatever `result` waits for.
    */
  def apply(result: Future[HttpResponse], keepAlive: KeepAlive)(using ExecutionContext): Future[HttpResponse] =
    val late = keepAlive.timer(keepAlive.first).map: _ =>
      HttpResponse(200, Headers("Content-Type" -> "application/xml"), Body(result, keepAlive), None)
    Future.firstCompletedOf(Seq(result, late))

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

    private def next(): Future[Option[ByteBuffer]] = document match
      case Some(rest) => rest.read()
      case None =>
        val tick =
          if known.isCompleted then Future.never
          else keepAlive.timer(keepAlive.every).map(_ => None)
        Future.firstCompletedOf(Seq(known, tick)).flatMap:
          case None => Future.successful(Some(ByteBuffer.wrap(Array[Byte](' '))))
          case Some(bytes) =>
            val rest = ByteStream(bytes.drop(XmlWriter.Declaration.length))
            synchronized:
              document = Some(rest)
            rest.read()

    def cancel(): Unit =
      val waiting = synchronized:
        cancelled = true
        pending
      waiting.foreach(_.tryFailure(StreamAborted("Stream cancelled")))
