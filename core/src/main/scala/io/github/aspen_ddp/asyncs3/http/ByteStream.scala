package io.github.aspen_ddp.asyncs3.http

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Failure of a stream that was cancelled or broken. */
final class StreamAborted(msg: String, cause: Throwable = null) extends Exception(msg, cause)

/** Failure of [[ByteStream.readAll]] when the body exceeds the allowed size. */
final class BodyTooLarge(limit: Long) extends Exception(s"Body exceeds limit of $limit bytes")

/** An asynchronous, pull-based stream of byte buffers (a request or response body).
  *
  * Contract:
  *  - A new `read()` may be issued only after the future from the previous one has completed; otherwise it fails
  *    with `IllegalStateException`.
  *  - A successful read yields `Some(buffer)`, positioned at its content with `remaining() > 0` (never empty), and
  *    the buffer belongs to the caller.
  *  - `None` means end of stream, and is returned again by every later read (unless the stream was cancelled).
  *  - Once a read fails, the stream is unusable and every later read fails too.
  *  - `cancel()` may be called at any time, from any thread, including after end of stream. A read pending at that
  *    moment, and every later read, fails with [[StreamAborted]]. `cancel()` is idempotent.
  *  - `read()` and `cancel()` must not block: server adapters call them on network event-loop threads. A stream
  *    that has to wait for data returns a `Future` that completes later instead.
  */
trait ByteStream:
  def read(): Future[Option[ByteBuffer]]
  def cancel(): Unit

object ByteStream:

  /** A stream that is immediately at its end. It is stateless and safe to share: `cancel()` is a no-op. */
  val empty: ByteStream = new ByteStream:
    def read(): Future[Option[ByteBuffer]] = Future.successful(None)
    def cancel(): Unit = ()

  /** An in-memory stream yielding each non-empty array, in order, as one buffer. */
  def apply(chunks: Array[Byte]*): ByteStream =
    new InMemory(chunks.iterator.filter(_.length > 0).map(ByteBuffer.wrap).toVector)

  /** Reads the stream to its end. Fails with [[BodyTooLarge]], cancelling the stream, once more than `limit`
    * bytes have arrived.
    */
  def readAll(s: ByteStream, limit: Long)(using ExecutionContext): Future[Array[Byte]] =
    val out = new ByteArrayOutputStream()
    def loop(total: Long): Future[Array[Byte]] =
      s.read().flatMap:
        case None => Future.successful(out.toByteArray)
        case Some(buf) =>
          val n = total + buf.remaining()
          if n > limit then
            s.cancel()
            Future.failed(new BodyTooLarge(limit))
          else
            val bytes = new Array[Byte](buf.remaining())
            buf.get(bytes)
            out.write(bytes)
            loop(n)
    loop(0L)

  private class InMemory(chunks: Vector[ByteBuffer]) extends ByteStream:
    private var next = 0
    private var cancelled = false

    def read(): Future[Option[ByteBuffer]] = synchronized:
      if cancelled then
        Future.failed(new StreamAborted("Stream cancelled"))
      else if next >= chunks.length then
        Future.successful(None)
      else
        val c = chunks(next)
        next += 1
        Future.successful(Some(c))

    def cancel(): Unit = synchronized:
      cancelled = true
