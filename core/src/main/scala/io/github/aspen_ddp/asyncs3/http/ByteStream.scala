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
  *  - At most one `read()` may be outstanding; a second concurrent call fails with `IllegalStateException`.
  *  - `None` means end of stream, and keeps being returned by subsequent reads.
  *  - The returned buffer belongs to the caller.
  *  - After `cancel()` every read fails with [[StreamAborted]].
  *  - `cancel()` is idempotent.
  */
trait ByteStream:
  def read(): Future[Option[ByteBuffer]]
  def cancel(): Unit

object ByteStream:

  /** A stream that is immediately at its end. */
  val empty: ByteStream = apply()

  /** An in-memory stream yielding each array, in order, as one buffer. */
  def apply(chunks: Array[Byte]*): ByteStream = new InMemory(chunks.iterator.map(ByteBuffer.wrap).toVector)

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
