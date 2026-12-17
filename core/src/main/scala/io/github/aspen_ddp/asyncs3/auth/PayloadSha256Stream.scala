package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.Locale
import scala.concurrent.{ExecutionContext, Future}

/** Passes `inner` through unchanged while hashing it. At end of stream, a SHA-256 other than `expectedHex` (the
  * signed `x-amz-content-sha256`) fails that read and every later one with `XAmzContentSHA256Mismatch`.
  */
final class PayloadSha256Stream(inner: ByteStream, expectedHex: String)(using ExecutionContext) extends ByteStream:
  private val digest = MessageDigest.getInstance("SHA-256")
  // Reads are sequential (ByteStream contract); @volatile because each may complete on a different thread.
  @volatile private var finished = false
  @volatile private var failure: Option[S3Error] = None

  def read(): Future[Option[ByteBuffer]] =
    failure match
      case Some(e) => Future.failed(e)
      case None =>
        inner.read().map:
          case Some(buf) =>
            digest.update(buf.duplicate())
            Some(buf)
          case None =>
            if !finished then
              finished = true
              val computed = SigV4.hex(digest.digest())
              if computed != expectedHex.toLowerCase(Locale.ROOT) then
                val e = S3Error.XAmzContentSHA256Mismatch(expectedHex, computed)
                failure = Some(e)
                throw e
            None

  def cancel(): Unit = inner.cancel()
