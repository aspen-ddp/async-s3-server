package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream}
import scala.concurrent.{ExecutionContext, Future}

/** Reads the small documents that requests carry. */
private[s3] object SmallBody:

  /** The whole body of `request`, its digests verified; `tooLarge` if it is over `max` bytes. */
  def read(request: S3Request, context: RequestContext, max: Long, tooLarge: => S3Error)(
    using ExecutionContext): Future[Array[Byte]] =
    // A body declared too long is refused before any of it is read.
    if context.contentLength.exists(_ > max) then Future.failed(tooLarge)
    else
      ByteStream.readAll(request.http.body, max)
        .recoverWith { case _: BodyTooLarge => Future.failed(tooLarge) }
        .flatMap(body => context.digests.map(_ => body))
