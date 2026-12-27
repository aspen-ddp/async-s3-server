package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess}

/** `check`, remembering the access it was last asked about: what an operation that answers from a bucket's access
  * sends with a call such as `headBucket`.
  */
private[s3] final class SeenAccess(check: Authorize):
  // The backend may call from any thread, and more than once: the last call counts.
  @volatile private var seen = Option.empty[BucketAccess]

  val authorize: Authorize = access =>
    seen = Some(access)
    check(access)

  /** To be asked once the backend's call has succeeded, so that `authorize` has been called. */
  def last: BucketAccess =
    seen.getOrElse(throw IllegalStateException("The backend did not check the request on the bucket's access"))
