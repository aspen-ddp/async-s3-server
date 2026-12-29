package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Requester
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess}
import scala.concurrent.{ExecutionContext, Future}

/** `check`, remembering the access it was last asked about: what an operation that answers from a bucket's access
  * sends with a call such as `headBucket`.
  */
private[s3] final class SeenAccess(check: Authorize):
  // The backend may call from any thread, and more than once: the last call counts.
  @volatile private var seen = Option.empty[BucketAccess]

  val authorize: Authorize = access =>
    seen = Some(access)
    check(access)

  /** `call`, one that names a version of `key`: who may not list the versions of `key`, by the access last asked about,
    * is not told that it is missing or is a delete marker. For a request that reads nothing of the object to its
    * requester; a read goes through [[JudgedRead]].
    */
  def hidingVersion[T](requester: Requester, key: String)(call: => Future[T])(using ExecutionContext): Future[T] =
    def mayList = seen.exists(Authorization.allows(requester, S3Action.ListBucketVersions, _, prefix = Some(key)))
    Future.delegate(call).recoverWith:
      case _: (S3Error.NoSuchVersion | S3Error.DeleteMarkerRead) if !mayList => Future.failed(S3Error.AccessDenied())

  /** To be asked once the backend's call has succeeded, so that `authorize` has been called. */
  def last: BucketAccess =
    seen.getOrElse(throw IllegalStateException("The backend did not check the request on the bucket's access"))
