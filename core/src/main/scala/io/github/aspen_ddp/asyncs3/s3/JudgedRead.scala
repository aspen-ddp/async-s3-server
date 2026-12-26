package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Requester
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** One request's read of the object `key` of a bucket, which `check` must allow. It keeps from a requester who may read
  * but not list that the key is missing, as S3 does: they get `AccessDenied`. That is judged on the access the read
  * itself was, so the backend is given `authorize` in place of `check`.
  */
private[s3] final class JudgedRead(requester: Requester, key: String, check: Authorize):
  /** The access `check` last passed. The backend may call from any thread. */
  @volatile private var passed: Option[BucketAccess] = None
  @volatile private var exists = false

  /** `check`, remembering the access it last passed. */
  val authorize: Authorize = access =>
    val result = check(access)
    if result.isRight then passed = Some(access)
    result

  /** The object was there: a `NoSuchKey` after this is not of `key`, but of what a copy was to replace. */
  def found(): Unit = exists = true

  /** `read`, whose `NoSuchKey`, thrown or not, becomes `AccessDenied` for a requester who may not list `key`. */
  def hiding[T](read: => Future[T])(using ExecutionContext): Future[T] =
    val started =
      try read
      catch case NonFatal(e) => Future.failed(e)
    started.recoverWith:
      case _: S3Error.NoSuchKey if !exists && passed.exists(!mayList(_)) => Future.failed(S3Error.AccessDenied())

  private def mayList(access: BucketAccess): Boolean =
    Authorization.allows(requester, S3Action.ListBucket, access, prefix = Some(key))
