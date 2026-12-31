package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Requester
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess, ObjectInfo, ObjectLock, ObjectTags}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** One request's read of the object `key` of a bucket, whose owner must be each of `expectedOwners`. `reads` is all
  * that the requester must be allowed, each given as of the current object: of the version `versionId` names, if any,
  * its counterpart is what counts (`Authorization.ofVersion`). `GetObject` may be left to the object's ACL, the others
  * never. Where only the ACL can allow the read, the backend is let pass (`authorize`), and the object's info is judged
  * as soon as it is known (`found`): whoever reads through this must do so before anything else is done with the info,
  * and must not answer unless `isJudged`.
  *
  * It keeps from a requester who may read but not list that the key is missing, as S3 does: they get `AccessDenied`,
  * as for an object they may not read. So too with a version that is missing or is a delete marker, of which only who
  * may list the bucket's versions is told: nor is anyone else told of the marker behind a missing key. That is judged
  * on the access the read itself was.
  */
final class JudgedRead(requester: Requester, key: String, expectedOwners: Seq[String],
  reads: Set[S3Action] = Set(S3Action.GetObject), versionId: Option[String] = None):
  // All volatile, as the backend may call from any thread.
  /** The access `authorize` last passed, `None` once it has refused one since. */
  @volatile private var passed: Option[BucketAccess] = None
  @volatile private var judged = false
  @volatile private var exists = false

  /** Passes an access that allows the read, and one that leaves it to the object's ACL. */
  val authorize: Authorize = access =>
    val reading = Authorization.ownedBy(expectedOwners)(access)
      .map(_ => rights(access))
      .getOrElse(ReadAccess.Refused)
    judged = reading == ReadAccess.Allowed
    // What was found under an earlier pass says nothing of this one: a source's bucket may have been recreated
    exists = false
    passed = Option.when(reading != ReadAccess.Refused)(access)
    Either.cond(passed.isDefined, (), S3Error.AccessDenied())

  /** The object was there, with `info`: `AccessDenied` unless the access last passed allows reading it. A `NoSuchKey`
    * after this is not of `key`, but of what a copy was to replace.
    */
  def found(info: ObjectInfo): Either[S3Error, Unit] =
    judged = passed.exists: access =>
      rights(access) match
        case ReadAccess.Allowed => true
        case ReadAccess.ByObjectAcl => Authorization.objectAclAllows(requester, access, info.acl)
        case ReadAccess.Refused => false
    if judged then exists = true
    Either.cond(judged, (), S3Error.AccessDenied())

  /** Whether the read is allowed. It is not while it is the object's ACL that decides, and the info has not been
    * `found` since the access was passed.
    */
  def isJudged: Boolean = judged

  /** Whether the access last passed lets the requester read the object's tags. False while the read is not judged. */
  def maySeeTags: Boolean = maySee(S3Action.GetObjectTagging)

  /** What the access last passed lets the requester see of `lock`, the object's: its retention and its legal hold are a
    * right each. Nothing while the read is not judged.
    */
  def visible(lock: ObjectLock): ObjectLock =
    ObjectLock(lock.retention.filter(_ => maySee(S3Action.GetObjectRetention)),
      lock.hold.filter(_ => maySee(S3Action.GetObjectLegalHold)))

  /** `info`, found under the access last passed, for a caller that is not HTTP: what the requester may see of it, the
    * owner shown, and no ACL. Throws `AccessDenied` while the read is not judged.
    */
  def shown(info: ObjectInfo): ObjectInfo =
    val access = passed.filter(_ => judged).getOrElse(throw S3Error.AccessDenied())
    Authorization.shownListed(access, info).copy(
      tags = if maySeeTags then info.tags else ObjectTags.Empty, lock = visible(info.lock))

  private def maySee(action: S3Action): Boolean = judged && passed.exists(allows(action, _))

  /** `read`, whose `NoSuchKey`, `NoSuchVersion` or `DeleteMarkerRead`, thrown or not, becomes `AccessDenied`, without
    * its headers, unless the object was found, or the access held lets the requester list `key`: its versions, if the
    * read names one. A `NoSuchKey` of a requester who may list but not list versions loses its `marker`.
    */
  def hiding[T](read: => Future[T])(using ExecutionContext): Future[T] =
    val started =
      try read
      catch case NonFatal(e) => Future.failed(e)
    started.recoverWith:
      case _: (S3Error.NoSuchKey | S3Error.NoSuchVersion | S3Error.DeleteMarkerRead)
          if !exists && !passed.exists(mayList) =>
        Future.failed(S3Error.AccessDenied())
      case missing @ S3Error.NoSuchKey(_, _, Some(_)) if !exists && !passed.exists(mayListVersions) =>
        Future.failed(missing.copy(marker = None))

  /** What `access` says of all of `reads`, before anything of the object is known. */
  private def rights(access: BucketAccess): ReadAccess =
    if reads.isEmpty || !(reads - S3Action.GetObject).forall(allows(_, access)) then
      ReadAccess.Refused
    else if reads(S3Action.GetObject) then
      Authorization.reading(requester, access, key, versionId.isDefined)
    else
      ReadAccess.Allowed

  private def allows(action: S3Action, access: BucketAccess): Boolean =
    Authorization.allows(requester, Authorization.ofVersion(action, versionId), access, Some(key))

  /** Whether `access` lets the requester list what was read: `key`, or its versions if the read names one. */
  private def mayList(access: BucketAccess): Boolean =
    if versionId.isDefined then mayListVersions(access) else mayListAs(S3Action.ListBucket, access)

  private def mayListVersions(access: BucketAccess): Boolean = mayListAs(S3Action.ListBucketVersions, access)

  private def mayListAs(listing: S3Action, access: BucketAccess): Boolean =
    Authorization.allows(requester, listing, access, prefix = Some(key))
