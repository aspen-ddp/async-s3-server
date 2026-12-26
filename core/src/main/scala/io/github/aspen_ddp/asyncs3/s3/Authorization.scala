package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess, DeleteCondition, Permission, WritePrecondition}

/** What a request is checked for, by the name S3's policies use. Several operations may share one. */
enum S3Action(val name: String):
  case GetObject extends S3Action("s3:GetObject")
  case GetObjectTagging extends S3Action("s3:GetObjectTagging")
  case ListBucket extends S3Action("s3:ListBucket")
  case ListBucketMultipartUploads extends S3Action("s3:ListBucketMultipartUploads")
  case ListMultipartUploadParts extends S3Action("s3:ListMultipartUploadParts")
  case PutObject extends S3Action("s3:PutObject")
  case AbortMultipartUpload extends S3Action("s3:AbortMultipartUpload")
  case DeleteObject extends S3Action("s3:DeleteObject")
  case GetBucketLocation extends S3Action("s3:GetBucketLocation")
  case GetBucketVersioning extends S3Action("s3:GetBucketVersioning")
  case DeleteBucket extends S3Action("s3:DeleteBucket")
  case GetBucketAcl extends S3Action("s3:GetBucketAcl")
  case PutBucketAcl extends S3Action("s3:PutBucketAcl")
  case GetObjectAcl extends S3Action("s3:GetObjectAcl")
  case PutObjectAcl extends S3Action("s3:PutObjectAcl")
  case GetBucketCORS extends S3Action("s3:GetBucketCORS")
  // Deleting the rules asks for this too, as on AWS
  case PutBucketCORS extends S3Action("s3:PutBucketCORS")
  // Nothing asks for these two yet: both are every account's, and neither has a bucket whose access could decide. Once
  // policies can refuse them, CreateBucket and ListBuckets must ask
  case CreateBucket extends S3Action("s3:CreateBucket")
  case ListAllMyBuckets extends S3Action("s3:ListAllMyBuckets")

/** Decides who may do what: a bucket's owner everything, another account what its grant on the bucket allows. */
object Authorization:
  import Permission.{Read, Write}

  private val ExpectedOwnerHeader = "x-amz-expected-bucket-owner"

  /** Who may perform an action, besides the bucket's owner. */
  private enum Allowed:
    case Everyone
    /** Accounts granted at least one of `permissions`. */
    case Granted(permissions: Permission*)
    case OwnerOnly

  private def allowed(action: S3Action): Allowed =
    import Allowed.*
    action match
      case S3Action.GetObject | S3Action.GetObjectTagging | S3Action.ListBucket => Granted(Read)
      case S3Action.PutObject | S3Action.DeleteObject | S3Action.AbortMultipartUpload |
          S3Action.ListMultipartUploadParts => Granted(Write)
      case S3Action.ListBucketMultipartUploads | S3Action.GetBucketLocation | S3Action.GetBucketVersioning =>
        Granted(Read, Write)
      case S3Action.DeleteBucket | S3Action.GetBucketAcl | S3Action.PutBucketAcl | S3Action.GetObjectAcl |
          S3Action.PutObjectAcl | S3Action.GetBucketCORS | S3Action.PutBucketCORS => OwnerOnly
      case S3Action.CreateBucket | S3Action.ListAllMyBuckets => Everyone

  /** Whether `account` may perform `action` on the bucket whose access is `access`, or on an object of it. */
  def allows(account: AccountId, action: S3Action, access: BucketAccess): Boolean =
    account == access.owner || (allowed(action) match
      case Allowed.Everyone => true
      case Allowed.Granted(permissions*) =>
        val granted = access.grants.getOrElse(account, Set.empty)
        permissions.exists(granted)
      case Allowed.OwnerOnly => false)

  /** The check that `account` may perform `action` on `bucket`, or on `key` of it, else `AccessDenied`. One of
    * `expectedOwners` that is not the id of the bucket's owner is `AccessDenied` for everyone. No rule depends on
    * `bucket` or `key` yet: grants hold for whole buckets.
    */
  def authorize(account: AccountId, action: S3Action, bucket: String, key: Option[String],
    expectedOwners: Seq[String] = Nil): Authorize =
    authorizeAll(account, Seq(action), bucket, key, expectedOwners)

  /** `authorize` for a request that needs every one of `actions`. */
  def authorizeAll(account: AccountId, actions: Seq[S3Action], bucket: String, key: Option[String],
    expectedOwners: Seq[String] = Nil): Authorize =
    access =>
      ownedBy(expectedOwners)(access).flatMap: _ =>
        Either.cond(actions.forall(allows(account, _, access)), (), S3Error.AccessDenied())

  /** What a write with `precondition` is checked for. As on AWS, `If-Match` needs `s3:GetObject` too, since its outcome
    * tells of the object there; `If-None-Match` does not.
    */
  def writing(precondition: Option[WritePrecondition]): Seq[S3Action] = precondition match
    case Some(WritePrecondition.IfMatch(_)) => Seq(S3Action.PutObject, S3Action.GetObject)
    case Some(WritePrecondition.IfNoneMatch) | None => Seq(S3Action.PutObject)

  /** What a delete with `condition` is checked for. As on AWS, an ETag to match needs `s3:GetObject` too, and `*` does
    * not. AWS does not say what a size or a date needs; they tell as much as an ETag, so they need the same.
    */
  def deleting(condition: Option[DeleteCondition]): Seq[S3Action] =
    if condition.exists(c => c.etag.exists(_ != "*") || c.lastModified.isDefined || c.size.isDefined) then
      Seq(S3Action.DeleteObject, S3Action.GetObject)
    else
      Seq(S3Action.DeleteObject)

  /** The check of the bucket's owner alone: that each of `expectedOwners` is its id. */
  private def ownedBy(expectedOwners: Seq[String]): Authorize =
    access => Either.cond(expectedOwners.forall(_ == access.owner.toString), (), S3Error.AccessDenied())

  /** The check that the requester may perform every one of `actions` on the request's bucket or object, whose owner
    * must be the one `x-amz-expected-bucket-owner` names, if sent.
    */
  private[s3] def ofRequest(request: S3Request, context: RequestContext, actions: S3Action*): Authorize =
    val (bucket, key) = request.resource match
      case Resource.Bucket(name) => (name, None)
      case Resource.Object(name, key) => (name, Some(key))
      case Resource.Service => throw IllegalArgumentException("not a bucket or an object")
    authorizeAll(context.account, actions, bucket, key, expectedOwners(request))

  /** `x-amz-expected-bucket-owner`'s check alone, where the requester's rights are checked later. */
  private[s3] def ofExpectedOwner(request: S3Request): Authorize = ownedBy(expectedOwners(request))

  /** `x-amz-expected-bucket-owner`, as sent: every value of it. */
  private[s3] def expectedOwners(request: S3Request): Seq[String] =
    request.http.headers.getAll(ExpectedOwnerHeader).map(_.trim)
