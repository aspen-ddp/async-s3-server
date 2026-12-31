package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Anonymous, Requester}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess, CannedAcl, DeleteCondition, KeyPattern,
  LegalHold, ObjectAcl, ObjectInfo, ObjectLock, ObjectOwnership, ObjectTags, Permission, WritePrecondition}

/** What a request is checked for, by the name S3's policies use. Several operations may share one. */
enum S3Action(val name: String):
  case GetObject extends S3Action("s3:GetObject")
  case GetObjectTagging extends S3Action("s3:GetObjectTagging")
  case PutObjectTagging extends S3Action("s3:PutObjectTagging")
  case DeleteObjectTagging extends S3Action("s3:DeleteObjectTagging")
  case GetObjectAttributes extends S3Action("s3:GetObjectAttributes")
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
  case GetLifecycleConfiguration extends S3Action("s3:GetLifecycleConfiguration")
  // Deleting the rules asks for this too, as on AWS
  case PutLifecycleConfiguration extends S3Action("s3:PutLifecycleConfiguration")
  case GetBucketPolicy extends S3Action("s3:GetBucketPolicy")
  case PutBucketPolicy extends S3Action("s3:PutBucketPolicy")
  case DeleteBucketPolicy extends S3Action("s3:DeleteBucketPolicy")
  case GetBucketPolicyStatus extends S3Action("s3:GetBucketPolicyStatus")
  case GetBucketPublicAccessBlock extends S3Action("s3:GetBucketPublicAccessBlock")
  // Removing the block asks for this too, as on AWS
  case PutBucketPublicAccessBlock extends S3Action("s3:PutBucketPublicAccessBlock")
  case GetBucketOwnershipControls extends S3Action("s3:GetBucketOwnershipControls")
  // Deleting the setting asks for this too, as on AWS
  case PutBucketOwnershipControls extends S3Action("s3:PutBucketOwnershipControls")
  case PutBucketVersioning extends S3Action("s3:PutBucketVersioning")
  case ListBucketVersions extends S3Action("s3:ListBucketVersions")
  // Of a request that names a version (`Authorization.ofVersion`), as are the four below it
  case GetObjectVersion extends S3Action("s3:GetObjectVersion")
  case GetObjectVersionTagging extends S3Action("s3:GetObjectVersionTagging")
  case GetObjectVersionAttributes extends S3Action("s3:GetObjectVersionAttributes")
  case PutObjectVersionTagging extends S3Action("s3:PutObjectVersionTagging")
  case DeleteObjectVersionTagging extends S3Action("s3:DeleteObjectVersionTagging")
  // A DeleteObject, or a key of DeleteObjects, that names a version
  case DeleteObjectVersion extends S3Action("s3:DeleteObjectVersion")
  case GetObjectVersionAcl extends S3Action("s3:GetObjectVersionAcl")
  case PutObjectVersionAcl extends S3Action("s3:PutObjectVersionAcl")
  // The actions on a version's retention and hold have no variant for a request that names a version, unlike those
  // above: the same right is asked for either way
  case PutObjectRetention extends S3Action("s3:PutObjectRetention")
  case PutObjectLegalHold extends S3Action("s3:PutObjectLegalHold")
  // Lifting a hold, which S3's policies do not name apart from setting one
  case LiftObjectLegalHold extends S3Action("s3:PutObjectLegalHold")
  case BypassGovernanceRetention extends S3Action("s3:BypassGovernanceRetention")
  case GetObjectRetention extends S3Action("s3:GetObjectRetention")
  case GetObjectLegalHold extends S3Action("s3:GetObjectLegalHold")
  case GetBucketObjectLockConfiguration extends S3Action("s3:GetBucketObjectLockConfiguration")
  case PutBucketObjectLockConfiguration extends S3Action("s3:PutBucketObjectLockConfiguration")
  // Nothing asks for these two yet: both are every account's, and neither has a bucket whose access could decide. Once
  // policies can refuse them, CreateBucket and ListBuckets must ask
  case CreateBucket extends S3Action("s3:CreateBucket")
  case ListAllMyBuckets extends S3Action("s3:ListAllMyBuckets")

/** Whether an object may be read: `ByObjectAcl`, only if the object's own ACL allows it. */
enum ReadAccess:
  case Allowed, Refused, ByObjectAcl

/** Decides who may do what: a bucket's owner everything, another account what its grant on the bucket allows, and
  * everyone, account or not, what the bucket's policy and ACL give. An object's ACL gives reading it, which only
  * `reading` and `objectAclAllows` tell of. The bucket's policy and ACL give no access to a version by its id, nor to
  * the listing of versions. A `Write` grant can destroy no version that has an id: only the null version, by replacing
  * it. It can lock any version, but not lift a hold nor bypass governance.
  */
object Authorization:
  import Permission.{Read, Write}

  /** The operations that a request without a signature may ask for, if the bucket's policy or ACL allows them (an ACL
    * gives ListObjects and HeadBucket, and an object's reading it). Every other is refused to it before anything is
    * read.
    */
  val Unsigned: Set[Operation] = Set(Operation.GetObject, Operation.HeadObject, Operation.GetObjectTagging,
    Operation.GetObjectAttributes, Operation.ListObjects, Operation.ListObjectsV2, Operation.HeadBucket,
    Operation.GetBucketLocation)

  private val ExpectedOwnerHeader = "x-amz-expected-bucket-owner"

  /** Which accounts may perform an action, besides the bucket's owner and whatever its policy gives everyone. */
  private enum Allowed:
    case EveryAccount
    /** Accounts granted at least one of `permissions`. */
    case Granted(permissions: Permission*)
    case OwnerOnly

  private def allowed(action: S3Action): Allowed =
    import Allowed.*
    action match
      case S3Action.GetObject | S3Action.GetObjectTagging | S3Action.GetObjectAttributes | S3Action.ListBucket |
          S3Action.GetObjectVersion | S3Action.GetObjectVersionTagging | S3Action.GetObjectVersionAttributes |
          S3Action.ListBucketVersions | S3Action.GetObjectRetention | S3Action.GetObjectLegalHold => Granted(Read)
      case S3Action.PutObject | S3Action.PutObjectTagging | S3Action.DeleteObjectTagging | S3Action.DeleteObject |
          S3Action.AbortMultipartUpload | S3Action.ListMultipartUploadParts | S3Action.PutObjectVersionTagging |
          S3Action.DeleteObjectVersionTagging | S3Action.PutObjectRetention | S3Action.PutObjectLegalHold =>
        Granted(Write)
      case S3Action.ListBucketMultipartUploads | S3Action.GetBucketLocation | S3Action.GetBucketVersioning |
          S3Action.GetBucketObjectLockConfiguration =>
        Granted(Read, Write)
      case S3Action.DeleteBucket | S3Action.GetBucketAcl | S3Action.PutBucketAcl | S3Action.GetObjectAcl |
          S3Action.PutObjectAcl | S3Action.GetBucketCORS | S3Action.PutBucketCORS |
          S3Action.GetLifecycleConfiguration | S3Action.PutLifecycleConfiguration |
          S3Action.GetBucketPolicy | S3Action.PutBucketPolicy | S3Action.DeleteBucketPolicy |
          S3Action.GetBucketPolicyStatus | S3Action.GetBucketPublicAccessBlock |
          S3Action.PutBucketPublicAccessBlock | S3Action.GetBucketOwnershipControls |
          S3Action.PutBucketOwnershipControls | S3Action.PutBucketVersioning | S3Action.DeleteObjectVersion |
          S3Action.GetObjectVersionAcl | S3Action.PutObjectVersionAcl | S3Action.LiftObjectLegalHold |
          S3Action.BypassGovernanceRetention | S3Action.PutBucketObjectLockConfiguration => OwnerOnly
      case S3Action.CreateBucket | S3Action.ListAllMyBuckets => EveryAccount

  /** Whether `requester` may perform `action` on the bucket whose access is `access`, or on its object `key`. `prefix`
    * is the one a listing was sent, `None` if it was sent none, which is not the empty one.
    */
  def allows(requester: Requester, action: S3Action, access: BucketAccess, key: Option[String] = None,
    prefix: Option[String] = None): Boolean =
    val byAccount = requester match
      case account: AccountId => accountMay(account, action, access)
      case Anonymous => false
    byAccount || everyoneMay(action, access, key, prefix) || bucketAclMay(requester, action, access)

  /** Whether `account` may, as the bucket's owner or by its grant. */
  private def accountMay(account: AccountId, action: S3Action, access: BucketAccess): Boolean =
    account == access.owner || (allowed(action) match
      case Allowed.EveryAccount => true
      case Allowed.Granted(permissions*) =>
        val granted = access.grants.getOrElse(account, Set.empty)
        permissions.exists(granted)
      case Allowed.OwnerOnly => false)

  /** Whether the bucket's policy lets everyone, unless the block's `restrictPublicBuckets` suspends it. */
  private def everyoneMay(action: S3Action, access: BucketAccess, key: Option[String],
    prefix: Option[String]): Boolean =
    val rules = access.publicRules
    def onKey(patterns: Vector[KeyPattern]) = key.exists(k => patterns.exists(_.matches(k)))
    !access.block.exists(_.restrictPublicBuckets) && (action match
      case S3Action.GetObject => onKey(rules.read)
      case S3Action.GetObjectTagging => onKey(rules.readTags)
      case S3Action.GetObjectAttributes => onKey(rules.readAttributes)
      case S3Action.ListBucket => rules.listAll || prefix.exists(p => rules.listPrefixes.exists(_.matches(p)))
      case S3Action.GetBucketLocation => rules.location
      case _ => false)

  /** Whether the bucket's ACL lets `requester`: it gives the listing, and nothing else. */
  private def bucketAclMay(requester: Requester, action: S3Action, access: BucketAccess): Boolean =
    action == S3Action.ListBucket && aclsInForce(access) && aclGives(access.acl, requester)

  private def aclsInForce(access: BucketAccess): Boolean =
    access.aclsEnabled && !access.block.exists(_.ignorePublicAcls)

  private def aclGives(acl: CannedAcl, requester: Requester): Boolean = acl match
    case CannedAcl.Private => false
    case CannedAcl.PublicRead => true
    case CannedAcl.AuthenticatedRead => requester != Anonymous

  /** `action`, or its counterpart for a version if the request names one */
  def ofVersion(action: S3Action, versionId: Option[String]): S3Action =
    if versionId.isEmpty then action
    else action match
      case S3Action.GetObject => S3Action.GetObjectVersion
      case S3Action.GetObjectTagging => S3Action.GetObjectVersionTagging
      case S3Action.GetObjectAttributes => S3Action.GetObjectVersionAttributes
      case S3Action.PutObjectTagging => S3Action.PutObjectVersionTagging
      case S3Action.DeleteObjectTagging => S3Action.DeleteObjectVersionTagging
      case S3Action.DeleteObject => S3Action.DeleteObjectVersion
      case S3Action.GetObjectAcl => S3Action.GetObjectVersionAcl
      case S3Action.PutObjectAcl => S3Action.PutObjectVersionAcl
      case other => other

  /** `s3:GetObject` on `key`, or `s3:GetObjectVersion` if a version of it is read (`versioned`), before anything of the
    * object is known. Where `allows` refuses it, the ACL of the object or version may still give it, while ACLs are on
    * and not ignored; whoever cannot see that ACL must refuse.
    */
  def reading(requester: Requester, access: BucketAccess, key: String, versioned: Boolean = false): ReadAccess =
    val action = if versioned then S3Action.GetObjectVersion else S3Action.GetObject
    if allows(requester, action, access, Some(key)) then
      ReadAccess.Allowed
    else if aclsInForce(access) then
      ReadAccess.ByObjectAcl
    else
      ReadAccess.Refused

  /** Whether `acl`, an object's, lets `requester` read it. */
  def objectAclAllows(requester: Requester, access: BucketAccess, acl: ObjectAcl): Boolean =
    aclsInForce(access) && aclGives(acl.canned, requester)

  /** Whether a request by a caller who has the rights may set the ACL it asks for: with ACLs off only `private`, and
    * on an object bucket-owner-full-control; else no public ACL under the block's `blockPublicAcls`, and only what is
    * served.
    */
  def takesAsked(access: BucketAccess, asked: AskedAcl, onObject: Boolean): Either[S3Error, Unit] =
    val isPrivate = asked match
      case AskedAcl.Served(acl) => acl.canned == CannedAcl.Private && (onObject || !acl.bucketOwnerFullControl)
      case AskedAcl.Unserved(_, _) => false
    if !access.aclsEnabled && !isPrivate then
      Left(S3Error.AccessControlListNotSupported())
    else if asked.isPublic && access.block.exists(_.blockPublicAcls) then
      Left(S3Error.AccessDenied(
        "Access Denied: the bucket's public access block setting BlockPublicAcls refuses public ACLs"))
    else
      asked match
        case AskedAcl.Unserved(what, _) => Left(S3Error.NotImplemented(s"$what is not implemented"))
        case AskedAcl.Served(_) => Right(())

  /** Whether a bucket or an object of it may be given `acl`. A backend calls it on the access that its change of a
    * bucket's ACL replaces. `Private` is always taken.
    */
  def takesAcl(access: BucketAccess, acl: CannedAcl): Either[S3Error, Unit] =
    takesAsked(access, AskedAcl.Served(ObjectAcl(acl)), onObject = false)

  /** Whether the bucket may be given `ownership`: ACLs are not turned off while its ACL is not private. A backend
    * calls it on the access its change replaces.
    */
  def takesOwnership(access: BucketAccess, ownership: ObjectOwnership): Either[S3Error, Unit] =
    Either.cond(ownership != ObjectOwnership.BucketOwnerEnforced || access.acl == CannedAcl.Private, (),
      S3Error.InvalidBucketAclWithObjectOwnership())

  /** `info` as a listing shows it of an object: the owner shown, and neither tags, lock nor ACL. */
  def shownListed(access: BucketAccess, info: ObjectInfo): ObjectInfo =
    info.copy(owner = shownOwner(access, info.owner, info.acl), acl = ObjectAcl(), tags = ObjectTags.Empty,
      lock = ObjectLock.None)

  /** The account shown as the owner of an object that `writer` wrote. No right depends on it. */
  def shownOwner(access: BucketAccess, writer: AccountId, acl: ObjectAcl): AccountId = access.ownership match
    case Some(ObjectOwnership.BucketOwnerEnforced) => access.owner
    case Some(ObjectOwnership.BucketOwnerPreferred) if acl.bucketOwnerFullControl => access.owner
    case _ => writer

  /** Whether the bucket may be given a policy, each of which is public: `AccessDenied` if its block's
    * `blockPublicPolicy` is on. A backend calls it on the access its change of the policy requires.
    */
  def takesPolicy(access: BucketAccess): Either[S3Error, Unit] =
    Either.cond(!access.block.exists(_.blockPublicPolicy), (), S3Error.AccessDenied(
      "Access Denied: the bucket's public access block setting BlockPublicPolicy refuses public policies"))

  /** Whether the bucket has Object Lock, without which it has no locks to set or show: `InvalidRequest` if not. */
  def takesLocks(access: BucketAccess): Either[S3Error, Unit] =
    Either.cond(access.objectLock, (), S3Error.InvalidRequest("Bucket is missing Object Lock Configuration"))

  /** The check that `requester` may perform `action` on `bucket`, or on `key` of it, else `AccessDenied`. One of
    * `expectedOwners` that is not the id of the bucket's owner is `AccessDenied` for everyone. `prefix` is as for
    * `allows`. No rule depends on `bucket`: a bucket's access has only its own.
    */
  def authorize(requester: Requester, action: S3Action, bucket: String, key: Option[String],
    expectedOwners: Seq[String] = Nil, prefix: Option[String] = None): Authorize =
    authorizeAll(requester, Seq(action), bucket, key, expectedOwners, prefix)

  /** `authorize` for a request that needs every one of `actions`. */
  def authorizeAll(requester: Requester, actions: Seq[S3Action], bucket: String, key: Option[String],
    expectedOwners: Seq[String] = Nil, prefix: Option[String] = None): Authorize =
    access =>
      ownedBy(expectedOwners)(access).flatMap: _ =>
        Either.cond(actions.forall(allows(requester, _, access, key, prefix)), (), S3Error.AccessDenied())

  /** What a write with `precondition` that asks for an ACL and a `lock` and sends `tags` is checked for. As on AWS,
    * `If-Match` needs `s3:GetObject` too, since its outcome tells of the object there; `If-None-Match` does not. A
    * public ACL needs `s3:PutObjectAcl`, any tags `s3:PutObjectTagging`, a retention `s3:PutObjectRetention`, and a
    * legal hold, `OFF` too, as it lifts none, `s3:PutObjectLegalHold`.
    */
  def writing(precondition: Option[WritePrecondition], asked: Option[AskedAcl], tags: ObjectTags,
    lock: ObjectLock): Seq[S3Action] =
    val reads = precondition match
      case Some(WritePrecondition.IfMatch(_)) => Some(S3Action.GetObject)
      case Some(WritePrecondition.IfNoneMatch) | None => None
    Seq(S3Action.PutObject) ++ reads ++ Option.when(asked.exists(_.isPublic))(S3Action.PutObjectAcl) ++
      Option.when(!tags.isEmpty)(S3Action.PutObjectTagging) ++ lock.retention.map(_ => S3Action.PutObjectRetention) ++
      lock.hold.map(_ => S3Action.PutObjectLegalHold)

  /** What a change of a version's legal hold to `hold` is checked for: to lift one is a right of its own, asked for
    * even if none is on.
    */
  def holding(hold: LegalHold): S3Action = hold match
    case LegalHold.On => S3Action.PutObjectLegalHold
    case LegalHold.Off => S3Action.LiftObjectLegalHold

  /** What a delete with `condition` is checked for. As on AWS, an ETag to match needs `s3:GetObject` too, and `*` does
    * not. AWS does not say what a size or a date needs; they tell as much as an ETag, so they need the same.
    */
  def deleting(condition: Option[DeleteCondition]): Seq[S3Action] =
    if condition.exists(c => c.etag.exists(_ != "*") || c.lastModified.isDefined || c.size.isDefined) then
      Seq(S3Action.DeleteObject, S3Action.GetObject)
    else
      Seq(S3Action.DeleteObject)

  /** The check of the bucket's owner alone: that each of `expectedOwners` is its id. */
  private[s3] def ownedBy(expectedOwners: Seq[String]): Authorize =
    access => Either.cond(expectedOwners.forall(_ == access.owner.toString), (), S3Error.AccessDenied())

  /** The check that the requester may perform every one of `actions` on the request's bucket or object, whose owner
    * must be the one `x-amz-expected-bucket-owner` names, if sent.
    */
  private[s3] def ofRequest(request: S3Request, context: RequestContext, actions: S3Action*): Authorize =
    val (bucket, key) = request.resource match
      case Resource.Bucket(name) => (name, None)
      case Resource.Object(name, key) => (name, Some(key))
      case Resource.Service => throw IllegalArgumentException("not a bucket or an object")
    authorizeAll(context.requester, actions, bucket, key, expectedOwners(request))

  /** `RequestRules.ofPut` of the request's object. */
  private[s3] def ofWrite(request: S3Request, context: RequestContext, precondition: Option[WritePrecondition],
    asked: Option[AskedAcl], tags: ObjectTags, lock: ObjectLock): Authorize =
    val (bucket, key) = request.resource match
      case Resource.Object(bucket, key) => (bucket, key)
      case other => throw IllegalArgumentException(s"not an object: $other")
    RequestRules.ofPut(context.requester, bucket, key, precondition, asked, tags, lock, expectedOwners(request))

  /** `rights`, then whether the bucket has Object Lock (`takesLocks`), on the same access. */
  private[s3] def alsoTakingLocks(rights: Authorize): Authorize =
    access => rights(access).flatMap(_ => takesLocks(access))

  /** `rights`, then whether the ACL asked for, if any, may be set (`takesAsked`), on the same access. */
  private[s3] def alsoTaking(rights: Authorize, asked: Option[AskedAcl], onObject: Boolean): Authorize =
    access => rights(access).flatMap(_ => asked.fold(Right(()))(takesAsked(access, _, onObject)))

  /** `x-amz-expected-bucket-owner`'s check alone, where the requester's rights are checked later. */
  private[s3] def ofExpectedOwner(request: S3Request): Authorize = ownedBy(expectedOwners(request))

  /** `x-amz-expected-bucket-owner`, as sent: every value of it. */
  private[s3] def expectedOwners(request: S3Request): Seq[String] =
    request.http.headers.getAll(ExpectedOwnerHeader).map(_.trim)
