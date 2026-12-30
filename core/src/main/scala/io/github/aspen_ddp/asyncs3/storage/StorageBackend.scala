package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm, DigestStream}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** A bucket as the backend records it. `owner` is the creator's account.
  * `created` is kept to the millisecond (all S3 shows of it), so a backend may store epoch milliseconds.
  */
final case class BucketInfo(name: String, owner: AccountId, created: Instant)

/** `ownership` is the new bucket's Object Ownership setting. With `objectLock` the bucket has Object Lock, without a
  * default retention, and its versioning is `Enabled`, both from its first moment. A backend that keeps no locks must
  * refuse that (`NotImplemented`), or it is lost silently.
  */
final case class CreateBucketRequest(name: String, owner: AccountId,
  ownership: ObjectOwnership = ObjectOwnership.BucketOwnerEnforced, objectLock: Boolean = false)

final case class DeleteBucketRequest(authorize: Authorize, name: String)

final case class HeadBucketRequest(authorize: Authorize, name: String)

/** All of `owner`'s buckets (pagination is a later addition). */
final case class ListBucketsRequest(owner: AccountId)

final case class GetBucketCorsRequest(authorize: Authorize, bucket: String)

/** The rules replace all the bucket had. */
final case class PutBucketCorsRequest(authorize: Authorize, bucket: String, configuration: CorsConfiguration)

final case class DeleteBucketCorsRequest(authorize: Authorize, bucket: String)

final case class GetBucketLifecycleRequest(authorize: Authorize, bucket: String)

/** The rules replace all the bucket had. */
final case class PutBucketLifecycleRequest(authorize: Authorize, bucket: String, configuration: LifecycleConfiguration)

final case class DeleteBucketLifecycleRequest(authorize: Authorize, bucket: String)

final case class GetBucketPolicyRequest(authorize: Authorize, bucket: String)

/** The policy, text and rules, replaces the one the bucket had. */
final case class PutBucketPolicyRequest(authorize: Authorize, bucket: String, policy: BucketPolicy)

final case class DeleteBucketPolicyRequest(authorize: Authorize, bucket: String)

final case class GetPublicAccessBlockRequest(authorize: Authorize, bucket: String)

/** All four settings of `block` replace those the bucket had. */
final case class PutPublicAccessBlockRequest(authorize: Authorize, bucket: String, block: PublicAccessBlock)

final case class DeletePublicAccessBlockRequest(authorize: Authorize, bucket: String)

final case class GetBucketOwnershipRequest(authorize: Authorize, bucket: String)

/** `ownership` replaces the setting the bucket had. */
final case class PutBucketOwnershipRequest(authorize: Authorize, bucket: String, ownership: ObjectOwnership)

final case class DeleteBucketOwnershipRequest(authorize: Authorize, bucket: String)

/** The bucket's ACL becomes `acl`. */
final case class PutBucketAclRequest(authorize: Authorize, bucket: String, acl: CannedAcl)

/** Metadata stored with an object and returned with it. Values are as received (byte strings, as in
  * `HttpRequest`). `user` holds the `x-amz-meta-*` headers, names lowercased without the prefix, in order.
  */
final case class ObjectMetadata(
  contentType: Option[String] = None,
  contentEncoding: Option[String] = None,
  contentDisposition: Option[String] = None,
  contentLanguage: Option[String] = None,
  cacheControl: Option[String] = None,
  expires: Option[String] = None,
  user: Vector[(String, String)] = Vector.empty)

enum ChecksumType:
  case FullObject, Composite

/** A stored checksum: Base64 of the digest (for `Composite`, of the digest of the parts' digests, with the
  * core appending `-N`).
  */
final case class Checksum(algorithm: ChecksumAlgorithm, base64: String, checksumType: ChecksumType = ChecksumType.FullObject)

/** An object's metadata. `etag` has no quotes: 32 lowercase hex digits, or `<hex>-<parts>` for a multipart object.
  * `lastModified` is kept to the millisecond. `partsCount` is set for multipart objects. `versionId` is `None` in a
  * bucket whose versioning was never set, else the version's id, `null` included; listings leave it `None`. `owner`
  * is the account that wrote the object, whoever is shown as its owner. `acl` is
  * what the core judges a read on; a stored one that a backend does not know, or finds damaged, is `ObjectAcl()`.
  * `tags` are the object's in listings too, for the backend's caller: the core shows them only to who may read them.
  * `expiration` is when the object expires and by which of the bucket's lifecycle rules, by days of 24 hours, however
  * long the backend's are. It is set in what putObject, copyObject, completeMultipartUpload, getObject and headObject
  * answer, and `None` in listings. A backend that cannot tell leaves it out rather than fail the request.
  * `lock` is the retention and legal hold of this version, also once its date has passed: the core shows each only to
  * who may see it. Listings may leave it out.
  */
final case class ObjectInfo(
  key: String,
  size: Long,
  etag: String,
  lastModified: Instant,
  owner: AccountId,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksum: Option[Checksum] = None,
  partsCount: Option[Int] = None,
  versionId: Option[String] = None,
  acl: ObjectAcl = ObjectAcl(),
  tags: ObjectTags = ObjectTags.Empty,
  expiration: Option[ObjectExpiration] = None,
  lock: ObjectLock = ObjectLock.None)

/** Bytes `first` to `last` inclusive, within the object (`0 <= first <= last < size`). */
final case class ByteRange(first: Long, last: Long):
  def length: Long = last - first + 1

/** A read object: its metadata, the range served (`None`: all of it) and the bytes of that range.
  * `partChecksum` is the checksum of the part read with `GetObjectRequest.partNumber`, when that part has one
  * (`None` otherwise, and when reading part 1 of an object that was not uploaded in parts: its checksum is
  * `info.checksum`).
  */
final case class ObjectData(info: ObjectInfo, range: Option[ByteRange], body: ByteStream,
  partChecksum: Option[Checksum] = None)

/** A condition on the object a write replaces, the key's current version; a delete marker is no object
  * (`StorageBackend` says when it is judged).
  */
enum WritePrecondition:
  /** `If-Match`: the object's ETag is `etag` (no quotes); `"*"`: there is any object. */
  case IfMatch(etag: String)
  case IfNoneMatch // If-None-Match: *

  /** Whether a write of `key` over `existing` (`None`: no object) may proceed. `IfNoneMatch` over an object, and
    * `IfMatch` of another ETag, fail `PreconditionFailed`; `IfMatch` over no object fails `NoSuchKey`.
    */
  def check(key: String, existing: Option[ObjectInfo]): Either[S3Error, Unit] = this match
    case IfNoneMatch =>
      if existing.isEmpty then Right(()) else Left(S3Error.PreconditionFailed("If-None-Match"))
    case IfMatch(etag) =>
      existing match
        case None => Left(S3Error.NoSuchKey(key))
        case Some(info) if etag == "*" || etag == info.etag => Right(())
        case Some(_) => Left(S3Error.PreconditionFailed("If-Match"))

/** The conditions of a delete on the object it removes: at least one is set, as a delete without any has no
  * `DeleteCondition`, and all those set must hold. `etag` has no quotes, and `"*"` is any object. `lastModified`
  * compares with the object's at whole seconds, as `Last-Modified` shows it.
  */
final case class DeleteCondition(
  etag: Option[String] = None,
  lastModified: Option[Instant] = None,
  size: Option[Long] = None):
  require(etag.isDefined || lastModified.isDefined || size.isDefined, "a delete condition without any condition")

  /** Whether `existing` may be deleted; else `PreconditionFailed` naming the first condition that does not hold, in
    * the order ETag, time, size. A delete of a missing object is not checked: it succeeds, but over a current delete
    * marker (`overDeleteMarker`).
    */
  def check(existing: ObjectInfo): Either[S3Error, Unit] =
    def seconds(t: Instant): Instant = t.truncatedTo(ChronoUnit.SECONDS)
    if etag.exists(e => e != "*" && e != existing.etag) then Left(S3Error.PreconditionFailed("If-Match"))
    else if lastModified.exists(seconds(_) != seconds(existing.lastModified)) then
      Left(S3Error.PreconditionFailed("x-amz-if-match-last-modified-time"))
    else if size.exists(_ != existing.size) then Left(S3Error.PreconditionFailed("x-amz-if-match-size"))
    else Right(())

  /** The failure of a delete without a `versionId` whose key's current version is a delete marker: there is no object,
    * so no condition holds, `"*"` neither. It names the first condition set, in `check`'s order.
    */
  def overDeleteMarker: S3Error =
    S3Error.PreconditionFailed(
      if etag.isDefined then "If-Match"
      else if lastModified.isDefined then "x-amz-if-match-last-modified-time"
      else "x-amz-if-match-size")

/** The object a copy reads from: the key's current version, or the one `versionId` names, which the backend judges as
  * it does `GetObjectRequest.versionId`.
  */
final case class CopySource(bucket: String, key: String, versionId: Option[String] = None)

/** A PutObject. The backend reads `body` to its end (`length` bytes; the core has already checked the framing),
  * then waits for `digests`, which fails if the body did not verify; only then does it commit, with
  * `etag = digests.md5Hex` and the checksum from `digests`. A failed read or digest commits nothing, and the
  * previous object (if any) stays. A backend that fails before the end cancels `body`. Digests whose `length`
  * differs from the request's `length` fail `IncompleteBody` and commit nothing.
  *
  * With a `precondition`, the object is replaced only if `WritePrecondition.check` passes on the object it replaces
  * at the moment of the commit; otherwise the call fails with the check's error and changes nothing. A backend may
  * also fail so before reading `body`, which it then cancels.
  *
  * The object's ACL is `acl`, whatever the one it replaces had. `authorize` has judged it: a write that passed stores
  * it, though the bucket's settings change under it. Its tags are `tags`, never those of the one it replaces. A backend
  * that does not keep tags must refuse a request that carries any (`NotImplemented`), or they are lost silently.
  *
  * `lock` is what the request asks for, and `authorize` refuses one in a bucket without Object Lock. The new version
  * gets `ObjectLockRules.onWrite` of it, by the bucket's settings at the commit and the version's last-modified time; a
  * retention asked for is taken even if its date has passed by then. The lock of the object replaced never counts. A
  * backend that keeps no locks must refuse a request that asks for one (`NotImplemented`), or it is lost silently.
  */
final case class PutObjectRequest(
  authorize: Authorize,
  bucket: String,
  key: String,
  length: Long,
  body: ByteStream,
  digests: Future[BodyDigests],
  owner: AccountId,
  metadata: ObjectMetadata = ObjectMetadata(),
  precondition: Option[WritePrecondition] = None,
  acl: ObjectAcl = ObjectAcl(),
  tags: ObjectTags = ObjectTags.Empty,
  lock: ObjectLock = ObjectLock.None)

/** A CopyObject: `key` of `bucket` becomes a copy of `source`, replacing any object there. There is no body; the
  * backend copies, ideally without moving data, and whatever later happens to the source or the copy leaves the
  * other as it was.
  *
  * The copy has the source's content, size, ETag, checksum, parts count and part boundaries, so `partNumber` reads
  * work on a copy of a multipart object as on the source. Its owner is `owner`, its last-modified the time of the
  * copy, and its metadata `metadata` (`x-amz-metadata-directive: REPLACE`) or, with `None` (`COPY`), the source's. Its
  * ACL is `acl`, never the source's, onto itself too. Its tags are `tags` (`x-amz-tagging-directive: REPLACE`) or, with
  * `None` (`COPY`), the source's as `selectSource` saw them. The info answered has the tags as copied, even if the copy
  * was tagged anew since: the core judges them. A backend that does not keep tags must refuse a request that carries
  * any (`NotImplemented`), or they are lost silently. Its lock is as `PutObjectRequest`'s, never the source's.
  * The source may be in another bucket, or be `key` itself (the core refuses that without new metadata).
  *
  * `selectSource` judges the source (whether its ACL lets the requester read it, whether they may read the tags it has,
  * the `x-amz-copy-source-if-*` conditions and what else depends on the source): it must be called, sees the info of
  * exactly what is then copied, from one snapshot, and its `Left` fails the call. A backend that retries calls it
  * again, on the source as it then is; and after any later call of `authorizeSource` it must call it again, or the
  * answer is refused. The core answers by the info it saw last. So if an earlier attempt turns out to have made the
  * copy, the backend calls it once more with the info of that attempt's source. `precondition` is on the object
  * replaced, as for `PutObjectRequest`, and is judged last: a missing source, then `selectSource`, fail the call before
  * it. A missing source is `NoSuchBucket`, or what `GetObjectRequest` says of a key or version that is missing or a
  * delete marker; a missing target bucket is `NoSuchBucket`; a call that fails for any of these changes nothing.
  *
  * `authorize` is called on the target's bucket and `authorizeSource` on the source's, both before the source's object
  * is read; within one bucket, both on that one.
  */
final case class CopyObjectRequest(
  authorize: Authorize,
  authorizeSource: Authorize,
  bucket: String,
  key: String,
  source: CopySource,
  owner: AccountId,
  metadata: Option[ObjectMetadata] = None,
  selectSource: ObjectInfo => Either[S3Error, Unit] = _ => Right(()),
  precondition: Option[WritePrecondition] = None,
  acl: ObjectAcl = ObjectAcl(),
  tags: Option[ObjectTags] = None,
  lock: ObjectLock = ObjectLock.None)

/** A GetObject. `select` sees the object's metadata (from the same snapshot as the bytes) and decides: `Left` to
  * fail (its ACL does not let the requester read it, precondition, `304`, `InvalidRange`), `Right(range)` to serve that
  * range or, with `None`, all of it. A range not within the object (`0 <= first <= last < size`) fails `InvalidRange`
  * rather than serving a short body.
  * With `partNumber` (the core never sends a range with it), `select` decides the conditions only, then the backend
  * serves that part: of a multipart object, the part's bytes as `range`; of any other object, part 1 is the whole
  * object (`range = None`). A part past the count → `InvalidPart`; a zero-length part → `InvalidRange` (no
  * `ByteRange` is empty). A backend must call `select` before it fails for anything about the object or serves it:
  * `authorize` may have passed only because the object's ACL is yet to be judged. After any later call of
  * `authorize` in the same request it must call `select` again, or the answer is refused.
  *
  * Without `versionId` the current version is read: a key with no version is `NoSuchKey`, and one whose current version
  * is a delete marker `NoSuchKey` with the marker's id (`marker`). With it that version is read, whether current or
  * not: one that is not there is `NoSuchVersion`, a delete marker `DeleteMarkerRead`. The backend judges ids:
  * `InvalidArgument("Invalid version id specified", Some("versionId" -> id))` for one that is not an id, the empty one
  * included. So do the other requests that name a version. A backend that keeps no versions refuses a `versionId` with
  * `NotImplemented`, here and in them.
  */
final case class GetObjectRequest(
  authorize: Authorize,
  bucket: String,
  key: String,
  select: ObjectInfo => Either[S3Error, Option[ByteRange]] = _ => Right(None),
  versionId: Option[String] = None,
  partNumber: Option[Int] = None)

/** A HeadObject, which answers the object's info. As `authorize` may have passed only because the object's ACL is yet
  * to be judged, the core judges that info before it shows any of it: the info answered must be of the bucket that
  * `authorize` was last called on. `versionId` is as for `GetObjectRequest`.
  */
final case class HeadObjectRequest(authorize: Authorize, bucket: String, key: String, versionId: Option[String] = None)

/** A PutObjectAcl: the object's `acl.canned` becomes `acl`, and all else of it stays, `acl.bucketOwnerFullControl`,
  * ETag and last-modified included. `authorize` also judges whether the object may be given `acl`. The version changed
  * is the current one, or the one `versionId` names, as for `GetObjectRequest`; it stays where it is.
  */
final case class PutObjectAclRequest(authorize: Authorize, bucket: String, key: String, acl: CannedAcl,
  versionId: Option[String] = None)

/** The object's tags become `tags`, none if it is empty, and all else of it stays, ETag and last-modified included. Its
  * copies keep theirs. The version changed is as for `PutObjectAclRequest`.
  */
final case class PutObjectTagsRequest(authorize: Authorize, bucket: String, key: String, tags: ObjectTags,
  versionId: Option[String] = None)

/** The parts of the object after number `afterPart`, at most `maxParts` of them. Parts are numbered by their places in
  * the object, from 1, as for `GetObjectRequest.partNumber`, whatever their numbers were in the upload. With `maxParts`
  * 0 the answer is the object's info alone, `truncated` false.
  *
  * `select` is judged as `GetObjectRequest`'s: it must be called, sees the info that is answered, of the very object
  * whose parts are listed, and its `Left` fails the call; after any later call of `authorize` it must be called again,
  * or the answer is refused. `versionId` is as for `GetObjectRequest`.
  */
final case class ListObjectPartsRequest(
  authorize: Authorize,
  bucket: String,
  key: String,
  select: ObjectInfo => Either[S3Error, Unit] = _ => Right(()),
  afterPart: Int = 0,
  maxParts: Int = 1000,
  versionId: Option[String] = None)

/** `checksum` is the part's own, if it has one. */
final case class ObjectPart(partNumber: Int, size: Long, checksum: Option[Checksum])

/** `parts` is empty, and `truncated` false, for an object not uploaded in parts. */
final case class ListObjectPartsResult(info: ObjectInfo, parts: Vector[ObjectPart], truncated: Boolean)

/** A DeleteObject. It succeeds when there is no object, whatever its `condition`, but over a current delete marker
  * (below). With a condition, an object is removed only if `DeleteCondition.check` passes on it at the moment it is
  * removed; otherwise the call fails with the check's error and the object stays.
  *
  * Without `versionId`, in a bucket whose versioning was never set the object is removed. When it is `Enabled` a delete
  * marker becomes the current version, over a missing key and over another marker too, and every version stays; when
  * `Suspended` the marker is the null version, and replaces the one the key had. The marker's owner is the bucket's.
  * With a `condition`, a key that has no version succeeds and gets no marker, and one whose current version is a delete
  * marker fails with `DeleteCondition.overDeleteMarker`, whatever the condition, and nothing is written.
  *
  * With `versionId` that version alone is removed for good, and if it was current the newest one left becomes current;
  * a version that is not there is success, and an id that is not one `InvalidArgument`, as for `GetObjectRequest`. The
  * `condition` is judged on that version; a delete marker has no object to judge it on, and is removed.
  *
  * A version that its lock protects (`ObjectLockRules.protects`) as it would be removed, `bypassGovernance` being asked
  * of the bucket's access, stays, and the call fails with `ObjectLockRules.refusal`; the `condition` is judged first. A
  * delete without `versionId` puts its marker over a protected version as over any. What a backend cannot read of a
  * lock counts as protecting.
  */
final case class DeleteObjectRequest(authorize: Authorize, bucket: String, key: String,
  versionId: Option[String] = None, condition: Option[DeleteCondition] = None,
  bypassGovernance: BypassGovernance = _ => false)

/** What a delete did: the delete marker it made (`versionId` its id, `deleteMarker` true), or the version it removed
  * (`versionId` its id, `deleteMarker` whether that was a marker). The defaults if it did neither, and in a bucket
  * whose versioning was never set.
  */
final case class DeleteResult(versionId: Option[String] = None, deleteMarker: Boolean = false)

/** One object of a DeleteObjects; `condition` as in `DeleteObjectRequest`, for this mention of `key` only. */
final case class ObjectIdentifier(key: String, versionId: Option[String] = None,
  condition: Option[DeleteCondition] = None)

/** `authorize` gives the check of each of `objects`: its `Left` is that object's result, and leaves the others
  * unaffected. It depends on the condition, so two mentions of one key may have different checks. `bypassGovernance` is
  * as for `DeleteObjectRequest`, for all of them.
  */
final case class DeleteObjectsRequest(authorize: ObjectIdentifier => Authorize, bucket: String,
  objects: Vector[ObjectIdentifier], bypassGovernance: BypassGovernance = _ => false)

/** A listing page, for ListObjects V1 and V2 alike (the core maps marker, start-after and continuation tokens
  * onto `after`). Keys are ordered by their UTF-8 bytes. Only keys starting with `prefix` and greater than `after`
  * are listed; if `after`, past `prefix`, contains `delimiter`, every key sharing `after` up to and including that
  * delimiter is skipped too (that group was already returned, as in rgw). With a delimiter, each key whose rest
  * after `prefix` contains it is listed once as the common prefix `prefix + rest up to and including the
  * delimiter`. Keys and common prefixes, merged in order, count together towards `maxKeys` (0 to 1000; 0 gives
  * an empty page that is not truncated). `Listing.page` implements this over a key-ordered scan, and
  * `Listing.Pager` over a scan that is asynchronous or seeks.
  */
final case class ListObjectsRequest(
  authorize: Authorize,
  bucket: String,
  prefix: String = "",
  delimiter: Option[String] = None,
  after: Option[String] = None,
  maxKeys: Int = 1000)

/** `nextAfter` is the last key or common prefix returned, set when `truncated`. */
final case class ListObjectsResult(
  objects: Vector[ObjectInfo],
  commonPrefixes: Vector[String],
  truncated: Boolean,
  nextAfter: Option[String])

/** `owner` is the account that began the upload, `acl` and `tags` are the completed object's, and `lock` is what the
  * upload asked for.
  */
final case class UploadInfo(
  key: String,
  uploadId: String,
  initiated: Instant,
  owner: AccountId,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksumAlgorithm: Option[ChecksumAlgorithm] = None,
  checksumType: Option[ChecksumType] = None,
  acl: ObjectAcl = ObjectAcl(),
  tags: ObjectTags = ObjectTags.Empty,
  lock: ObjectLock = ObjectLock.None)

/** `checksumType` is `x-amz-checksum-type` (`FULL_OBJECT` or `COMPOSITE`), with `checksumAlgorithm`. `acl`, which
  * `authorize` has judged, is kept with the upload, and the completed object gets it, whatever the bucket's settings
  * are by then. It gets `tags` too. A backend that does not keep tags must refuse a request that carries any
  * (`NotImplemented`), or they are lost silently.
  *
  * `lock` is kept with the upload too, and refused as `PutObjectRequest`'s. The completed object gets
  * `ObjectLockRules.onWrite` of it, by the bucket's settings at the completion and counted from that; a retention asked
  * for here is taken even if its date has passed by then.
  */
final case class CreateUploadRequest(
  authorize: Authorize,
  bucket: String,
  key: String,
  owner: AccountId,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksumAlgorithm: Option[ChecksumAlgorithm] = None,
  checksumType: Option[ChecksumType] = None,
  acl: ObjectAcl = ObjectAcl(),
  tags: ObjectTags = ObjectTags.Empty,
  lock: ObjectLock = ObjectLock.None)

/** An UploadPart: the body and digests follow `PutObjectRequest`'s contract. The backend checks that the upload
  * exists (`NoSuchUpload`, also for an upload of another key) before reading the body, and again when it commits
  * (the upload may have been completed or aborted meanwhile). The part's checksum is checked with
  * `Multipart.partChecksum`. A part number already uploaded is replaced. `partNumber` is 1 to 10000 (checked by
  * the core).
  */
final case class UploadPartRequest(
  authorize: Authorize,
  bucket: String,
  key: String,
  uploadId: String,
  partNumber: Int,
  length: Long,
  body: ByteStream,
  digests: Future[BodyDigests])

/** An UploadPartCopy: part `partNumber` of the upload becomes a copy of `source`'s bytes, all of them or a range. There
  * is no body. The part is one like any other: its ETag is the MD5 of its bytes, its last-modified the time of the
  * copy, and its checksum, computed by the backend, of the upload's algorithm, or CRC64NVME in an upload without one.
  * It shares nothing with the source, and replaces a part of its number once it is stored whole; a call that fails
  * leaves that part as it was.
  *
  * `select` is `GetObjectRequest`'s: it must be called, sees the info of exactly what is copied, from one snapshot, and
  * decides on the range (`None`: the whole source), or fails the call; after any later call of `authorizeSource` it
  * must be called again, or the answer is refused. The upload is judged first (`NoSuchUpload`), then the source
  * (`NoSuchBucket`, `NoSuchKey`, `select`'s failure, `InvalidRange` for a range not within it). `select`
  * also bounds what is copied to `Multipart.MaxPartSize` (the core's does).
  *
  * `authorize` is called on the target's bucket, before the upload is looked up, and `authorizeSource` on the source's,
  * before the source's object is.
  */
final case class UploadPartCopyRequest(
  authorize: Authorize,
  authorizeSource: Authorize,
  bucket: String,
  key: String,
  uploadId: String,
  partNumber: Int,
  source: CopySource,
  select: ObjectInfo => Either[S3Error, Option[ByteRange]] = _ => Right(None))

final case class PartInfo(partNumber: Int, etag: String, size: Long, lastModified: Instant, checksum: Option[Checksum] = None)

/** A part as CompleteMultipartUpload names it: number, ETag (quotes removed by the core), optional checksum. */
final case class CompletedPart(partNumber: Int, etag: String, checksum: Option[String] = None)

/** A CompleteMultipartUpload. The backend validates `parts` against the stored ones with `Multipart.complete`:
  * `InvalidPartOrder`, `InvalidPart`, `EntityTooSmall`; ETag `md5(concatenated part MD5s)-N`; the checksum.
  * Parts not listed are discarded; a part number listed twice in a row counts once, with its last entry. It then makes the
  * object visible and the upload gone, atomically. Complete is idempotent, since clients retry it after a
  * timeout: if the upload is gone but the key's object is the one these same parts produced (its ETag is theirs),
  * the backend returns that object rather than `NoSuchUpload` (as rgw does), once `objectSize` and `checksum`
  * agree with it (`Multipart.retried`). `checksum` is the whole object's
  * checksum the client sent (`x-amz-checksum-*`), to verify against the parts'; `objectSize` is
  * `x-amz-mp-object-size`, to verify against the parts' total (`InvalidRequest` on a mismatch);
  * `checksumType` is `x-amz-checksum-type`, which must be the upload's (`InvalidRequest`).
  *
  * With a `precondition`, the object becomes visible only if `WritePrecondition.check` passes on the object it
  * replaces at that moment; otherwise the call fails with the check's error and leaves the object, the upload and its
  * parts as they were, to be completed again or aborted. A repeat of a completion that succeeded, or that is still
  * running, answers that object whatever its condition.
  */
final case class CompleteUploadRequest(
  authorize: Authorize,
  bucket: String,
  key: String,
  uploadId: String,
  parts: Vector[CompletedPart],
  precondition: Option[WritePrecondition] = None,
  checksum: Option[Checksum] = None,
  objectSize: Option[Long] = None,
  checksumType: Option[ChecksumType] = None)

/** Discards the upload and its parts; `NoSuchUpload` if there is none. */
final case class AbortUploadRequest(authorize: Authorize, bucket: String, key: String, uploadId: String)

/** The upload's parts after `afterPart`, by number, at most `maxParts` of them. With `maxParts` 0 the answer is the
  * upload alone, `truncated` false: a backend then reads no part.
  */
final case class ListPartsRequest(
  authorize: Authorize,
  bucket: String,
  key: String,
  uploadId: String,
  afterPart: Option[Int] = None,
  maxParts: Int = 1000)

final case class ListPartsResult(upload: UploadInfo, parts: Vector[PartInfo], truncated: Boolean)

/** Uploads ordered by key (UTF-8 bytes), then by `uploadId` (lexicographic; backends should issue ids that sort
  * by creation, so this is also initiation order). Listed: uploads after (`afterKey`, `afterUploadId`) in that
  * order; without `afterUploadId`, after every upload of `afterKey`. The prefix/delimiter grouping, and skipping a
  * group, follow `ListObjectsRequest`.
  */
final case class ListUploadsRequest(
  authorize: Authorize,
  bucket: String,
  prefix: String = "",
  delimiter: Option[String] = None,
  afterKey: Option[String] = None,
  afterUploadId: Option[String] = None,
  maxUploads: Int = 1000)

/** When `truncated`, `nextAfterKey` is the last key or common prefix returned and `nextAfterUploadId` the last
  * upload's id (`None` if the page ended on a common prefix).
  */
final case class ListUploadsResult(
  uploads: Vector[UploadInfo],
  commonPrefixes: Vector[String],
  truncated: Boolean,
  nextAfterKey: Option[String] = None,
  nextAfterUploadId: Option[String] = None)

/** Where S3 data lives. Every operation takes a request case class, so later phases add fields with defaults
  * without breaking backends; a Phase 1 backend refuses a request that sets a later-phase field with
  * `NotImplemented` (or keeps the default of an operation added after Phase 1).
  *
  * Every request that names a bucket, but CreateBucket, carries the core's check of the requester's rights,
  * `authorize`. A backend calls it on the access of the bucket incarnation acted on (its owner, its grants, whether it
  * has Object Lock, and its public rules, ACL, Object Ownership and public access block as one read found them: rules
  * or an ACL passed without what suspends them would not be suspended), before anything else is read, revealed or
  * changed, and before the body is read; its `Left` fails the call, cancelling the body. A missing bucket is
  * `NoSuchBucket`, whoever asks. An access change that completed before a call began is seen by it; a call that has
  * passed its check finishes (but see `uploadPartCopy`'s default). The function is pure and may be called repeatedly. A
  * write never lands in a bucket it was not checked against: a retry or a commit that finds another incarnation of the
  * bucket than the one checked calls `authorize` on that one, or fails `NoSuchBucket`. A call that cannot tell whether
  * an earlier attempt of its own committed never fails `AccessDenied`.
  *
  * A condition on a write (`precondition`) or a delete (`condition`) is honoured, never ignored: of concurrent
  * calls, none replaces or removes an object against its condition. A failed condition is judged on the current state,
  * never a stale one, and changes nothing. A call with a condition that cannot tell whether its own write or delete
  * happened fails with `InternalError` or `ServiceUnavailable`, never with the condition's error and never with
  * success; what it finds may settle its answer: the object a completion's parts produced (`CompleteUploadRequest`),
  * or, for a delete, that there is no object.
  *
  * Every method may be called concurrently from any thread. A backend owns its
  * `ExecutionContext` and must be strongly consistent: once a call's Future completes, every later call sees its
  * effect. Failures are `S3Error`s (`NoSuchBucket`, `NoSuchKey`, `NoSuchUpload`, ...); any other failure becomes
  * `InternalError`. Names reaching a backend are valid (the core checks bucket names and key lengths).
  */
trait StorageBackend:
  /** Fails `BucketAlreadyOwnedByYou` if `owner` already has it, `BucketAlreadyExists` if someone else does. A backend
    * that knows its accounts may refuse an `owner` it does not know with `AccessDenied`, or with `ServiceUnavailable`
    * once an attempt of the call may have created the bucket. The new bucket has no policy and a private ACL, a backend
    * that keeps the ownership setting gives it the request's, and one that keeps public access blocks gives it
    * `PublicAccessBlock.All`. A bucket that is there already is not changed, whatever the request asks for.
    */
  def createBucket(request: CreateBucketRequest): Future[BucketInfo]
  /** Fails `NoSuchBucket`, or `BucketNotEmpty` if it holds an object, or any version or delete marker; uploads in
    * progress are discarded with it.
    */
  def deleteBucket(request: DeleteBucketRequest): Future[Unit]
  def headBucket(request: HeadBucketRequest): Future[BucketInfo]
  /** The owner's buckets, ordered by name. */
  def listBuckets(request: ListBucketsRequest): Future[Vector[BucketInfo]]

  /** The bucket's CORS rules, `None` if it has none. A [[putBucketCors]] or [[deleteBucketCors]] that completed is seen
    * by every call that begins later, and the rules go with their bucket. The default, for a backend that keeps none,
    * checks the bucket through `headBucket` and answers `None`.
    */
  def getBucketCors(request: GetBucketCorsRequest)(using ExecutionContext): Future[Option[CorsConfiguration]] =
    headBucket(HeadBucketRequest(request.authorize, request.bucket)).map(_ => None)
  /** Replaces the bucket's CORS rules. The default refuses it, so backends need not implement it. */
  def putBucketCors(request: PutBucketCorsRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutBucketCors is not implemented"))
  /** Removes the bucket's CORS rules; it succeeds if there are none. The default refuses it. */
  def deleteBucketCors(request: DeleteBucketCorsRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("DeleteBucketCors is not implemented"))

  /** The bucket's lifecycle rules, `None` if it has none. A [[putBucketLifecycle]] or [[deleteBucketLifecycle]] that
    * completed is seen by every call that begins later, and the rules go with their bucket. The default, for a backend
    * that keeps none, checks the bucket through `headBucket` and answers `None`.
    */
  def getBucketLifecycle(request: GetBucketLifecycleRequest)(
    using ExecutionContext): Future[Option[LifecycleConfiguration]] =
    headBucket(HeadBucketRequest(request.authorize, request.bucket)).map(_ => None)
  /** Replaces the bucket's lifecycle rules. A backend that takes rules also carries them out, in the background, as
    * [[LifecycleConfiguration]] judges. Once this has completed, nothing more is deleted by the rules replaced. The
    * default refuses it, so backends need not implement it.
    */
  def putBucketLifecycle(request: PutBucketLifecycleRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutBucketLifecycleConfiguration is not implemented"))
  /** Removes the bucket's lifecycle rules, by which nothing more is deleted once this has completed; it succeeds if
    * there are none. The default refuses it.
    */
  def deleteBucketLifecycle(request: DeleteBucketLifecycleRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("DeleteBucketLifecycle is not implemented"))

  /** The bucket's versioning, `None` if it was never set. A [[putBucketVersioning]] that completed is seen by every
    * call that begins later, and the setting goes with its bucket. The default, for a backend that keeps no versions,
    * checks the bucket through `headBucket` and answers `None`.
    */
  def getBucketVersioning(request: GetBucketVersioningRequest)(
    using ExecutionContext): Future[Option[BucketVersioning]] =
    headBucket(HeadBucketRequest(request.authorize, request.bucket)).map(_ => None)
  /** Sets the bucket's versioning. A backend that keeps locks calls `ObjectLockRules.takesVersioning` on the bucket
    * that the write changes, and fails with its `Left`: at every attempt, so that no bucket has Object Lock without
    * keeping versions. The default refuses the call, so backends need not implement it.
    */
  def putBucketVersioning(request: PutBucketVersioningRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutBucketVersioning is not implemented"))

  /** The bucket's Object Lock settings, `None` if it has Object Lock off. A [[putObjectLockConfiguration]] that
    * completed is seen by every call that begins later, in the access it is checked on too, and the settings go with
    * their bucket. The default, for a backend that keeps no locks, checks the bucket through `headBucket` and answers
    * `None`.
    */
  def getObjectLockConfiguration(request: GetObjectLockConfigurationRequest)(
    using ExecutionContext): Future[Option[ObjectLockConfiguration]] =
    headBucket(HeadBucketRequest(request.authorize, request.bucket)).map(_ => None)
  /** Turns the bucket's Object Lock on, if it is off, and replaces its settings; nothing turns it off. Versions that
    * exist stay as they are. A backend calls `ObjectLockRules.takesConfiguration` on the versioning of the bucket that
    * the write changes, and fails with its `Left`: at every attempt, as [[putBucketVersioning]] does. The default
    * refuses the call, so backends need not implement it.
    */
  def putObjectLockConfiguration(request: PutObjectLockConfigurationRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutObjectLockConfiguration is not implemented"))

  /** The text of the bucket's policy, exactly as it was put, `None` if it has none. A [[putBucketPolicy]] or
    * [[deleteBucketPolicy]] that completed is seen by every call that begins later, in the access it is checked on too,
    * and the policy goes with its bucket. The default, for a backend that keeps none, checks the bucket through
    * `headBucket` and answers `None`.
    */
  def getBucketPolicy(request: GetBucketPolicyRequest)(using ExecutionContext): Future[Option[String]] =
    headBucket(HeadBucketRequest(request.authorize, request.bucket)).map(_ => None)
  /** Replaces the bucket's policy: its text, and with it, at once, the `publicRules` of the bucket's access. A backend
    * calls `Authorization.takesPolicy` on the access that the write replaces, and fails with its `Left`: at every
    * attempt, also where `authorize` need not be called again, so that no policy lands in a bucket whose block refuses
    * it by then. The default refuses the call, so backends need not implement it.
    */
  def putBucketPolicy(request: PutBucketPolicyRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutBucketPolicy is not implemented"))
  /** Removes the bucket's policy; it succeeds if there is none, and whatever the block says. The default refuses it. */
  def deleteBucketPolicy(request: DeleteBucketPolicyRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("DeleteBucketPolicy is not implemented"))

  /** The bucket's public access block, `None` if it has none. A [[putPublicAccessBlock]] or [[deletePublicAccessBlock]]
    * that completed is seen by every call that begins later, in the access it is checked on too. The default, for a
    * backend that keeps none, checks the bucket through `headBucket` and answers `None`.
    */
  def getPublicAccessBlock(request: GetPublicAccessBlockRequest)(
    using ExecutionContext): Future[Option[PublicAccessBlock]] =
    headBucket(HeadBucketRequest(request.authorize, request.bucket)).map(_ => None)
  /** Replaces the bucket's public access block. A policy the bucket has stays. The default refuses it. */
  def putPublicAccessBlock(request: PutPublicAccessBlockRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutPublicAccessBlock is not implemented"))
  /** Removes the bucket's public access block, so that nothing is blocked; it succeeds if there is none. The default
    * refuses it.
    */
  def deletePublicAccessBlock(request: DeletePublicAccessBlockRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("DeletePublicAccessBlock is not implemented"))

  /** The bucket's Object Ownership setting, `None` if it has none. A [[putBucketOwnership]] or
    * [[deleteBucketOwnership]] that completed is seen by every call that begins later, in the access it is checked on
    * too. The default, for a backend that keeps none, checks the bucket through `headBucket` and answers `None`.
    */
  def getBucketOwnership(request: GetBucketOwnershipRequest)(
    using ExecutionContext): Future[Option[ObjectOwnership]] =
    headBucket(HeadBucketRequest(request.authorize, request.bucket)).map(_ => None)
  /** Replaces the bucket's Object Ownership setting. A backend calls `Authorization.takesOwnership` on the access that
    * the write replaces, and fails with its `Left`: at every attempt, as [[putBucketPolicy]] does `takesPolicy`. The
    * default refuses the call.
    */
  def putBucketOwnership(request: PutBucketOwnershipRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutBucketOwnershipControls is not implemented"))
  /** Removes the bucket's Object Ownership setting, so that its ACLs are on; it succeeds if there is none. The default
    * refuses it.
    */
  def deleteBucketOwnership(request: DeleteBucketOwnershipRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("DeleteBucketOwnershipControls is not implemented"))
  /** Replaces the bucket's ACL, and with it, at once, the `acl` of the bucket's access. A backend calls
    * `Authorization.takesAcl` on the access that the write replaces, and fails with its `Left`: at every attempt, so
    * that no public ACL lands in a bucket whose ACLs are off or whose block refuses it by then. The default refuses
    * the call.
    */
  def putBucketAcl(request: PutBucketAclRequest): Future[Unit] =
    Future.failed(S3Error.NotImplemented("PutBucketAcl is not implemented"))

  def putObject(request: PutObjectRequest): Future[ObjectInfo]
  /** See `CopyObjectRequest`. The default refuses it, so backends need not implement it. */
  def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
    Future.failed(S3Error.NotImplemented("CopyObject is not implemented"))
  def getObject(request: GetObjectRequest): Future[ObjectData]
  def headObject(request: HeadObjectRequest): Future[ObjectInfo]
  /** See `PutObjectAclRequest`. It answers the id of the version changed, `None` in a bucket whose versioning was never
    * set. It fails `NoSuchBucket`, or as `GetObjectRequest` does for a key or version. The default refuses it, so
    * backends need not implement it.
    */
  def putObjectAcl(request: PutObjectAclRequest): Future[Option[String]] =
    Future.failed(S3Error.NotImplemented("PutObjectAcl is not implemented"))
  /** See `PutObjectTagsRequest`. It answers and fails as `putObjectAcl` does. The default refuses it, so backends need
    * not implement it.
    */
  def putObjectTags(request: PutObjectTagsRequest): Future[Option[String]] =
    Future.failed(S3Error.NotImplemented("Changing an object's tags is not implemented"))
  /** See `PutObjectRetentionRequest`. It answers and fails as `putObjectAcl` does, or by the rules of Object Lock. The
    * default refuses it, so backends need not implement it.
    */
  def putObjectRetention(request: PutObjectRetentionRequest): Future[Option[String]] =
    Future.failed(S3Error.NotImplemented("PutObjectRetention is not implemented"))
  /** See `PutObjectLegalHoldRequest`. It answers and fails as `putObjectAcl` does. The default refuses it, so backends
    * need not implement it.
    */
  def putObjectLegalHold(request: PutObjectLegalHoldRequest): Future[Option[String]] =
    Future.failed(S3Error.NotImplemented("PutObjectLegalHold is not implemented"))
  /** See `ListObjectPartsRequest`. It fails `NoSuchBucket`, or as `GetObjectRequest` does for a key or version. The
    * core calls it only when a client asks
    * for an object's parts. The default refuses it, so backends need not implement it.
    */
  def listObjectParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult] =
    Future.failed(S3Error.NotImplemented("Listing an object's parts is not implemented"))
  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult]
  /** One result per identifier, in order, each paired with the identifier sent; a repeated key gets one result per
    * mention. An identifier that `authorize` refuses, or else whose condition fails, or else which names a version that
    * its lock protects (`AccessDenied`), has that error as its result and leaves the others unaffected. A missing
    * bucket fails the whole call with `NoSuchBucket`. Each identifier is a `DeleteObjectRequest`'s key, `versionId` and
    * `condition`, its result what that would answer, an id that is not one included. A backend that keeps no
    * versions refuses any identifier with a `versionId` by failing the whole call with `NotImplemented`, before
    * deleting anything.
    */
  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]]
  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult]
  /** See `ListObjectVersionsRequest`. A bucket whose versioning was never set lists its objects, each the latest, with
    * the id `null`. The default refuses it, so backends need not implement it.
    */
  def listObjectVersions(request: ListObjectVersionsRequest): Future[ListObjectVersionsResult] =
    Future.failed(S3Error.NotImplemented("ListObjectVersions is not implemented"))

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo]
  def uploadPart(request: UploadPartRequest): Future[PartInfo]
  /** See `UploadPartCopyRequest`. The default streams the source from `getObject` into `uploadPart`, computing its
    * digests on the way, so a part copied is stored as a part uploaded. A source that fails under the copy fails the
    * part. It checks the target twice, in `listParts` before the source is read and again in `uploadPart`, so a grant
    * revoked in between refuses the copy, with nothing written: the one call that may fail after passing its check.
    * A backend may override it.
    */
  def uploadPartCopy(request: UploadPartCopyRequest)(using ExecutionContext): Future[PartInfo] =
    import request.{authorize, authorizeSource, bucket, key, uploadId, partNumber, source}
    for
      // Checks the target, so that a requester refused there learns nothing of the source.
      upload <- listParts(ListPartsRequest(authorize, bucket, key, uploadId, maxParts = 0)).map(_.upload)
      data <- getObject(GetObjectRequest(authorizeSource, source.bucket, source.key, request.select, source.versionId))
      // The upload's own algorithm counts as asked for: `Multipart.partChecksum` refuses a default in its place.
      body = DigestStream(data.body, None, Some(upload.checksumAlgorithm.getOrElse(ChecksumAlgorithm.CRC64NVME)), None,
        defaulted = upload.checksumAlgorithm.isEmpty)
      length = data.range.fold(data.info.size)(_.length)
      // An `uploadPart` that fails cancels its body; one that throws may not have.
      part <-
        try uploadPart(UploadPartRequest(authorize, bucket, key, uploadId, partNumber, length, body, body.digests))
        catch
          case NonFatal(e) =>
            body.cancel()
            Future.failed(e)
    yield part
  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo]
  def abortMultipartUpload(request: AbortUploadRequest): Future[Unit]
  def listParts(request: ListPartsRequest): Future[ListPartsResult]
  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult]
