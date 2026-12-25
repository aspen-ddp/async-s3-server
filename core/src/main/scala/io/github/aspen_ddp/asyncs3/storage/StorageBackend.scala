package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.concurrent.Future

/** A bucket as the backend records it. `owner` is the creator's access key id (Phase 1's only identity).
  * `created` is kept to the millisecond (all S3 shows of it), so a backend may store epoch milliseconds.
  */
final case class BucketInfo(name: String, owner: String, created: Instant)

final case class CreateBucketRequest(name: String, owner: String)

final case class DeleteBucketRequest(name: String)

final case class HeadBucketRequest(name: String)

/** All of `owner`'s buckets (pagination is a later addition). */
final case class ListBucketsRequest(owner: String)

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
  * `lastModified` is kept to the millisecond. `partsCount` is set for multipart objects. `versionId` is `None`
  * until versioning (Phase 3).
  */
final case class ObjectInfo(
  key: String,
  size: Long,
  etag: String,
  lastModified: Instant,
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksum: Option[Checksum] = None,
  partsCount: Option[Int] = None,
  versionId: Option[String] = None)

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

/** A condition on the object a write replaces (`StorageBackend` says when it is judged). */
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

/** The conditions of a delete on the object it removes; all those set must hold. `etag` has no quotes, and `"*"`
  * is any object. `lastModified` compares with the object's at whole seconds, as `Last-Modified` shows it.
  */
final case class DeleteCondition(
  etag: Option[String] = None,
  lastModified: Option[Instant] = None,
  size: Option[Long] = None):

  /** Whether `existing` may be deleted; else `PreconditionFailed` naming the first condition that does not hold, in
    * the order ETag, time, size. A delete of a missing object is not checked: it succeeds.
    */
  def check(existing: ObjectInfo): Either[S3Error, Unit] =
    def seconds(t: Instant): Instant = t.truncatedTo(ChronoUnit.SECONDS)
    if etag.exists(e => e != "*" && e != existing.etag) then Left(S3Error.PreconditionFailed("If-Match"))
    else if lastModified.exists(seconds(_) != seconds(existing.lastModified)) then
      Left(S3Error.PreconditionFailed("x-amz-if-match-last-modified-time"))
    else if size.exists(_ != existing.size) then Left(S3Error.PreconditionFailed("x-amz-if-match-size"))
    else Right(())

/** The object a copy reads from. */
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
  */
final case class PutObjectRequest(
  bucket: String,
  key: String,
  length: Long,
  body: ByteStream,
  digests: Future[BodyDigests],
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  precondition: Option[WritePrecondition] = None)

/** A CopyObject: `key` of `bucket` becomes a copy of `source`, replacing any object there. There is no body; the
  * backend copies, ideally without moving data, and whatever later happens to the source or the copy leaves the
  * other as it was.
  *
  * The copy has the source's content, size, ETag, checksum, parts count and part boundaries, so `partNumber` reads
  * work on a copy of a multipart object as on the source. Its owner is `owner`, its last-modified the time of the
  * copy, and its metadata `metadata` (`x-amz-metadata-directive: REPLACE`) or, with `None` (`COPY`), the source's.
  * The source may be in another bucket, or be `key` itself (the core refuses that without new metadata).
  *
  * `selectSource` judges the source (the `x-amz-copy-source-if-*` conditions and what else depends on the source):
  * it sees the info of exactly what is then copied, from one snapshot, and its `Left` fails the call. A backend that
  * retries may call it again, on the source as it then is. `precondition` is on the object replaced, as for
  * `PutObjectRequest`. A missing source is `NoSuchBucket` or `NoSuchKey`, a missing target bucket `NoSuchBucket`; a
  * call that fails for any of these changes nothing.
  */
final case class CopyObjectRequest(
  bucket: String,
  key: String,
  source: CopySource,
  owner: String,
  metadata: Option[ObjectMetadata] = None,
  selectSource: ObjectInfo => Either[S3Error, Unit] = _ => Right(()),
  precondition: Option[WritePrecondition] = None)

/** A GetObject. `select` sees the object's metadata (from the same snapshot as the bytes) and decides: `Left` to
  * fail (precondition, `304`, `InvalidRange`), `Right(range)` to serve that range or, with `None`, all of it. A
  * range not within the object (`0 <= first <= last < size`) fails `InvalidRange` rather than serving a short body.
  * With `partNumber` (the core never sends a range with it), `select` decides the conditions only, then the backend
  * serves that part: of a multipart object, the part's bytes as `range`; of any other object, part 1 is the whole
  * object (`range = None`). A part past the count → `InvalidPart`; a zero-length part → `InvalidRange` (no
  * `ByteRange` is empty).
  */
final case class GetObjectRequest(
  bucket: String,
  key: String,
  select: ObjectInfo => Either[S3Error, Option[ByteRange]] = _ => Right(None),
  versionId: Option[String] = None,
  partNumber: Option[Int] = None)

final case class HeadObjectRequest(bucket: String, key: String, versionId: Option[String] = None)

/** A DeleteObject. It succeeds when there is no object, whatever its `condition`. With one, an object is removed
  * only if `DeleteCondition.check` passes on it at the moment it is removed; otherwise the call fails with the
  * check's error and the object stays.
  */
final case class DeleteObjectRequest(bucket: String, key: String, versionId: Option[String] = None,
  condition: Option[DeleteCondition] = None)

/** What a delete did. Phase 1: always the defaults (S3 answers a delete of a missing key with success). */
final case class DeleteResult(versionId: Option[String] = None, deleteMarker: Boolean = false)

/** One object of a DeleteObjects; `condition` as in `DeleteObjectRequest`, for this mention of `key` only. */
final case class ObjectIdentifier(key: String, versionId: Option[String] = None,
  condition: Option[DeleteCondition] = None)

final case class DeleteObjectsRequest(bucket: String, objects: Vector[ObjectIdentifier])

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

final case class UploadInfo(
  key: String,
  uploadId: String,
  initiated: Instant,
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksumAlgorithm: Option[ChecksumAlgorithm] = None,
  checksumType: Option[ChecksumType] = None)

/** `checksumType` is `x-amz-checksum-type` (`FULL_OBJECT` or `COMPOSITE`), with `checksumAlgorithm`. */
final case class CreateUploadRequest(
  bucket: String,
  key: String,
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksumAlgorithm: Option[ChecksumAlgorithm] = None,
  checksumType: Option[ChecksumType] = None)

/** An UploadPart: the body and digests follow `PutObjectRequest`'s contract. The backend checks that the upload
  * exists (`NoSuchUpload`, also for an upload of another key) before reading the body, and again when it commits
  * (the upload may have been completed or aborted meanwhile). The part's checksum is checked with
  * `Multipart.partChecksum`. A part number already uploaded is replaced. `partNumber` is 1 to 10000 (checked by
  * the core).
  */
final case class UploadPartRequest(
  bucket: String,
  key: String,
  uploadId: String,
  partNumber: Int,
  length: Long,
  body: ByteStream,
  digests: Future[BodyDigests])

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
  bucket: String,
  key: String,
  uploadId: String,
  parts: Vector[CompletedPart],
  precondition: Option[WritePrecondition] = None,
  checksum: Option[Checksum] = None,
  objectSize: Option[Long] = None,
  checksumType: Option[ChecksumType] = None)

/** Discards the upload and its parts; `NoSuchUpload` if there is none. */
final case class AbortUploadRequest(bucket: String, key: String, uploadId: String)

final case class ListPartsRequest(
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
  /** Fails `BucketAlreadyOwnedByYou` if `owner` already has it, `BucketAlreadyExists` if someone else does. */
  def createBucket(request: CreateBucketRequest): Future[BucketInfo]
  /** Fails `NoSuchBucket`, or `BucketNotEmpty` if it holds an object; uploads in progress are discarded with it. */
  def deleteBucket(request: DeleteBucketRequest): Future[Unit]
  def headBucket(request: HeadBucketRequest): Future[BucketInfo]
  /** The owner's buckets, ordered by name. */
  def listBuckets(request: ListBucketsRequest): Future[Vector[BucketInfo]]

  def putObject(request: PutObjectRequest): Future[ObjectInfo]
  /** See `CopyObjectRequest`. The default refuses it, so backends need not implement it. */
  def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
    Future.failed(S3Error.NotImplemented("CopyObject is not implemented"))
  def getObject(request: GetObjectRequest): Future[ObjectData]
  def headObject(request: HeadObjectRequest): Future[ObjectInfo]
  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult]
  /** One result per identifier, in order, each paired with the identifier sent; a repeated key gets one result per
    * mention. An identifier whose condition fails has that error as its result and leaves the others unaffected. A
    * missing bucket fails the whole call with `NoSuchBucket`. A Phase 1 backend refuses any identifier with a
    * `versionId` by failing the whole call with `NotImplemented`, before deleting anything.
    */
  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]]
  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult]

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo]
  def uploadPart(request: UploadPartRequest): Future[PartInfo]
  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo]
  def abortMultipartUpload(request: AbortUploadRequest): Future[Unit]
  def listParts(request: ListPartsRequest): Future[ListPartsResult]
  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult]
