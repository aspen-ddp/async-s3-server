package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Error}
import java.nio.ByteBuffer
import java.time.{Clock, Instant}
import java.time.temporal.ChronoUnit
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

/** A [[StorageBackend]] that keeps everything in memory, for tests and the standalone server. One lock guards all
  * state, so every operation is atomic and strongly consistent. Operations run on the given `ExecutionContext`,
  * never on the caller's thread (which may be a network event loop). An object's bytes are an immutable vector of
  * chunks: a GET captures it under the lock and serves read-only views of it afterwards, so a later overwrite never
  * changes what a GET already answered streams. It keeps the versions of objects, and their locks, which it judges by
  * `clock`.
  */
final class InMemoryBackend(clock: Clock = Clock.systemUTC())(using ExecutionContext) extends StorageBackend:
  import S3Error.*

  /** `info` is without the `expiration`, which only the rules in force can tell, and without the `versionId`, which
    * its version has. `partSizes` and `partChecksums`: a
    * multipart object's parts, in order; empty for a PUT object.
    */
  private final case class StoredObject(info: ObjectInfo, chunks: Vector[Array[Byte]],
    partSizes: Vector[Long] = Vector.empty, partChecksums: Vector[Option[Checksum]] = Vector.empty)

  private final class Upload(val info: UploadInfo):
    val parts = mutable.TreeMap.empty[Int, (PartInfo, Vector[Array[Byte]])]

  private final class BucketState(val info: BucketInfo, initialOwnership: ObjectOwnership, locking: Boolean):
    val versions = InMemoryVersions[StoredObject]()
    val uploads = mutable.HashMap.empty[String, Upload]
    var grants = Map.empty[AccountId, Set[Permission]]
    var cors = Option.empty[CorsConfiguration]
    var lifecycle = Option.empty[LifecycleConfiguration]
    var versioning = Option.when(locking)(BucketVersioning.Enabled)
    /** `None` while Object Lock is off. Where it is on, `versioning` is `Enabled`, so no write destroys a version */
    var objectLock = Option.when(locking)(ObjectLockConfiguration())
    var policy = Option.empty[BucketPolicy]
    var block = Option(PublicAccessBlock.All)
    var acl = CannedAcl.Private
    var ownership = Option(initialOwnership)
    def access: BucketAccess =
      BucketAccess(info.owner, grants, policy.fold(PublicRules.None)(_.rules), block, acl, ownership,
        objectLock.isDefined)

    /** The id `id` of a version of this bucket as it is shown: not at all while versioning was never set */
    def shown(id: String): Option[String] = versioning.map(_ => id)

    /** `info`, one of this bucket's current objects, with its expiration by the rules in force. */
    def expiring(info: ObjectInfo): ObjectInfo =
      info.copy(expiration = lifecycle.flatMap(_.expirationOf(info.key, info.size, info.tags, info.lastModified)))

  private var uploadCount = 0L

  private val buckets = mutable.TreeMap.empty[String, BucketState]

  private def locked[T](f: => T): Future[T] = Future(synchronized(f))

  private def bucket(name: String): BucketState = buckets.getOrElse(name, throw NoSuchBucket(name))

  /** The bucket `name`, if `authorize` allows its use: how every operation but a commit finds its bucket. */
  private def authorized(name: String, authorize: Authorize): BucketState =
    val b = bucket(name)
    orThrow(authorize(b.access))
    b

  /** The bucket `name` as a write that has read its body commits to it: authorized again only if it is no longer
    * `checked`, the one the write was authorized for before it read the body.
    */
  private def stillAuthorized(name: String, authorize: Authorize, checked: BucketState): BucketState =
    val b = bucket(name)
    if b ne checked then orThrow(authorize(b.access))
    b

  /** Replaces the rights of the accounts that do not own `bucket`; `NoSuchBucket` if it is missing. Calls that start
    * once this has completed see the change.
    */
  def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]): Future[Unit] = locked:
    this.bucket(bucket).grants = grants

  def createBucket(request: CreateBucketRequest): Future[BucketInfo] = locked:
    val CreateBucketRequest(name, owner, ownership, objectLock) = request
    buckets.get(name) match
      case Some(b) if b.info.owner == owner => throw BucketAlreadyOwnedByYou(name)
      case Some(_) => throw BucketAlreadyExists(name)
      case None =>
        val info = BucketInfo(name, owner, clock.instant().truncatedTo(ChronoUnit.MILLIS))
        buckets(name) = BucketState(info, ownership, objectLock)
        info

  def deleteBucket(request: DeleteBucketRequest): Future[Unit] = locked:
    if !authorized(request.name, request.authorize).versions.isEmpty then throw BucketNotEmpty(request.name)
    buckets.remove(request.name)
    ()

  def headBucket(request: HeadBucketRequest): Future[BucketInfo] = locked:
    authorized(request.name, request.authorize).info

  def listBuckets(request: ListBucketsRequest): Future[Vector[BucketInfo]] = locked:
    buckets.valuesIterator.map(_.info).filter(_.owner == request.owner).toVector

  override def getBucketCors(request: GetBucketCorsRequest)(using ExecutionContext): Future[Option[CorsConfiguration]] =
    locked(authorized(request.bucket, request.authorize).cors)

  override def putBucketCors(request: PutBucketCorsRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).cors = Some(request.configuration)

  override def deleteBucketCors(request: DeleteBucketCorsRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).cors = None

  override def getBucketLifecycle(request: GetBucketLifecycleRequest)(
    using ExecutionContext): Future[Option[LifecycleConfiguration]] =
    locked(authorized(request.bucket, request.authorize).lifecycle)

  override def putBucketLifecycle(request: PutBucketLifecycleRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).lifecycle = Some(request.configuration)

  override def deleteBucketLifecycle(request: DeleteBucketLifecycleRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).lifecycle = None

  override def getBucketVersioning(request: GetBucketVersioningRequest)(
    using ExecutionContext): Future[Option[BucketVersioning]] =
    locked(authorized(request.bucket, request.authorize).versioning)

  override def putBucketVersioning(request: PutBucketVersioningRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    orThrow(ObjectLockRules.takesVersioning(b.objectLock.isDefined, request.versioning))
    b.versioning = Some(request.versioning)

  override def getObjectLockConfiguration(request: GetObjectLockConfigurationRequest)(
    using ExecutionContext): Future[Option[ObjectLockConfiguration]] =
    locked(authorized(request.bucket, request.authorize).objectLock)

  override def putObjectLockConfiguration(request: PutObjectLockConfigurationRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    orThrow(ObjectLockRules.takesConfiguration(b.versioning))
    b.objectLock = Some(request.configuration)

  /** One run over every bucket: removes the noncurrent versions, objects and delete markers that have expired, and
    * aborts what is to be aborted, as of `now`. A version that its lock protects stays, by the backend's clock and not
    * by `now`. An expired current object is deleted as by a DELETE without a version id, so a bucket whose versioning
    * was ever set keeps it under a delete marker.
    */
  def runLifecycle(now: Instant, day: FiniteDuration = 1.day): Unit = synchronized:
    for b <- buckets.valuesIterator; rules <- b.lifecycle do
      val keys = b.versions.iteratorFrom("").map(_._1).toVector
      keys.foreach(expire(b, rules, _, now, day))
      b.uploads.filterInPlace((_, up) => !passed(rules.abortOf(up.info.key, up.info.initiated, day), now))

  private def passed(expiration: Option[ObjectExpiration], now: Instant): Boolean =
    expiration.exists(!_.at.isAfter(now))

  /** What `rules` expire of the versions of `key` as of `now`. The noncurrent ones first, each counting those newer as
    * they were before any was removed; then the current one, so that a marker whose last older version has just been
    * removed goes too. What the current one's expiry archives is noncurrent only from now on, and waits for a later
    * run.
    */
  private def expire(b: BucketState, rules: LifecycleConfiguration, key: String, now: Instant,
    day: FiniteDuration): Unit =
    def versions = b.versions.iteratorFrom(key).next()._2
    for
      (v, newer) <- versions.tail.zipWithIndex
      since <- v.noncurrentSince
      content = v.content.map(o => (o.info.size, o.info.tags))
      if !v.content.exists(o => ObjectLockRules.protects(o.info.lock, clock.instant(), bypass = false))
      if passed(rules.noncurrentExpirationOf(key, content, Instant.ofEpochMilli(since), newer, day), now)
    do b.versions.remove(key, v.id)
    val remaining = versions
    val current = remaining.head
    current.content match
      case Some(o) =>
        if passed(rules.expirationOf(key, o.info.size, o.info.tags, o.info.lastModified, day), now) then
          orThrow(delete(b, key, None, None, bypass = false))
      case None =>
        val marked = Instant.ofEpochMilli(current.millis)
        if remaining.sizeIs == 1 && passed(rules.markerExpirationOf(key, marked, day), now) then
          b.versions.remove(key, current.id)

  override def getBucketPolicy(request: GetBucketPolicyRequest)(using ExecutionContext): Future[Option[String]] =
    locked(authorized(request.bucket, request.authorize).policy.map(_.text))

  override def putBucketPolicy(request: PutBucketPolicyRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    orThrow(Authorization.takesPolicy(b.access))
    b.policy = Some(request.policy)

  override def deleteBucketPolicy(request: DeleteBucketPolicyRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).policy = None

  override def getPublicAccessBlock(request: GetPublicAccessBlockRequest)(
    using ExecutionContext): Future[Option[PublicAccessBlock]] =
    locked(authorized(request.bucket, request.authorize).block)

  override def putPublicAccessBlock(request: PutPublicAccessBlockRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).block = Some(request.block)

  override def deletePublicAccessBlock(request: DeletePublicAccessBlockRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).block = None

  override def getBucketOwnership(request: GetBucketOwnershipRequest)(
    using ExecutionContext): Future[Option[ObjectOwnership]] =
    locked(authorized(request.bucket, request.authorize).ownership)

  override def putBucketOwnership(request: PutBucketOwnershipRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    orThrow(Authorization.takesOwnership(b.access, request.ownership))
    b.ownership = Some(request.ownership)

  override def deleteBucketOwnership(request: DeleteBucketOwnershipRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).ownership = None

  override def putBucketAcl(request: PutBucketAclRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    orThrow(Authorization.takesAcl(b.access, request.acl))
    b.acl = request.acl

  override def putObjectAcl(request: PutObjectAclRequest): Future[Option[String]] = locked:
    val b = authorized(request.bucket, request.authorize)
    change(b, request.key, request.versionId): info =>
      Right(info.copy(acl = info.acl.copy(canned = request.acl)))

  override def putObjectTags(request: PutObjectTagsRequest): Future[Option[String]] = locked:
    val b = authorized(request.bucket, request.authorize)
    change(b, request.key, request.versionId)(info => Right(info.copy(tags = request.tags)))

  override def putObjectRetention(request: PutObjectRetentionRequest): Future[Option[String]] = locked:
    val b = authorized(request.bucket, request.authorize)
    change(b, request.key, request.versionId): info =>
      val bypass = request.bypassGovernance(b.access)
      ObjectLockRules.takesRetention(info.lock.retention, request.retention, clock.instant(), bypass).map: _ =>
        info.copy(lock = info.lock.copy(retention = Some(request.retention)))

  override def putObjectLegalHold(request: PutObjectLegalHoldRequest): Future[Option[String]] = locked:
    val b = authorized(request.bucket, request.authorize)
    change(b, request.key, request.versionId): info =>
      Right(info.copy(lock = info.lock.copy(hold = Some(request.hold))))

  /** Changes the info of a version where it is, unless `f` refuses it, and answers its id as shown */
  private def change(b: BucketState, key: String, versionId: Option[String])(
    f: ObjectInfo => Either[S3Error, ObjectInfo]): Option[String] =
    val (id, obj) = stored(b, key, versionId)
    b.versions.replace(key, id, obj.copy(info = orThrow(f(obj.info))))
    b.shown(id)

  private def checkPrecondition(b: BucketState, key: String, precondition: Option[WritePrecondition]): Unit =
    precondition.foreach(p => orThrow(p.check(key, currentInfo(b, key))))

  /** The current object's info; a delete marker is no object */
  private def currentInfo(b: BucketState, key: String): Option[ObjectInfo] =
    b.versions.current(key).flatMap(_.content).map(_.info)

  private def invalidId(id: String): Option[S3Error] =
    Option.unless(id == VersionIds.Null || id.matches("[0-9a-f]{32}"))(
      InvalidArgument("Invalid version id specified", Some("versionId" -> id)))

  /** The object that is the current version of `key`, or the version `versionId` names, with that version's id; fails
    * as a read of it does.
    */
  private def stored(b: BucketState, key: String, versionId: Option[String] = None): (String, StoredObject) =
    versionId match
      case None =>
        val v = b.versions.current(key).getOrElse(throw NoSuchKey(key))
        v.id -> v.content.getOrElse(throw NoSuchKey(key, marker = Some(v.id)))
      case Some(id) =>
        invalidId(id).foreach(e => throw e)
        val v = b.versions.find(key, id).getOrElse(throw NoSuchVersion(key, id))
        v.id -> v.content.getOrElse(throw DeleteMarkerRead(id, Instant.ofEpochMilli(v.millis)))

  /** What a read of the object shows: with its version id, and its expiration if it is the current version */
  private def read(b: BucketState, key: String, versionId: Option[String]): (StoredObject, ObjectInfo) =
    val (id, obj) = stored(b, key, versionId)
    val info = obj.info.copy(versionId = b.shown(id))
    obj -> (if b.versions.current(key).exists(_.id == id) then b.expiring(info) else info)

  /** Makes `obj` the current version of its key, and answers it as written */
  private def write(b: BucketState, obj: StoredObject): ObjectInfo =
    val info = obj.info
    val v = b.versions.write(info.key, Some(obj), info.owner, info.lastModified.toEpochMilli, b.versioning)
    b.expiring(info.copy(versionId = b.shown(v.id)))

  /** A DeleteObject of `key`, or of its version `versionId`, if `condition` allows it on the object there, and then, of
    * the version named, its lock, governance being bypassed or not
    */
  private def delete(b: BucketState, key: String, versionId: Option[String], condition: Option[DeleteCondition],
    bypass: Boolean): Either[S3Error, DeleteResult] =
    versionId.flatMap(invalidId).toLeft(()).flatMap: _ =>
      val named = versionId.fold(b.versions.current(key))(b.versions.find(key, _))
      val existing = named.flatMap(_.content)
      // A marker named by its id is removed whatever the condition
      val overMarker = versionId.isEmpty && named.isDefined && existing.isEmpty
      val checked = condition.fold(Right(())): c =>
        if overMarker then Left(c.overDeleteMarker) else existing.fold(Right(()))(o => c.check(o.info))
      val kept = versionId.isDefined &&
        existing.exists(o => ObjectLockRules.protects(o.info.lock, clock.instant(), bypass))
      checked.flatMap(_ => Either.cond(!kept, (), ObjectLockRules.refusal)).map: _ =>
        versionId match
          case Some(id) =>
            b.versions.remove(key, id).fold(DeleteResult())(v => DeleteResult(b.shown(v.id), v.content.isEmpty))
          case None if b.versioning.isEmpty =>
            b.versions.remove(key, VersionIds.Null)
            DeleteResult()
          case None if condition.isDefined && existing.isEmpty => DeleteResult()
          case None =>
            val marker = b.versions.write(key, None, b.info.owner, now().toEpochMilli, b.versioning)
            DeleteResult(Some(marker.id), deleteMarker = true)

  def putObject(request: PutObjectRequest): Future[ObjectInfo] =
    val checked = locked:
      val b = authorized(request.bucket, request.authorize)
      checkPrecondition(b, request.key, request.precondition)
      b
    checked
      .recoverWith:
        case e =>
          request.body.cancel()
          Future.failed(e)
      .flatMap(b => readChunks(request.body, Vector.empty).map(chunks => (b, chunks)))
      .flatMap((b, chunks) => request.digests.map(d => (b, chunks, d)))
      .flatMap: (b, chunks, digests) =>
        locked(commit(request, b, chunks, digests))

  private def commit(request: PutObjectRequest, checked: BucketState, chunks: Vector[Array[Byte]],
    digests: BodyDigests): ObjectInfo =
    if digests.length != request.length || chunks.iterator.map(_.length.toLong).sum != request.length then
      throw IncompleteBody()
    val b = stillAuthorized(request.bucket, request.authorize, checked)
    checkPrecondition(b, request.key, request.precondition)
    val written = now()
    val info = ObjectInfo(
      key = request.key,
      size = request.length,
      etag = digests.md5Hex,
      lastModified = written,
      owner = request.owner,
      metadata = request.metadata,
      checksum = digests.checksum.map((alg, d) => Checksum(alg, alg.encode(d))),
      acl = request.acl,
      tags = request.tags,
      lock = ObjectLockRules.onWrite(request.lock, b.objectLock, written))
    write(b, StoredObject(info, chunks))

  /** The copy shares the source's bytes and part table: nothing that stores an object changes either. */
  override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] = locked:
    // Both buckets first: who is refused either learns nothing of the source or of the object replaced.
    val b = authorized(request.bucket, request.authorize)
    val from = authorized(request.source.bucket, request.authorizeSource)
    val (source, seen) = read(from, request.source.key, request.source.versionId)
    orThrow(request.selectSource(seen))
    checkPrecondition(b, request.key, request.precondition)
    val written = now()
    val info = source.info.copy(key = request.key, lastModified = written, owner = request.owner,
      metadata = request.metadata.getOrElse(source.info.metadata), acl = request.acl,
      tags = request.tags.getOrElse(source.info.tags),
      lock = ObjectLockRules.onWrite(request.lock, b.objectLock, written))
    write(b, source.copy(info = info))

  /** Reads `body` to its end, copying each buffer, so the stored bytes belong to the backend alone. */
  private def readChunks(body: ByteStream, acc: Vector[Array[Byte]]): Future[Vector[Array[Byte]]] =
    body.read().flatMap:
      case None => Future.successful(acc)
      case Some(buf) =>
        val bytes = new Array[Byte](buf.remaining())
        buf.get(bytes)
        readChunks(body, acc :+ bytes)

  def getObject(request: GetObjectRequest): Future[ObjectData] = locked:
    val b = authorized(request.bucket, request.authorize)
    val (obj, info) = read(b, request.key, request.versionId)
    request.select(info) match
      case Left(error) => throw error
      case Right(Some(r)) if r.first < 0 || r.first > r.last || r.last >= obj.info.size =>
        throw InvalidRange(s"bytes=${r.first}-${r.last}", obj.info.size)
      case Right(range) =>
        request.partNumber match
          case None =>
            val (first, last) = range.fold((0L, obj.info.size - 1))(r => (r.first, r.last))
            ObjectData(info, range, ChunkStream(obj.chunks, first, last))
          case Some(n) =>
            val size = obj.info.size
            if obj.partSizes.isEmpty then
              // An object that was not uploaded in parts is its own part 1.
              if n != 1 then throw InvalidPart()
              ObjectData(info, None, ChunkStream(obj.chunks, 0, size - 1))
            else
              if n < 1 || n > obj.partSizes.size then throw InvalidPart()
              val first = obj.partSizes.take(n - 1).sum
              val length = obj.partSizes(n - 1)
              if length == 0 then throw InvalidRange(s"partNumber=$n", size)
              val part = ByteRange(first, first + length - 1)
              ObjectData(info, Some(part), ChunkStream(obj.chunks, part.first, part.last),
                obj.partChecksums.lift(n - 1).flatten)

  def headObject(request: HeadObjectRequest): Future[ObjectInfo] = locked:
    read(authorized(request.bucket, request.authorize), request.key, request.versionId)._2

  override def listObjectParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult] = locked:
    val (obj, info) = read(authorized(request.bucket, request.authorize), request.key, request.versionId)
    orThrow(request.select(info))
    val parts = obj.partSizes.zip(obj.partChecksums).zipWithIndex.map:
      case ((size, checksum), i) => ObjectPart(i + 1, size, checksum)
    val following = parts.drop(request.afterPart)
    val page = following.take(request.maxParts)
    ListObjectPartsResult(info, page, truncated = request.maxParts > 0 && following.size > page.size)

  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] = locked:
    val b = authorized(request.bucket, request.authorize)
    orThrow(delete(b, request.key, request.versionId, request.condition, request.bypassGovernance(b.access)))

  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    locked:
      val b = bucket(request.bucket)
      val bypass = request.bypassGovernance(b.access)
      request.objects.map: id =>
        id -> request.authorize(id)(b.access).flatMap(_ => delete(b, id.key, id.versionId, id.condition, bypass))

  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] = locked:
    val ListObjectsRequest(authorize, name, prefix, delimiter, after, maxKeys) = request
    val versions = authorized(name, authorize).versions
    val entries = versions.iteratorFrom(Listing.start(prefix, after))
      .flatMap((k, of) => of.head.content.map(o => k -> o.info))
    val page = Listing.page(entries, prefix, delimiter, after, maxKeys)
    ListObjectsResult(page.entries, page.commonPrefixes, page.truncated, page.nextAfter)

  override def listObjectVersions(request: ListObjectVersionsRequest): Future[ListObjectVersionsResult] = locked:
    val ListObjectVersionsRequest(authorize, name, prefix, delimiter, afterKey, afterVersionId, maxKeys) = request
    val b = authorized(name, authorize)
    afterVersionId.flatMap(invalidId).foreach(e => throw e)
    // Past (afterKey, afterVersionId) when both are given; else past every version of afterKey (Listing's `after`).
    val within = afterKey.zip(afterVersionId)
    val entries = b.versions.iteratorFrom(Listing.start(prefix, afterKey)).flatMap: (key, versions) =>
      val following = within match
        case Some((`key`, id)) => b.versions.olderThan(versions, id)
        case _ => versions
      following.map(v => key -> listed(b, key, v, isLatest = v.id == versions.head.id))
    val after = if within.isDefined then None else afterKey
    val page = Listing.page(entries, prefix, delimiter, after, maxKeys)
    val lastId = if !page.truncated then None
      else
        page.items.lastOption.collect:
          case Listed.Entry(_, ListedVersion.Object(info, _)) => info.versionId.get
          case Listed.Entry(_, marker: ListedVersion.Marker) => marker.versionId
    ListObjectVersionsResult(page.entries, page.commonPrefixes, page.truncated, page.nextAfter, lastId)

  private def listed(b: BucketState, key: String, version: b.versions.Version, isLatest: Boolean): ListedVersion =
    version.content match
      case Some(o) => ListedVersion.Object(o.info.copy(versionId = Some(version.id)), isLatest)
      case None =>
        ListedVersion.Marker(key, version.id, Instant.ofEpochMilli(version.millis), version.owner, isLatest)

  private def now(): Instant = clock.instant().truncatedTo(ChronoUnit.MILLIS)

  /** The upload `uploadId` of `key`, or `NoSuchUpload` (also when the id names an upload of another key). */
  private def upload(b: BucketState, key: String, uploadId: String): Upload =
    b.uploads.get(uploadId).filter(_.info.key == key).getOrElse(throw NoSuchUpload(uploadId))

  private def orThrow[T](result: Either[S3Error, T]): T = result.fold(e => throw e, identity)

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo] = locked:
    val b = authorized(request.bucket, request.authorize)
    uploadCount += 1
    // A counter first, so ids sort by creation; then randomness, so ids are not guessable from one another.
    val id = f"$uploadCount%016x${java.util.concurrent.ThreadLocalRandom.current().nextLong()}%016x"
    val info = UploadInfo(request.key, id, now(), request.owner, request.metadata, request.checksumAlgorithm,
      request.checksumType, request.acl, request.tags, request.lock)
    b.uploads(id) = Upload(info)
    info

  def uploadPart(request: UploadPartRequest): Future[PartInfo] =
    val checked = locked:
      val b = authorized(request.bucket, request.authorize)
      upload(b, request.key, request.uploadId)
      b
    checked
      .recoverWith:
        case e =>
          request.body.cancel()
          Future.failed(e)
      .flatMap(b => readChunks(request.body, Vector.empty).map(chunks => (b, chunks)))
      .flatMap((b, chunks) => request.digests.map(d => (b, chunks, d)))
      .flatMap: (b, chunks, digests) =>
        locked:
          if digests.length != request.length || chunks.iterator.map(_.length.toLong).sum != request.length then
            throw IncompleteBody()
          // The upload may have been completed or aborted while the part streamed.
          val up = upload(stillAuthorized(request.bucket, request.authorize, b), request.key, request.uploadId)
          val checksum = orThrow(Multipart.partChecksum(up.info, digests))
          val info = PartInfo(request.partNumber, digests.md5Hex, request.length, now(), checksum)
          up.parts(request.partNumber) = (info, chunks)
          info

  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo] = locked:
    val b = authorized(request.bucket, request.authorize)
    b.uploads.get(request.uploadId).filter(_.info.key == request.key) match
      case None =>
        // A retry of a completion that succeeded: the key holds the object these parts produced.
        val current = b.versions.current(request.key)
        current.flatMap(v => v.content.flatMap(o => Multipart.retried(o.info, request)).map(v.id -> _)) match
          case Some((id, result)) => b.expiring(orThrow(result).copy(versionId = b.shown(id)))
          case None => throw NoSuchUpload(request.uploadId)
      case Some(up) =>
        val c = orThrow(Multipart.complete(up.info, up.parts.view.mapValues(_._1).toMap, request))
        checkPrecondition(b, request.key, request.precondition)
        val written = now()
        val info = ObjectInfo(request.key, c.size, c.etag, written, up.info.owner, up.info.metadata, c.checksum,
          Some(c.parts.size), acl = up.info.acl, tags = up.info.tags,
          lock = ObjectLockRules.onWrite(up.info.lock, b.objectLock, written))
        val chunks = c.parts.flatMap(p => up.parts(p.partNumber)._2)
        val made = write(b, StoredObject(info, chunks, c.parts.map(_.size), c.parts.map(_.checksum)))
        b.uploads.remove(request.uploadId)
        made

  def abortMultipartUpload(request: AbortUploadRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    upload(b, request.key, request.uploadId)
    b.uploads.remove(request.uploadId)
    ()

  def listParts(request: ListPartsRequest): Future[ListPartsResult] = locked:
    val up = upload(authorized(request.bucket, request.authorize), request.key, request.uploadId)
    val after = request.afterPart.getOrElse(0)
    val candidates = up.parts.valuesIterator.map(_._1).filter(_.partNumber > after).toVector
    val page = candidates.take(request.maxParts)
    ListPartsResult(up.info, page, truncated = request.maxParts > 0 && candidates.size > page.size)

  /** Of uploads by (key, upload id). */
  private val UploadOrder: Ordering[(String, String)] = Ordering.Tuple2(using Listing.Utf8Order, Ordering.String)

  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult] = locked:
    val ListUploadsRequest(authorize, name, prefix, delimiter, afterKey, afterUploadId, maxUploads) = request
    val uploads = authorized(name, authorize).uploads.valuesIterator.map(_.info).toVector
    val sorted = uploads.sortBy(u => (u.key, u.uploadId))(using UploadOrder)
    // Past (afterKey, afterUploadId) when both are given; else past every upload of afterKey (Listing's `after`).
    val (entries, after) = (afterKey, afterUploadId) match
      case (Some(k), Some(id)) =>
        (sorted.filter(u => UploadOrder.gt((u.key, u.uploadId), (k, id))), None)
      case _ => (sorted, afterKey)
    val page = Listing.page(entries.iterator.map(u => u.key -> u), prefix, delimiter, after, maxUploads)
    val lastId = if !page.truncated then None
      else page.items.lastOption.collect { case Listed.Entry(_, u) => u.uploadId }
    ListUploadsResult(page.entries, page.commonPrefixes, page.truncated, page.nextAfter, lastId)

/** Bytes `first` to `last` (inclusive; `last < first` for none) of `chunks`, as read-only views, one per chunk. */
private final class ChunkStream(chunks: Vector[Array[Byte]], first: Long, last: Long) extends ByteStream:
  private var index = 0
  private var offset = 0L // of chunks(index) within the object
  private var cancelled = false

  def read(): Future[Option[ByteBuffer]] = synchronized:
    if cancelled then Future.failed(StreamAborted("Stream cancelled"))
    else
      var result: Option[ByteBuffer] = None
      while result.isEmpty && index < chunks.length && offset <= last do
        val chunk = chunks(index)
        val from = math.max(first - offset, 0L)
        val to = math.min(last - offset, chunk.length - 1L)
        if from <= to then
          result = Some(ByteBuffer.wrap(chunk, from.toInt, (to - from + 1).toInt).asReadOnlyBuffer())
        offset += chunk.length
        index += 1
      Future.successful(result)

  def cancel(): Unit = synchronized:
    cancelled = true
