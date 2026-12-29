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
  * changes what a GET already answered streams.
  */
final class InMemoryBackend(clock: Clock = Clock.systemUTC())(using ExecutionContext) extends StorageBackend:
  import S3Error.*

  /** `info` is without the `expiration`, which only the rules in force can tell. `partSizes` and `partChecksums`: a
    * multipart object's parts, in order; empty for a PUT object.
    */
  private final case class StoredObject(info: ObjectInfo, chunks: Vector[Array[Byte]],
    partSizes: Vector[Long] = Vector.empty, partChecksums: Vector[Option[Checksum]] = Vector.empty)

  private final class Upload(val info: UploadInfo):
    val parts = mutable.TreeMap.empty[Int, (PartInfo, Vector[Array[Byte]])]

  private final class BucketState(val info: BucketInfo, initialOwnership: ObjectOwnership):
    val objects = mutable.TreeMap.empty[String, StoredObject](using Listing.Utf8Order)
    val uploads = mutable.HashMap.empty[String, Upload]
    var grants = Map.empty[AccountId, Set[Permission]]
    var cors = Option.empty[CorsConfiguration]
    var lifecycle = Option.empty[LifecycleConfiguration]
    var versioning = Option.empty[BucketVersioning]
    var policy = Option.empty[BucketPolicy]
    var block = Option(PublicAccessBlock.All)
    var acl = CannedAcl.Private
    var ownership = Option(initialOwnership)
    def access: BucketAccess =
      BucketAccess(info.owner, grants, policy.fold(PublicRules.None)(_.rules), block, acl, ownership)

    /** `info`, one of this bucket's objects, with its expiration by the rules in force. */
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
    val CreateBucketRequest(name, owner, ownership) = request
    buckets.get(name) match
      case Some(b) if b.info.owner == owner => throw BucketAlreadyOwnedByYou(name)
      case Some(_) => throw BucketAlreadyExists(name)
      case None =>
        val info = BucketInfo(name, owner, clock.instant().truncatedTo(ChronoUnit.MILLIS))
        buckets(name) = BucketState(info, ownership)
        info

  def deleteBucket(request: DeleteBucketRequest): Future[Unit] = locked:
    if authorized(request.name, request.authorize).objects.nonEmpty then throw BucketNotEmpty(request.name)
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

  /** The setting is only kept: objects have no versions yet. */
  override def putBucketVersioning(request: PutBucketVersioningRequest): Future[Unit] = locked:
    authorized(request.bucket, request.authorize).versioning = Some(request.versioning)

  /** One run over every bucket: deletes what has expired, and aborts what is to be aborted, as of `now` */
  def runLifecycle(now: Instant, day: FiniteDuration = 1.day): Unit = synchronized:
    def passed(expiration: Option[ObjectExpiration]) = expiration.exists(!_.at.isAfter(now))
    for b <- buckets.valuesIterator; rules <- b.lifecycle do
      b.objects.filterInPlace: (key, o) =>
        !passed(rules.expirationOf(key, o.info.size, o.info.tags, o.info.lastModified, day))
      b.uploads.filterInPlace((_, up) => !passed(rules.abortOf(up.info.key, up.info.initiated, day)))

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

  override def putObjectAcl(request: PutObjectAclRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    val obj = stored(b, request.key)
    b.objects(request.key) = obj.copy(info = obj.info.copy(acl = obj.info.acl.copy(canned = request.acl)))

  override def putObjectTags(request: PutObjectTagsRequest): Future[Unit] = locked:
    val b = authorized(request.bucket, request.authorize)
    val obj = stored(b, request.key)
    b.objects(request.key) = obj.copy(info = obj.info.copy(tags = request.tags))

  private def refuseVersion(versionId: Option[String]): Unit =
    if versionId.isDefined then throw NotImplemented("Versioning is not implemented")

  private def checkPrecondition(b: BucketState, key: String, precondition: Option[WritePrecondition]): Unit =
    precondition.foreach(p => orThrow(p.check(key, b.objects.get(key).map(_.info))))

  /** Removes `key`'s object, if there is one and `condition` allows it. */
  private def delete(b: BucketState, key: String, condition: Option[DeleteCondition]): Either[S3Error, DeleteResult] =
    val checked = (for c <- condition; o <- b.objects.get(key) yield c.check(o.info)).getOrElse(Right(()))
    checked.map: _ =>
      b.objects.remove(key)
      DeleteResult()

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
    val info = ObjectInfo(
      key = request.key,
      size = request.length,
      etag = digests.md5Hex,
      lastModified = clock.instant().truncatedTo(ChronoUnit.MILLIS),
      owner = request.owner,
      metadata = request.metadata,
      checksum = digests.checksum.map((alg, d) => Checksum(alg, alg.encode(d))),
      acl = request.acl,
      tags = request.tags)
    b.objects(request.key) = StoredObject(info, chunks)
    b.expiring(info)

  /** The copy shares the source's bytes and part table: nothing that stores an object changes either. */
  override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] = locked:
    refuseVersion(request.source.versionId)
    // Both buckets first: who is refused either learns nothing of the source or of the object replaced.
    val b = authorized(request.bucket, request.authorize)
    val source = stored(authorized(request.source.bucket, request.authorizeSource), request.source.key)
    orThrow(request.selectSource(source.info))
    checkPrecondition(b, request.key, request.precondition)
    val info = source.info.copy(key = request.key, lastModified = now(), owner = request.owner,
      metadata = request.metadata.getOrElse(source.info.metadata), acl = request.acl,
      tags = request.tags.getOrElse(source.info.tags))
    b.objects(request.key) = source.copy(info = info)
    b.expiring(info)

  /** Reads `body` to its end, copying each buffer, so the stored bytes belong to the backend alone. */
  private def readChunks(body: ByteStream, acc: Vector[Array[Byte]]): Future[Vector[Array[Byte]]] =
    body.read().flatMap:
      case None => Future.successful(acc)
      case Some(buf) =>
        val bytes = new Array[Byte](buf.remaining())
        buf.get(bytes)
        readChunks(body, acc :+ bytes)

  private def stored(b: BucketState, key: String): StoredObject =
    b.objects.getOrElse(key, throw NoSuchKey(key))

  def getObject(request: GetObjectRequest): Future[ObjectData] = locked:
    refuseVersion(request.versionId)
    val b = authorized(request.bucket, request.authorize)
    val obj = stored(b, request.key)
    val info = b.expiring(obj.info)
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
    refuseVersion(request.versionId)
    val b = authorized(request.bucket, request.authorize)
    b.expiring(stored(b, request.key).info)

  override def listObjectParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult] = locked:
    val obj = stored(authorized(request.bucket, request.authorize), request.key)
    orThrow(request.select(obj.info))
    val parts = obj.partSizes.zip(obj.partChecksums).zipWithIndex.map:
      case ((size, checksum), i) => ObjectPart(i + 1, size, checksum)
    val following = parts.drop(request.afterPart)
    val page = following.take(request.maxParts)
    ListObjectPartsResult(obj.info, page, truncated = request.maxParts > 0 && following.size > page.size)

  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] = locked:
    refuseVersion(request.versionId)
    orThrow(delete(authorized(request.bucket, request.authorize), request.key, request.condition))

  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    locked:
      val b = bucket(request.bucket)
      request.objects.foreach(id => refuseVersion(id.versionId))
      request.objects.map: id =>
        id -> request.authorize(id)(b.access).flatMap(_ => delete(b, id.key, id.condition))

  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] = locked:
    val ListObjectsRequest(authorize, name, prefix, delimiter, after, maxKeys) = request
    val objects = authorized(name, authorize).objects
    val entries = objects.iteratorFrom(Listing.start(prefix, after)).map((k, o) => k -> o.info)
    val page = Listing.page(entries, prefix, delimiter, after, maxKeys)
    ListObjectsResult(page.entries, page.commonPrefixes, page.truncated, page.nextAfter)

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
      request.checksumType, request.acl, request.tags)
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
        b.objects.get(request.key).flatMap(o => Multipart.retried(o.info, request)) match
          case Some(result) => b.expiring(orThrow(result))
          case None => throw NoSuchUpload(request.uploadId)
      case Some(up) =>
        val c = orThrow(Multipart.complete(up.info, up.parts.view.mapValues(_._1).toMap, request))
        checkPrecondition(b, request.key, request.precondition)
        val info = ObjectInfo(request.key, c.size, c.etag, now(), up.info.owner, up.info.metadata, c.checksum,
          Some(c.parts.size), acl = up.info.acl, tags = up.info.tags)
        val chunks = c.parts.flatMap(p => up.parts(p.partNumber)._2)
        b.objects(request.key) = StoredObject(info, chunks, c.parts.map(_.size), c.parts.map(_.checksum))
        b.uploads.remove(request.uploadId)
        b.expiring(info)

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
