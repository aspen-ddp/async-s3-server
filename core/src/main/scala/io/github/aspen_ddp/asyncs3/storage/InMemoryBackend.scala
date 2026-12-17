package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.time.Clock
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** A [[StorageBackend]] that keeps everything in memory, for tests and the standalone server. One lock guards all
  * state, so every operation is atomic and strongly consistent.
  */
final class InMemoryBackend(clock: Clock = Clock.systemUTC())(using ExecutionContext) extends StorageBackend:
  import S3Error.*

  private final class BucketState(val info: BucketInfo)

  private val buckets = mutable.TreeMap.empty[String, BucketState]

  private def locked[T](f: => T): Future[T] = Future.fromTry(Try(synchronized(f)))

  private def bucket(name: String): BucketState = buckets.getOrElse(name, throw NoSuchBucket(name))

  def createBucket(name: String, owner: String): Future[BucketInfo] = locked:
    buckets.get(name) match
      case Some(b) if b.info.owner == owner => throw BucketAlreadyOwnedByYou(name)
      case Some(_) => throw BucketAlreadyExists(name)
      case None =>
        val info = BucketInfo(name, owner, clock.instant())
        buckets(name) = BucketState(info)
        info

  def deleteBucket(name: String): Future[Unit] = locked:
    bucket(name)
    buckets.remove(name)
    ()

  def headBucket(name: String): Future[BucketInfo] = locked(bucket(name).info)

  def listBuckets(owner: String): Future[Vector[BucketInfo]] = locked:
    buckets.valuesIterator.map(_.info).filter(_.owner == owner).toVector

  private def notImplemented(operation: String): Future[Nothing] =
    Future.failed(NotImplemented(s"$operation is not implemented"))

  def putObject(request: PutObjectRequest): Future[ObjectInfo] =
    request.body.cancel()
    notImplemented("PutObject")

  def getObject(request: GetObjectRequest): Future[ObjectData] = notImplemented("GetObject")

  def headObject(request: HeadObjectRequest): Future[ObjectInfo] = notImplemented("HeadObject")

  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] = notImplemented("DeleteObject")

  def deleteObjects(bucket: String, objects: Vector[ObjectIdentifier])
    : Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] = notImplemented("DeleteObjects")

  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] = notImplemented("ListObjects")

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo] =
    notImplemented("CreateMultipartUpload")

  def uploadPart(request: UploadPartRequest): Future[PartInfo] =
    request.body.cancel()
    notImplemented("UploadPart")

  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo] =
    notImplemented("CompleteMultipartUpload")

  def abortMultipartUpload(bucket: String, key: String, uploadId: String): Future[Unit] =
    notImplemented("AbortMultipartUpload")

  def listParts(request: ListPartsRequest): Future[ListPartsResult] = notImplemented("ListParts")

  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult] =
    notImplemented("ListMultipartUploads")
