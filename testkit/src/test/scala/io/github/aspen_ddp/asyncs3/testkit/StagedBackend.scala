package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import scala.concurrent.Future

/** A backend that serves only the operations of the areas up to `stage`, as a backend built area by area does,
  * and refuses every other with `NotImplemented` (cancelling a refused request's body).
  */
final class StagedBackend(inner: StorageBackend, stage: StagedBackend.Stage) extends StorageBackend:
  import StagedBackend.Stage

  private def allowed[T](operation: String, at: Stage, cancel: => Unit = ())(run: => Future[T]): Future[T] =
    if stage.ordinal >= at.ordinal then run
    else
      cancel
      Future.failed(S3Error.NotImplemented(s"$operation is past the $stage stage"))

  def createBucket(r: CreateBucketRequest) = inner.createBucket(r)
  def deleteBucket(r: DeleteBucketRequest) = inner.deleteBucket(r)
  def headBucket(r: HeadBucketRequest) = inner.headBucket(r)
  def listBuckets(r: ListBucketsRequest) = inner.listBuckets(r)

  def putObject(r: PutObjectRequest) = allowed("putObject", Stage.Objects, r.body.cancel())(inner.putObject(r))
  def getObject(r: GetObjectRequest) =
    // Reading one part (partNumber) belongs to the multipart area.
    if r.partNumber.isDefined then allowed("getObject with a partNumber", Stage.Past)(inner.getObject(r))
    else allowed("getObject", Stage.Objects)(inner.getObject(r))
  def headObject(r: HeadObjectRequest) = allowed("headObject", Stage.Objects)(inner.headObject(r))
  override def putObjectTags(r: PutObjectTagsRequest) = allowed("putObjectTags", Stage.Past)(inner.putObjectTags(r))
  override def listObjectParts(r: ListObjectPartsRequest) =
    allowed("listObjectParts", Stage.Past)(inner.listObjectParts(r))
  def deleteObject(r: DeleteObjectRequest) = allowed("deleteObject", Stage.Objects)(inner.deleteObject(r))
  def deleteObjects(r: DeleteObjectsRequest) = allowed("deleteObjects", Stage.Objects)(inner.deleteObjects(r))

  def listObjects(r: ListObjectsRequest) = allowed("listObjects", Stage.Listing)(inner.listObjects(r))
  def createMultipartUpload(r: CreateUploadRequest) =
    allowed("createMultipartUpload", Stage.Past)(inner.createMultipartUpload(r))
  def uploadPart(r: UploadPartRequest) = allowed("uploadPart", Stage.Past, r.body.cancel())(inner.uploadPart(r))
  def completeMultipartUpload(r: CompleteUploadRequest) =
    allowed("completeMultipartUpload", Stage.Past)(inner.completeMultipartUpload(r))
  def abortMultipartUpload(r: AbortUploadRequest) =
    allowed("abortMultipartUpload", Stage.Past)(inner.abortMultipartUpload(r))
  def listParts(r: ListPartsRequest) = allowed("listParts", Stage.Past)(inner.listParts(r))
  def listMultipartUploads(r: ListUploadsRequest) =
    allowed("listMultipartUploads", Stage.Past)(inner.listMultipartUploads(r))

object StagedBackend:
  /** The areas in the order a backend is built; `Past` stands for every later one, never served. */
  enum Stage:
    case Buckets, Objects, Listing, Past
