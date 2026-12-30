package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import org.scalatest.funsuite.AsyncFunSuite
import scala.concurrent.{ExecutionContext, Future}

/** `inner`, but for a request with a `versionId` or for a lock, which it refuses, as a backend that keeps no versions
  * does
  */
final class UnversionedBackend(inner: StorageBackend) extends StorageBackend:
  export inner.{createBucket as _, putObject as _, createMultipartUpload as _, getObject as _, headObject as _,
    deleteObject as _, deleteObjects as _, *}

  private def refusing[T](versionIds: Option[String]*)(call: => Future[T]): Future[T] =
    if versionIds.forall(_.isEmpty) then call
    else Future.failed(S3Error.NotImplemented("Versioning is not implemented"))

  private def unlocked[T](asks: Boolean)(call: => Future[T]): Future[T] =
    if asks then Future.failed(S3Error.NotImplemented("Object Lock is not implemented")) else call

  def createBucket(request: CreateBucketRequest): Future[BucketInfo] =
    unlocked(request.objectLock)(inner.createBucket(request))

  def putObject(request: PutObjectRequest): Future[ObjectInfo] =
    val asks = request.lock != ObjectLock.None
    if asks then request.body.cancel()
    unlocked(asks)(inner.putObject(request))

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo] =
    unlocked(request.lock != ObjectLock.None)(inner.createMultipartUpload(request))

  // An export leaves out what the trait has a default of. `uploadPartCopy`'s default reads through `getObject` here
  override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
    refusing(request.source.versionId)(unlocked(request.lock != ObjectLock.None)(inner.copyObject(request)))

  override def putObjectTags(request: PutObjectTagsRequest): Future[Option[String]] =
    refusing(request.versionId)(inner.putObjectTags(request))

  override def putObjectAcl(request: PutObjectAclRequest): Future[Option[String]] =
    refusing(request.versionId)(inner.putObjectAcl(request))

  override def listObjectParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult] =
    refusing(request.versionId)(inner.listObjectParts(request))

  def getObject(request: GetObjectRequest): Future[ObjectData] =
    refusing(request.versionId)(inner.getObject(request))

  def headObject(request: HeadObjectRequest): Future[ObjectInfo] =
    refusing(request.versionId)(inner.headObject(request))

  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] =
    refusing(request.versionId)(inner.deleteObject(request))

  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    refusing(request.objects.map(_.versionId)*)(inner.deleteObjects(request))

/** The tests of versions and of locks as a backend that keeps neither runs them: those of its refusal, the others
  * cancelled
  */
class UnversionedConformanceSuite extends AsyncFunSuite with VersioningConformance with ObjectLockConformance:
  protected val backend = UnversionedBackend(InMemoryBackend()(using ExecutionContext.global))
  override protected def keepsVersions = false
