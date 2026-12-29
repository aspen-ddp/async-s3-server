package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import org.scalatest.funsuite.AsyncFunSuite
import scala.concurrent.{ExecutionContext, Future}

/** `inner`, but for reads and deletes of a `versionId`, which it refuses, as a backend that keeps no versions does */
final class UnversionedBackend(inner: StorageBackend) extends StorageBackend:
  export inner.{getObject as _, headObject as _, deleteObject as _, deleteObjects as _, *}

  // An export leaves out what the trait has a default of
  override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] = inner.copyObject(request)

  private def refusing[T](versionIds: Option[String]*)(call: => Future[T]): Future[T] =
    if versionIds.forall(_.isEmpty) then call
    else Future.failed(S3Error.NotImplemented("Versioning is not implemented"))

  def getObject(request: GetObjectRequest): Future[ObjectData] =
    refusing(request.versionId)(inner.getObject(request))

  def headObject(request: HeadObjectRequest): Future[ObjectInfo] =
    refusing(request.versionId)(inner.headObject(request))

  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] =
    refusing(request.versionId)(inner.deleteObject(request))

  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    refusing(request.objects.map(_.versionId)*)(inner.deleteObjects(request))

/** The versions' tests as a backend that keeps none runs them: those of its refusal, the others cancelled */
class UnversionedConformanceSuite extends AsyncFunSuite with VersioningConformance:
  protected val backend = UnversionedBackend(InMemoryBackend()(using ExecutionContext.global))
  override protected def keepsVersions = false
