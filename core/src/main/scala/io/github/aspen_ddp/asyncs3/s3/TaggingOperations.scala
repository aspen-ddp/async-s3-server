package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{HeadObjectRequest, ObjectTags, PutObjectTagsRequest, StorageBackend}
import scala.concurrent.{ExecutionContext, Future}

/** GetObjectTagging, PutObjectTagging and DeleteObjectTagging. A change of the tags leaves the rest of the
  * object alone.
  */
final class TaggingOperations(backend: StorageBackend)(using ExecutionContext):

  private def objectOf(request: S3Request): (String, String) = request.resource match
    case Resource.Object(bucket, key) => (bucket, key)
    case other => throw IllegalArgumentException(s"not an object: $other")

  /** A policy may give reading the tags to who may not list the keys: a missing one is hidden from them. */
  def getObjectTagging(request: S3Request, context: RequestContext): Future[HttpResponse] =
    ObjectOperations.versionCheck(request.query) match
      case Left(error) => Future.failed(error)
      case Right(_) =>
        val (bucket, key) = objectOf(request)
        val read = JudgedRead(context.requester, key, Authorization.expectedOwners(request),
          Set(S3Action.GetObjectTagging))
        read.hiding(backend.headObject(HeadObjectRequest(read.authorize, bucket, key))).flatMap: info =>
          read.found(info) match
            case Left(error) => Future.failed(error)
            case Right(_) => Future.successful(S3Handler.xmlResponse(200, TagDocument.render(info.tags)))

  /** The object is read first, with the requester's right, then the body. The backend's change is checked again. */
  def putObjectTagging(request: S3Request, context: RequestContext): Future[HttpResponse] =
    ObjectOperations.versionCheck(request.query) match
      case Left(error) => Future.failed(error)
      case Right(_) =>
        val (bucket, key) = objectOf(request)
        val authorize = Authorization.ofRequest(request, context, S3Action.PutObjectTagging)
        for
          _ <- backend.headObject(HeadObjectRequest(authorize, bucket, key))
          body <- SmallBody.read(request, context, TagDocument.MaxBytes, S3Error.MalformedXML())
          tags <- TagDocument.parse(body).fold(Future.failed, Future.successful)
          _ <- backend.putObjectTags(PutObjectTagsRequest(authorize, bucket, key, tags))
        yield HttpResponse(200)

  def deleteObjectTagging(request: S3Request, context: RequestContext): Future[HttpResponse] =
    ObjectOperations.versionCheck(request.query) match
      case Left(error) => Future.failed(error)
      case Right(_) =>
        val (bucket, key) = objectOf(request)
        val authorize = Authorization.ofRequest(request, context, S3Action.DeleteObjectTagging)
        backend.putObjectTags(PutObjectTagsRequest(authorize, bucket, key, ObjectTags.Empty))
          .map(_ => HttpResponse(204))
