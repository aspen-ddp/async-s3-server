package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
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
    val (bucket, key) = objectOf(request)
    val versionId = ObjectOperations.versionIdOf(request)
    val read = JudgedRead(context.requester, key, Authorization.expectedOwners(request),
      Set(S3Action.GetObjectTagging), versionId)
    val head = HeadObjectRequest(read.authorize, bucket, key, versionId)
    ObjectOperations.unnamed(request)(read.hiding(backend.headObject(head))).flatMap: info =>
      read.found(info) match
        case Left(error) => Future.failed(error)
        case Right(_) =>
          Future.successful(versioned(S3Handler.xmlResponse(200, TagDocument.render(info.tags)), info.versionId))

  /** The object is read first, with the requester's right, then the body. The backend's change is checked again. */
  def putObjectTagging(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val versionId = ObjectOperations.versionIdOf(request)
    val seen = changing(request, context, S3Action.PutObjectTagging, versionId)
    def called[T](call: => Future[T]) =
      ObjectOperations.unnamed(request)(seen.hidingVersion(context.requester, key)(call))
    for
      _ <- called(backend.headObject(HeadObjectRequest(seen.authorize, bucket, key, versionId)))
      body <- SmallBody.read(request, context, TagDocument.MaxBytes, S3Error.MalformedXML())
      tags <- TagDocument.parse(body).fold(Future.failed, Future.successful)
      changed <- called(backend.putObjectTags(PutObjectTagsRequest(seen.authorize, bucket, key, tags, versionId)))
    yield versioned(HttpResponse(200), changed)

  def deleteObjectTagging(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val versionId = ObjectOperations.versionIdOf(request)
    val seen = changing(request, context, S3Action.DeleteObjectTagging, versionId)
    val change = PutObjectTagsRequest(seen.authorize, bucket, key, ObjectTags.Empty, versionId)
    ObjectOperations.unnamed(request)(seen.hidingVersion(context.requester, key)(backend.putObjectTags(change)))
      .map(versioned(HttpResponse(204), _))

  private def changing(request: S3Request, context: RequestContext, action: S3Action,
    versionId: Option[String]): SeenAccess =
    SeenAccess(Authorization.ofRequest(request, context, Authorization.ofVersion(action, versionId)))

  private def versioned(response: HttpResponse, versionId: Option[String]): HttpResponse =
    response.copy(headers = Headers(response.headers.entries ++ ObjectHeaders.versionHeader(versionId)))
