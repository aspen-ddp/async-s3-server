package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{DeleteBucketOwnershipRequest, GetBucketOwnershipRequest,
  HeadBucketRequest, PutBucketOwnershipRequest, StorageBackend}
import scala.concurrent.{ExecutionContext, Future}

/** GetBucketOwnershipControls, PutBucketOwnershipControls and DeleteBucketOwnershipControls, for the bucket's owner
  * alone.
  */
final class OwnershipOperations(backend: StorageBackend)(using ExecutionContext):

  def getBucketOwnershipControls(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.GetBucketOwnershipControls)
    backend.getBucketOwnership(GetBucketOwnershipRequest(authorize, name)).flatMap:
      case Some(ownership) => Future.successful(S3Handler.xmlResponse(200, OwnershipDocument.render(ownership)))
      case None => Future.failed(S3Error.OwnershipControlsNotFoundError(name))

  /** The bucket is checked before the body is read, and again by the backend as it takes the setting, which also
    * judges whether the bucket's ACL lets it.
    */
  def putBucketOwnershipControls(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketOwnershipControls)
    for
      _ <- backend.headBucket(HeadBucketRequest(authorize, name))
      body <- SmallBody.read(request, context, OwnershipDocument.MaxBytes, S3Error.MalformedXML())
      ownership <- OwnershipDocument.parse(body).fold(Future.failed, Future.successful)
      _ <- backend.putBucketOwnership(PutBucketOwnershipRequest(authorize, name, ownership))
    yield HttpResponse(200)

  def deleteBucketOwnershipControls(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketOwnershipControls)
    backend.deleteBucketOwnership(DeleteBucketOwnershipRequest(authorize, bucketOf(request)))
      .map(_ => HttpResponse(204))

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")
