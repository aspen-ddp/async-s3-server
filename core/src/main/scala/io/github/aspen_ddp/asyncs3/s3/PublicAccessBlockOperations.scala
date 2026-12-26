package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{DeletePublicAccessBlockRequest, GetPublicAccessBlockRequest,
  HeadBucketRequest, PutPublicAccessBlockRequest, StorageBackend}
import scala.concurrent.{ExecutionContext, Future}

/** GetPublicAccessBlock, PutPublicAccessBlock and DeletePublicAccessBlock, for the bucket's owner alone. */
final class PublicAccessBlockOperations(backend: StorageBackend)(using ExecutionContext):

  def getPublicAccessBlock(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.GetBucketPublicAccessBlock)
    backend.getPublicAccessBlock(GetPublicAccessBlockRequest(authorize, name)).flatMap:
      case Some(block) => Future.successful(S3Handler.xmlResponse(200, PublicAccessBlockDocument.render(block)))
      case None => Future.failed(S3Error.NoSuchPublicAccessBlockConfiguration(name))

  /** The bucket is checked before the body is read, and again by the backend as it takes the block. */
  def putPublicAccessBlock(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketPublicAccessBlock)
    for
      _ <- backend.headBucket(HeadBucketRequest(authorize, name))
      body <- SmallBody.read(request, context, PublicAccessBlockDocument.MaxBytes, S3Error.MalformedXML())
      block <- PublicAccessBlockDocument.parse(body).fold(Future.failed, Future.successful)
      _ <- backend.putPublicAccessBlock(PutPublicAccessBlockRequest(authorize, name, block))
    yield HttpResponse(200)

  def deletePublicAccessBlock(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketPublicAccessBlock)
    backend.deletePublicAccessBlock(DeletePublicAccessBlockRequest(authorize, bucketOf(request)))
      .map(_ => HttpResponse(204))

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")
