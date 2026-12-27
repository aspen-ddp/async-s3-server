package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{DeleteBucketLifecycleRequest, GetBucketLifecycleRequest,
  HeadBucketRequest, PutBucketLifecycleRequest, StorageBackend}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** GetBucketLifecycleConfiguration, PutBucketLifecycleConfiguration and DeleteBucketLifecycle, for the
  * bucket's owner alone.
  */
final class LifecycleOperations(backend: StorageBackend)(using ExecutionContext):

  def getBucketLifecycle(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.GetLifecycleConfiguration)
    backend.getBucketLifecycle(GetBucketLifecycleRequest(authorize, name)).flatMap:
      case Some(rules) => Future.successful(S3Handler.xmlResponse(200, LifecycleDocument.render(rules)))
      case None => Future.failed(S3Error.NoSuchLifecycleConfiguration(name))

  /** The bucket is checked before the body is read, and again by the backend as it takes the rules. */
  def putBucketLifecycle(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.PutLifecycleConfiguration)
    for
      _ <- backend.headBucket(HeadBucketRequest(authorize, name))
      body <- SmallBody.read(request, context, LifecycleDocument.MaxBytes, S3Error.MalformedXML())
      rules <- LifecycleDocument.parse(body, () => newId()).fold(Future.failed, Future.successful)
      _ <- backend.putBucketLifecycle(PutBucketLifecycleRequest(authorize, name, rules))
    yield HttpResponse(200)

  def deleteBucketLifecycle(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val authorize = Authorization.ofRequest(request, context, S3Action.PutLifecycleConfiguration)
    backend.deleteBucketLifecycle(DeleteBucketLifecycleRequest(authorize, bucketOf(request)))
      .map(_ => HttpResponse(204))

  /** The id of a rule sent without one: 32 hex characters. */
  private def newId(): String = UUID.randomUUID().toString.replace("-", "")

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")
