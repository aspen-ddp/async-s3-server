package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{DeleteBucketCorsRequest, GetBucketCorsRequest, HeadBucketRequest,
  PutBucketCorsRequest, StorageBackend}
import scala.concurrent.{ExecutionContext, Future}

/** GetBucketCors, PutBucketCors and DeleteBucketCors, for the bucket's owner alone. */
final class CorsOperations(backend: StorageBackend)(using ExecutionContext):

  def getBucketCors(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.GetBucketCORS)
    backend.getBucketCors(GetBucketCorsRequest(authorize, name)).flatMap:
      case Some(rules) => Future.successful(S3Handler.xmlResponse(200, CorsDocument.render(rules)))
      case None => Future.failed(S3Error.NoSuchCORSConfiguration(name))

  /** The bucket is checked before the body is read, and again by the backend as it takes the rules. */
  def putBucketCors(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketCORS)
    for
      _ <- backend.headBucket(HeadBucketRequest(authorize, name))
      body <- readBody(request, context)
      rules <- CorsDocument.parse(body).fold(Future.failed, Future.successful)
      _ <- backend.putBucketCors(PutBucketCorsRequest(authorize, name, rules))
    yield HttpResponse(200)

  def deleteBucketCors(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketCORS)
    backend.deleteBucketCors(DeleteBucketCorsRequest(authorize, bucketOf(request))).map(_ => HttpResponse(204))

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")

  /** The whole document, its digests verified. */
  private def readBody(request: S3Request, context: RequestContext): Future[Array[Byte]] =
    // A body declared too long is refused before any of it is read.
    if context.contentLength.exists(_ > CorsDocument.MaxBytes) then Future.failed(S3Error.MalformedXML())
    else
      ByteStream.readAll(request.http.body, CorsDocument.MaxBytes)
        .recoverWith { case _: BodyTooLarge => Future.failed(S3Error.MalformedXML()) }
        .flatMap(body => context.digests.map(_ => body))
