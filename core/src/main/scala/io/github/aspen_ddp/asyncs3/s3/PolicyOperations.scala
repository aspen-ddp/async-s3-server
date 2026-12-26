package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, DeleteBucketPolicyRequest, GetBucketPolicyRequest,
  HeadBucketRequest, PutBucketPolicyRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{ExecutionContext, Future}

/** GetBucketPolicy, PutBucketPolicy, DeleteBucketPolicy and GetBucketPolicyStatus, for the bucket's owner alone. */
final class PolicyOperations(backend: StorageBackend)(using ExecutionContext):

  /** The very bytes that were put. */
  def getBucketPolicy(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.GetBucketPolicy)
    backend.getBucketPolicy(GetBucketPolicyRequest(authorize, name)).flatMap:
      case Some(text) =>
        val bytes = text.getBytes(UTF_8)
        Future.successful(HttpResponse(200, Headers("Content-Type" -> "application/json"), ByteStream(bytes),
          Some(bytes.length.toLong)))
      case None => Future.failed(S3Error.NoSuchBucketPolicy(name))

  /** The bucket is checked before the body is read, and again by the backend as it takes the policy, which also judges
    * whether the bucket's block lets it.
    */
  def putBucketPolicy(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketPolicy)
    for
      _ <- backend.headBucket(HeadBucketRequest(authorize, name))
      body <- SmallBody.read(request, context, PolicyDocument.MaxBytes, PolicyDocument.tooLarge)
      policy <- PolicyDocument.parse(body, name).fold(Future.failed, Future.successful)
      _ <- backend.putBucketPolicy(PutBucketPolicyRequest(authorize, name, policy))
    yield HttpResponse(204)

  def deleteBucketPolicy(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val authorize = Authorization.ofRequest(request, context, S3Action.DeleteBucketPolicy)
    backend.deleteBucketPolicy(DeleteBucketPolicyRequest(authorize, bucketOf(request))).map(_ => HttpResponse(204))

  /** Whether the bucket has a policy, as every policy taken is public. That is read off the rules requests are judged
    * by, not the text, so that a text that is damaged hides nothing. The block does not change the answer.
    */
  def getBucketPolicyStatus(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val check = Authorization.ofRequest(request, context, S3Action.GetBucketPolicyStatus)
    // The backend may call from any thread, and more than once: the last call counts.
    @volatile var public = false
    val authorize: Authorize = access =>
      public = !access.publicRules.isEmpty
      check(access)
    backend.headBucket(HeadBucketRequest(authorize, bucketOf(request))).map: _ =>
      val w = XmlWriter()
      w.open("PolicyStatus", "xmlns" -> XmlWriter.S3Namespace).leaf("IsPublic", public.toString).close()
      S3Handler.xmlResponse(200, w.toBytes)

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")
