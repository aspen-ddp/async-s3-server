package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Anonymous, Authenticated, CredentialProvider, Requester,
  SigV4Authenticator}
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm, RequestBody}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpHandler, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.StorageBackend
import java.time.Clock
import java.util.Base64
import java.util.concurrent.ThreadLocalRandom
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** `region`: the one region served. `publicEndpoint`: the scheme and authority clients reach the server at (e.g.
  * `https://s3.example.com`, behind a TLS proxy), for URLs in responses (CompleteMultipartUpload's `Location`);
  * without it, `http://` and the request's `Host`. `baseDomains`: the domains (each as [[BaseDomains.validate]] wants
  * it) below which the hostname names the bucket: with `s3.example.com`, `photos.s3.example.com/key` is
  * `s3.example.com/photos/key`. The longest that matches counts, and a hostname that is itself one of them, or below
  * none, leaves the bucket to the path. A proxy in front must pass `Host` on unchanged: it is signed. A domain that is
  * not valid, which no hostname would match, is an `IllegalArgumentException`; upper case is allowed.
  */
final case class S3Config(
  region: String = "us-east-1",
  publicEndpoint: Option[String] = None,
  baseDomains: Seq[String] = Nil):
  for domain <- baseDomains do
    val checked = BaseDomains.validate(domain)
    require(checked.isRight, checked.merge)

/** Who is asking, for an operation: the request id (`x-amz-request-id`), and the authenticated access key id and its
  * account, or no key and `Anonymous` for a request without a signature; and about the body: its length
  * (`x-amz-decoded-content-length` for an aws-chunked body, else `Content-Length`) and its digests (MD5 and the
  * requested checksum, verified), which complete only once the body is read to its end.
  */
final case class RequestContext(
  requestId: String,
  accessKeyId: Option[String],
  requester: Requester,
  contentLength: Option[Long],
  digests: Future[BodyDigests]):

  /** The requester's account, for what only an account can do: throws `AccessDenied` if there is none. */
  def account: AccountId = requester match
    case account: AccountId => account
    case Anonymous => throw S3Error.AccessDenied()

/** Serves the S3 protocol over `backend`: authenticates each request (SigV4), routes it, dispatches it, and
  * renders every failure as S3's XML error document. Every response carries `x-amz-request-id`, `x-amz-id-2` and
  * `Date`.
  * A request without a signature is served if it is one of [[Authorization.Unsigned]] and the bucket lets everyone.
  * An `OPTIONS` request is a CORS preflight, not authenticated, and every other response to a request with an `Origin`,
  * an error included, has the CORS headers that the bucket's rules give it ([[CorsResponses]]).
  * An UploadPartCopy, which may outlast its client's patience, is answered as `keepAlive` says ([[KeepAliveResponse]]).
  */
class S3Handler(
  config: S3Config,
  credentials: CredentialProvider,
  backend: StorageBackend,
  clock: Clock = Clock.systemUTC(),
  keepAlive: KeepAlive = KeepAlive())(using ExecutionContext) extends HttpHandler:
  import S3Handler.*

  private val authenticator = SigV4Authenticator(config.region, credentials, clock)
  private val buckets = BucketOperations(config, backend)
  private val objects = ObjectOperations(backend, clock)
  private val lists = ListOperations(backend)
  private val batchDeletes = DeleteObjectsOperation(backend)
  private val multipart = MultipartOperations(backend, clock, config.publicEndpoint)
  private val copies = CopyOperation(backend, clock)
  private val acls = AclOperations(backend)
  private val tagging = TaggingOperations(backend)
  private val attributes = AttributesOperation(backend)
  private val cors = CorsOperations(backend)
  private val lifecycles = LifecycleOperations(backend)
  private val policies = PolicyOperations(backend)
  private val blocks = PublicAccessBlockOperations(backend)
  private val ownerships = OwnershipOperations(backend)
  private val versionings = VersioningOperations(backend)
  private val locks = ObjectLockOperations(backend)
  private val corsResponses = CorsResponses(backend, config.baseDomains)

  def handle(request: HttpRequest): Future[HttpResponse] =
    val requestId = newRequestId()
    val hostId = newId2()
    def rendered(result: => Future[HttpResponse]) =
      renderingFailures(Future.delegate(result), request, requestId, hostId)
    val response =
      if request.method == "OPTIONS" then rendered(corsResponses.preflight(request))
      else corsResponses.decorate(request, requestId)(rendered(serve(request, requestId, hostId)))
    response.map(addCommonHeaders(_, requestId, hostId))

  /** Authenticates, routes and performs a request that is not a preflight. One without a signature is `AccessDenied`,
    * also if it does not route, unless its operation is among those that a bucket's policy may allow everyone.
    */
  private def serve(request: HttpRequest, requestId: String, hostId: String): Future[HttpResponse] =
    if SigV4Authenticator.isUnsigned(request) then
      route(request, presigned = false) match
        case Right(routed) if Authorization.Unsigned(routed.operation) => perform(routed, None, requestId, hostId)
        case _ => Future.failed(S3Error.AccessDenied())
    else
      authenticator.authenticate(request).flatMap: auth =>
        route(request, auth.presigned) match
          case Left(error) => Future.failed(error)
          case Right(routed) => perform(routed, Some(auth), requestId, hostId)

  /** `request` in its plain form, routed; its body is still the one received. */
  private def route(request: HttpRequest, presigned: Boolean): Either[S3Error, S3Request] =
    for
      plain <- PlainRequest.of(request, presigned, config.baseDomains)
      routed <- Router.route(plain)
    yield routed.copy(received = request)

  /** Performs a routed request, `auth` being what its signature proved, `None` if it has none. */
  private def perform(routed: S3Request, auth: Option[Authenticated], requestId: String, hostId: String)
    : Future[HttpResponse] =
    val received = routed.received
    // Routing comes first: CompleteMultipartUpload's x-amz-checksum-* header is the object's, not the body's.
    val prepared = RequestBody.prepare(routed.http.headers, auth.fold(received.body)(_.body), auth.flatMap(_.trailing),
      bodyChecksumHeaders = routed.operation != Operation.CompleteMultipartUpload,
      defaultChecksum = defaultChecksum(routed.operation))
    prepared match
      case Left(error) => Future.failed(error)
      case Right(body) =>
        val s3Request = routed.copy(http = routed.http.copy(body = body))
        val length = auth.flatMap(_.decodedLength)
          .orElse(received.headers.get("Content-Length").flatMap(_.trim.toLongOption))
        val context = RequestContext(requestId, auth.map(_.accessKeyId), auth.fold(Anonymous)(_.account), length,
          body.digests)
        if s3Request.operation == Operation.UploadPartCopy then
          val answer = Future.delegate(dispatch(s3Request, context))
          KeepAliveResponse(renderingFailures(answer, received, requestId, hostId), keepAlive)
        else dispatch(s3Request, context)

  /** `result`, its failure as S3's error document: one that is not an `S3Error` is logged, and is `InternalError`. */
  private def renderingFailures(result: Future[HttpResponse], request: HttpRequest, requestId: String,
    hostId: String): Future[HttpResponse] =
    result
      // A refused request's body is not wanted any more, whoever refused it (cancel is idempotent and harmless
      // after the end of the body).
      .andThen { case scala.util.Failure(_) => request.body.cancel() }
      .recover:
        case error: S3Error => errorResponse(error, request, requestId, hostId)
        case NonFatal(e) =>
          System.err.println(s"Request $requestId (${request.method} ${request.rawPath}) failed:")
          e.printStackTrace()
          errorResponse(S3Error.InternalError(), request, requestId, hostId)

  /** Performs a routed operation. Later chunks and tests override it to plug in operations. */
  protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
    request.operation match
      case Operation.CreateBucket => buckets.createBucket(request, context)
      case Operation.DeleteBucket => buckets.deleteBucket(request, context)
      case Operation.HeadBucket => buckets.headBucket(request, context)
      case Operation.ListBuckets => buckets.listBuckets(request, context)
      case Operation.GetBucketLocation => buckets.getBucketLocation(request, context)
      case Operation.GetBucketVersioning => versionings.getBucketVersioning(request, context)
      case Operation.PutBucketVersioning => versionings.putBucketVersioning(request, context)
      case Operation.ListObjects => lists.listObjects(request, context)
      case Operation.ListObjectsV2 => lists.listObjectsV2(request, context)
      case Operation.ListObjectVersions => lists.listObjectVersions(request, context)
      case Operation.PutObject => objects.putObject(request, context)
      case Operation.CopyObject => copies.copyObject(request, context)
      case Operation.GetObject => objects.getObject(request, context)
      case Operation.HeadObject => objects.headObject(request, context)
      case Operation.DeleteObject => objects.deleteObject(request, context)
      case Operation.DeleteObjects => batchDeletes.deleteObjects(request, context)
      case Operation.CreateMultipartUpload => multipart.createMultipartUpload(request, context)
      case Operation.UploadPart => multipart.uploadPart(request, context)
      case Operation.CompleteMultipartUpload => multipart.completeMultipartUpload(request, context)
      case Operation.ListParts => multipart.listParts(request, context)
      case Operation.ListMultipartUploads => multipart.listMultipartUploads(request, context)
      case Operation.AbortMultipartUpload => multipart.abortMultipartUpload(request, context)
      case Operation.UploadPartCopy => copies.uploadPartCopy(request, context)
      case Operation.GetObjectTagging => tagging.getObjectTagging(request, context)
      case Operation.PutObjectTagging => tagging.putObjectTagging(request, context)
      case Operation.DeleteObjectTagging => tagging.deleteObjectTagging(request, context)
      case Operation.GetObjectAttributes => attributes.getObjectAttributes(request, context)
      case Operation.GetBucketAcl => acls.getBucketAcl(request, context)
      case Operation.PutBucketAcl => acls.putBucketAcl(request, context)
      case Operation.GetObjectAcl => acls.getObjectAcl(request, context)
      case Operation.PutObjectAcl => acls.putObjectAcl(request, context)
      case Operation.GetBucketCors => cors.getBucketCors(request, context)
      case Operation.PutBucketCors => cors.putBucketCors(request, context)
      case Operation.DeleteBucketCors => cors.deleteBucketCors(request, context)
      case Operation.GetBucketLifecycleConfiguration => lifecycles.getBucketLifecycle(request, context)
      case Operation.PutBucketLifecycleConfiguration => lifecycles.putBucketLifecycle(request, context)
      case Operation.DeleteBucketLifecycle => lifecycles.deleteBucketLifecycle(request, context)
      case Operation.GetBucketPolicy => policies.getBucketPolicy(request, context)
      case Operation.PutBucketPolicy => policies.putBucketPolicy(request, context)
      case Operation.DeleteBucketPolicy => policies.deleteBucketPolicy(request, context)
      case Operation.GetBucketPolicyStatus => policies.getBucketPolicyStatus(request, context)
      case Operation.GetPublicAccessBlock => blocks.getPublicAccessBlock(request, context)
      case Operation.PutPublicAccessBlock => blocks.putPublicAccessBlock(request, context)
      case Operation.DeletePublicAccessBlock => blocks.deletePublicAccessBlock(request, context)
      case Operation.GetBucketOwnershipControls => ownerships.getBucketOwnershipControls(request, context)
      case Operation.PutBucketOwnershipControls => ownerships.putBucketOwnershipControls(request, context)
      case Operation.DeleteBucketOwnershipControls => ownerships.deleteBucketOwnershipControls(request, context)
      case Operation.GetObjectLockConfiguration => locks.getObjectLockConfiguration(request, context)
      case Operation.PutObjectLockConfiguration => locks.putObjectLockConfiguration(request, context)
      case Operation.GetObjectRetention => locks.getObjectRetention(request, context)
      case Operation.PutObjectRetention => locks.putObjectRetention(request, context)
      case Operation.GetObjectLegalHold => locks.getObjectLegalHold(request, context)
      case Operation.PutObjectLegalHold => locks.putObjectLegalHold(request, context)

  private def errorResponse(error: S3Error, request: HttpRequest, requestId: String, hostId: String): HttpResponse =
    ErrorResponse(error, request.rawPath, requestId, hostId, headRequest = request.method == "HEAD")

  private def addCommonHeaders(response: HttpResponse, requestId: String, hostId: String): HttpResponse =
    val headers = response.headers
      .set("x-amz-request-id", requestId)
      .set("x-amz-id-2", hostId)
      .set("Date", S3Error.HttpDate.format(clock.instant()))
    response.copy(headers = headers)

object S3Handler:
  /** S3's default checksum, computed when a PutObject or UploadPart sends none: CRC64NVME (stored as a full-object
    * checksum; an upload's parts' combine into the object's).
    */
  private def defaultChecksum(operation: Operation): Option[ChecksumAlgorithm] = operation match
    case Operation.PutObject | Operation.UploadPart => Some(ChecksumAlgorithm.CRC64NVME)
    case _ => None


  private def newRequestId(): String =
    f"${ThreadLocalRandom.current().nextLong()}%016X"

  private def newId2(): String =
    val bytes = new Array[Byte](24)
    ThreadLocalRandom.current().nextBytes(bytes)
    Base64.getEncoder.encodeToString(bytes)

  private[s3] def xmlResponse(status: Int, bytes: Array[Byte]): HttpResponse =
    HttpResponse(status, Headers("Content-Type" -> "application/xml"), ByteStream(bytes), Some(bytes.length.toLong))
