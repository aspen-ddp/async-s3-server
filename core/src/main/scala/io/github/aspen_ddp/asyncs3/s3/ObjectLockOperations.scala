package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{Authorize, GetObjectLockConfigurationRequest, HeadBucketRequest,
  HeadObjectRequest, ObjectLock, PutObjectLegalHoldRequest, PutObjectLockConfigurationRequest,
  PutObjectRetentionRequest, StorageBackend}
import scala.concurrent.{ExecutionContext, Future}

/** The calls of Object Lock: Get and PutObjectLockConfiguration of a bucket, and Get and PutObjectRetention and Get and
  * PutObjectLegalHold of an object's version. The last four are refused in a bucket without Object Lock
  * (`InvalidRequest`), once the requester's rights are judged.
  */
final class ObjectLockOperations(backend: StorageBackend)(using ExecutionContext):

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")

  private def objectOf(request: S3Request): (String, String) = request.resource match
    case Resource.Object(bucket, key) => (bucket, key)
    case other => throw IllegalArgumentException(s"not an object: $other")

  def getObjectLockConfiguration(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.GetBucketObjectLockConfiguration)
    backend.getObjectLockConfiguration(GetObjectLockConfigurationRequest(authorize, name)).flatMap:
      case Some(configuration) =>
        Future.successful(S3Handler.xmlResponse(200, ObjectLockConfigurationDocument.render(configuration)))
      case None => Future.failed(S3Error.ObjectLockConfigurationNotFoundError(name))

  /** The bucket is checked before the body is read, and again by the backend as it takes the configuration. */
  def putObjectLockConfiguration(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketObjectLockConfiguration)
    for
      _ <- backend.headBucket(HeadBucketRequest(authorize, name))
      body <- SmallBody.read(request, context, ObjectLockConfigurationDocument.MaxBytes, S3Error.MalformedXML())
      configuration <- ObjectLockConfigurationDocument.parse(body).fold(Future.failed, Future.successful)
      _ <- backend.putObjectLockConfiguration(PutObjectLockConfigurationRequest(authorize, name, configuration))
    yield HttpResponse(200)

  def getObjectRetention(request: S3Request, context: RequestContext): Future[HttpResponse] =
    show(request, context, S3Action.GetObjectRetention)(_.retention.map(RetentionDocument.render))

  def getObjectLegalHold(request: S3Request, context: RequestContext): Future[HttpResponse] =
    show(request, context, S3Action.GetObjectLegalHold)(_.hold.map(LegalHoldDocument.render))

  /** Answers the document that `render` makes of the version's lock; `None` if it never had what is asked for. */
  private def show(request: S3Request, context: RequestContext, action: S3Action)(
    render: ObjectLock => Option[Array[Byte]]): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val versionId = ObjectOperations.versionIdOf(request)
    val read = JudgedRead(context.requester, key, Authorization.expectedOwners(request), Set(action), versionId)
    val head = HeadObjectRequest(Authorization.alsoTakingLocks(read.authorize), bucket, key, versionId)
    ObjectOperations.unnamed(request)(read.hiding(backend.headObject(head))).flatMap: info =>
      read.found(info).flatMap(_ => render(info.lock).toRight(S3Error.NoSuchObjectLockConfiguration())) match
        case Left(error) => Future.failed(error)
        case Right(document) =>
          Future.successful(ObjectHeaders.versioned(S3Handler.xmlResponse(200, document), info.versionId))

  /** The backend judges the retention, its date too, on the one it replaces. */
  def putObjectRetention(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val bypass = ObjectLockHeaders.bypass(request.http.headers, context.requester)
    change(request, context, S3Action.PutObjectRetention, RetentionDocument.MaxBytes, RetentionDocument.parse)(
      _ => S3Action.PutObjectRetention): (authorize, versionId, retention) =>
      backend.putObjectRetention(
        PutObjectRetentionRequest(authorize, bucket, key, retention, bypass, versionId))

  /** The right to set a hold is checked before the body is read; what lifting one needs beyond that, once the body has
    * told that it does.
    */
  def putObjectLegalHold(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    change(request, context, S3Action.PutObjectLegalHold, LegalHoldDocument.MaxBytes, LegalHoldDocument.parse)(
      Authorization.holding): (authorize, versionId, hold) =>
      backend.putObjectLegalHold(PutObjectLegalHoldRequest(authorize, bucket, key, hold, versionId))

  /** The object is read first, for who has the right to `first`, then the body. Then the backend makes the change that
    * the body asks for, checked again, for the right that `needs` says.
    */
  private def change[A](request: S3Request, context: RequestContext, first: S3Action, maxBytes: Long,
    parse: Array[Byte] => Either[S3Error, A])(needs: A => S3Action)(
    make: (Authorize, Option[String], A) => Future[Option[String]]): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val versionId = ObjectOperations.versionIdOf(request)
    def called[T](action: S3Action)(call: Authorize => Future[T]): Future[T] =
      val seen = SeenAccess(Authorization.alsoTakingLocks(Authorization.ofRequest(request, context, action)))
      ObjectOperations.unnamed(request)(seen.hidingVersion(context.requester, key)(call(seen.authorize)))
    for
      _ <- called(first)(authorize => backend.headObject(HeadObjectRequest(authorize, bucket, key, versionId)))
      body <- SmallBody.read(request, context, maxBytes, S3Error.MalformedXML())
      asked <- parse(body).fold(Future.failed, Future.successful)
      changed <- called(needs(asked))(make(_, versionId, asked))
    yield ObjectHeaders.versioned(HttpResponse(200), changed)
