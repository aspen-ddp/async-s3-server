package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Anonymous
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{ByteRange, Checksum, ChecksumType, DeleteObjectRequest, GetObjectRequest,
  HeadObjectRequest, ObjectData, ObjectInfo, PutObjectRequest, StorageBackend}
import java.time.Clock
import scala.concurrent.{ExecutionContext, Future}

/** The object operations: PutObject, GetObject, HeadObject and DeleteObject. `clock` judges the retention dates that
  * writes send.
  */
final class ObjectOperations(backend: StorageBackend, clock: Clock)(using ExecutionContext):
  import ObjectOperations.*

  private def objectOf(request: S3Request): (String, String) = request.resource match
    case Resource.Object(bucket, key) => (bucket, key)
    case other => throw IllegalArgumentException(s"not an object: $other")

  def putObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val headers = request.http.headers
    val checked =
      for
        length <- context.contentLength.toRight(S3Error.MissingContentLength())
        _ <- Either.cond(length <= MaxPutBytes, (), S3Error.EntityTooLarge(length, MaxPutBytes))
        _ <- ObjectHeaders.refused(headers).toLeft(())
        acl <- AclHeaders.parse(headers, onObject = true)
        precondition <- ObjectHeaders.writePrecondition(headers)
        tags <- TagHeader.parse(headers)
        lock <- ObjectLockHeaders.asked(headers, clock.instant())
        metadata <- ObjectHeaders.metadata(headers)
      yield (length, acl, precondition, tags, lock, metadata)
    checked match
      case Left(error) =>
        request.http.body.cancel()
        Future.failed(error)
      case Right((length, acl, precondition, tags, lock, metadata)) =>
        val authorize = Authorization.ofWrite(request, context, precondition, acl, tags, lock)
        unnamed(request)(backend
          .putObject(PutObjectRequest(authorize, bucket, key, length, request.http.body, context.digests,
            context.account, metadata, precondition, AclHeaders.toStore(acl), tags, lock)))
          .map: info =>
            val checksum = info.checksum.toSeq.flatMap(ObjectHeaders.checksumHeaders(_, info.partsCount))
            val headers = (("ETag" -> s"\"${info.etag}\"") +: checksum) ++ ObjectHeaders.expirationHeader(info) ++
              ObjectHeaders.writtenVersionHeader(info.versionId)
            HttpResponse(200, Headers(headers.toVector))

  def getObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    readChecks(request, context) match
      case Left(error) => Future.failed(error)
      case Right(partNumber) =>
        val read = judgedRead(request, context)
        getPart(request, read, partNumber).map: data =>
          val length = data.range.fold(data.info.size)(_.length)
          val headers = describe(request, read, data.info, data.range, partNumber, data.partChecksum)
          HttpResponse(data.range.fold(200)(_ => 206), headers, data.body, Some(length))

  /** GetObject, as `read`, of the part `partNumber` when set: then `select` checks the conditions only. The object's
    * info is judged before either; what a backend answers without having had it judged is refused, its body cancelled.
    */
  private def getPart(request: S3Request, read: JudgedRead, partNumber: Option[Int]): Future[ObjectData] =
    val (bucket, key) = objectOf(request)
    val headers = request.http.headers
    def chooser(info: ObjectInfo): Either[S3Error, Option[ByteRange]] =
      read.found(info).flatMap: _ =>
        partNumber match
          case None => select(headers, info)
          case Some(_) => Preconditions.check(headers, info).map(_ => None)
    val get = GetObjectRequest(read.authorize, bucket, key, chooser, versionIdOf(request), partNumber)
    read.hiding(backend.getObject(get))
      .flatMap: data =>
        if read.isJudged then
          Future.successful(data)
        else
          data.body.cancel()
          Future.failed(S3Error.AccessDenied())

  /** The read of the request's object, for GetObject and HeadObject. */
  private def judgedRead(request: S3Request, context: RequestContext): JudgedRead =
    val (_, key) = objectOf(request)
    JudgedRead(context.requester, key, Authorization.expectedOwners(request), versionId = versionIdOf(request))

  def headObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    readChecks(request, context) match
      case Left(error) => Future.failed(error)
      case Right(Some(n)) =>
        // The part's extent is known only to the backend's read; the bytes are not wanted.
        val read = judgedRead(request, context)
        getPart(request, read, Some(n)).map: data =>
          data.body.cancel()
          val length = data.range.fold(data.info.size)(_.length)
          val headers = describe(request, read, data.info, data.range, Some(n), data.partChecksum)
            .set("Content-Length", length.toString)
          HttpResponse(data.range.fold(200)(_ => 206), headers)
      case Right(None) =>
        val (bucket, key) = objectOf(request)
        val read = judgedRead(request, context)
        val asked = HeadObjectRequest(read.authorize, bucket, key, versionIdOf(request))
        read.hiding(backend.headObject(asked)).flatMap: info =>
          read.found(info).flatMap(_ => select(request.http.headers, info)) match
            case Left(error) => Future.failed(error)
            case Right(range) =>
              val length = range.fold(info.size)(_.length)
              val headers = describe(request, read, info, range).set("Content-Length", length.toString)
              Future.successful(HttpResponse(range.fold(200)(_ => 206), headers))

  def deleteObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    DeleteConditions.fromHeaders(request.http.headers) match
      case Left(error) => Future.failed(error)
      case Right(condition) =>
        val versionId = versionIdOf(request)
        val actions = Authorization.deleting(condition).map(Authorization.ofVersion(_, versionId))
        val authorize = Authorization.ofRequest(request, context, actions*)
        val bypass = ObjectLockHeaders.bypass(request.http.headers, context.requester)
        unnamed(request)(
          backend.deleteObject(DeleteObjectRequest(authorize, bucket, key, versionId, condition, bypass)))
          .map: done =>
            val marker = Option.when(done.deleteMarker)("x-amz-delete-marker" -> "true")
            HttpResponse(204, Headers((marker.toSeq ++ ObjectHeaders.versionHeader(done.versionId)).toVector))

  /** The conditions, then the range: `Right(None)` serves the whole object. */
  private def select(headers: Headers, info: ObjectInfo): Either[S3Error, Option[ByteRange]] =
    Preconditions.check(headers, info).flatMap: _ =>
      headers.get("Range").flatMap(h => RangeRequest.parse(h).map(_.resolve(info.size, h))) match
        case None => Right(None)
        case Some(resolved) => resolved.map(Some(_))

  /** The headers of an object that `read` has found. Among them are its expiration, if it has one, and, if the
    * requester may see them, the number of its tags, if it has any, its retention and its legal hold. A part read
    * (`partNumber`) shows `partChecksum` in checksum mode, with the object's checksum type (s3-tests
    * `multipart_checksum_3parts_helper`); any other `206` shows no checksum.
    */
  private def describe(request: S3Request, read: JudgedRead, info: ObjectInfo, range: Option[ByteRange],
    partNumber: Option[Int] = None, partChecksum: Option[Checksum] = None): Headers =
    val checksumMode = request.http.headers.get("x-amz-checksum-mode").exists(_.trim.equalsIgnoreCase("ENABLED"))
    val described = ObjectHeaders.describe(info, request.query, withChecksum = checksumMode && range.isEmpty)
    val expiring = Headers(described.entries ++ ObjectHeaders.expirationHeader(info) ++
      ObjectHeaders.versionHeader(info.versionId) ++ ObjectLockHeaders.shown(read.visible(info.lock)))
    val headers =
      if info.tags.isEmpty || !read.maySeeTags then expiring
      else expiring.set("x-amz-tagging-count", info.tags.size.toString)
    val withRange = range.fold(headers)(r => headers.set("Content-Range", s"bytes ${r.first}-${r.last}/${info.size}"))
    val withCount =
      partNumber.flatMap(_ => info.partsCount).fold(withRange)(n => withRange.set("x-amz-mp-parts-count", n.toString))
    partChecksum.filter(_ => checksumMode && partNumber.isDefined).fold(withCount): c =>
      val kind = MultipartOperations.typeName(info.checksum.fold(ChecksumType.FullObject)(_.checksumType))
      withCount.set(c.algorithm.headerName, c.base64).set("x-amz-checksum-type", kind)

  /** The check of the `response-*` overrides, which an unsigned request may not send; then the part to read, if any
    * (never together with a `Range`).
    */
  private def readChecks(request: S3Request, context: RequestContext): Either[S3Error, Option[Int]] =
    for
      _ <- Either.cond(context.requester != Anonymous || !ObjectHeaders.overrides(request.query), (),
        S3Error.InvalidRequest("Request specific response headers cannot be used for anonymous GET requests."))
      partNumber <-
        if !request.query.contains("partNumber") then Right(None)
        else MultipartOperations.parsePartNumber(request.query.get("partNumber")).map(Some(_))
      _ <- Either.cond(partNumber.isEmpty || !request.http.headers.contains("Range"), (),
        S3Error.InvalidRequest("Cannot specify both Range header and partNumber query parameter"))
    yield partNumber

object ObjectOperations:
  /** S3's largest single PUT: 5 GiB. */
  val MaxPutBytes: Long = 5L << 30

  /** The version the request names, as sent: the backend judges it, the empty one included */
  private[s3] def versionIdOf(request: S3Request): Option[String] = request.query.get("versionId")

  /** `call`, for anything but a GET or HEAD of an object, which alone tell of a delete marker: a missing key names
    * none, and a marker named by its id does not allow the request's method.
    */
  private[s3] def unnamed[T](request: S3Request)(call: => Future[T])(using ExecutionContext): Future[T] =
    Future.delegate(call).recoverWith:
      case missing @ S3Error.NoSuchKey(_, _, Some(_)) => Future.failed(missing.copy(marker = None))
      case _: S3Error.DeleteMarkerRead =>
        Future.failed(S3Error.MethodNotAllowed(request.http.method, "DeleteMarker"))
