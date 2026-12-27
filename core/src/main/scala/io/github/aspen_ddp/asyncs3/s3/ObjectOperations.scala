package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Anonymous
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{ByteRange, Checksum, ChecksumType, DeleteObjectRequest, GetObjectRequest,
  HeadObjectRequest, ObjectData, ObjectInfo, PutObjectRequest, StorageBackend}
import scala.concurrent.{ExecutionContext, Future}

/** The object operations: PutObject, GetObject, HeadObject and DeleteObject. */
final class ObjectOperations(backend: StorageBackend)(using ExecutionContext):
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
        metadata <- ObjectHeaders.metadata(headers)
      yield (length, acl, precondition, tags, metadata)
    checked match
      case Left(error) =>
        request.http.body.cancel()
        Future.failed(error)
      case Right((length, acl, precondition, tags, metadata)) =>
        val authorize = Authorization.ofWrite(request, context, precondition, acl, tags)
        backend
          .putObject(PutObjectRequest(authorize, bucket, key, length, request.http.body, context.digests,
            context.account, metadata, precondition, AclHeaders.toStore(acl), tags))
          .map: info =>
            val checksum = info.checksum.toSeq.flatMap(ObjectHeaders.checksumHeaders(_, info.partsCount))
            val headers = (("ETag" -> s"\"${info.etag}\"") +: checksum) ++ ObjectHeaders.expirationHeader(info)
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
    read.hiding(backend.getObject(GetObjectRequest(read.authorize, bucket, key, chooser, partNumber = partNumber)))
      .flatMap: data =>
        if read.isJudged then
          Future.successful(data)
        else
          data.body.cancel()
          Future.failed(S3Error.AccessDenied())

  /** The read of the request's object, for GetObject and HeadObject. */
  private def judgedRead(request: S3Request, context: RequestContext): JudgedRead =
    val (_, key) = objectOf(request)
    JudgedRead(context.requester, key, Authorization.expectedOwners(request))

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
        read.hiding(backend.headObject(HeadObjectRequest(read.authorize, bucket, key))).flatMap: info =>
          read.found(info).flatMap(_ => select(request.http.headers, info)) match
            case Left(error) => Future.failed(error)
            case Right(range) =>
              val length = range.fold(info.size)(_.length)
              val headers = describe(request, read, info, range).set("Content-Length", length.toString)
              Future.successful(HttpResponse(range.fold(200)(_ => 206), headers))

  def deleteObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val checked =
      for
        _ <- versionCheck(request.query)
        condition <- DeleteConditions.fromHeaders(request.http.headers)
      yield condition
    checked match
      case Left(error) => Future.failed(error)
      case Right(condition) =>
        val authorize = Authorization.ofRequest(request, context, Authorization.deleting(condition)*)
        backend.deleteObject(DeleteObjectRequest(authorize, bucket, key, condition = condition))
          .map(_ => HttpResponse(204))

  /** The conditions, then the range: `Right(None)` serves the whole object. */
  private def select(headers: Headers, info: ObjectInfo): Either[S3Error, Option[ByteRange]] =
    Preconditions.check(headers, info).flatMap: _ =>
      headers.get("Range").flatMap(h => RangeRequest.parse(h).map(_.resolve(info.size, h))) match
        case None => Right(None)
        case Some(resolved) => resolved.map(Some(_))

  /** The headers of an object that `read` has found. Among them are its expiration, if it has one, and the number of
    * its tags, if it has any and the requester may read them. A part read (`partNumber`) shows `partChecksum` in
    * checksum mode, with the object's checksum type (s3-tests `multipart_checksum_3parts_helper`); any other `206` shows
    * no checksum.
    */
  private def describe(request: S3Request, read: JudgedRead, info: ObjectInfo, range: Option[ByteRange],
    partNumber: Option[Int] = None, partChecksum: Option[Checksum] = None): Headers =
    val checksumMode = request.http.headers.get("x-amz-checksum-mode").exists(_.trim.equalsIgnoreCase("ENABLED"))
    val described = ObjectHeaders.describe(info, request.query, withChecksum = checksumMode && range.isEmpty)
    val expiring = Headers(described.entries ++ ObjectHeaders.expirationHeader(info))
    val headers =
      if info.tags.isEmpty || !read.maySeeTags then expiring
      else expiring.set("x-amz-tagging-count", info.tags.size.toString)
    val withRange = range.fold(headers)(r => headers.set("Content-Range", s"bytes ${r.first}-${r.last}/${info.size}"))
    val withCount =
      partNumber.flatMap(_ => info.partsCount).fold(withRange)(n => withRange.set("x-amz-mp-parts-count", n.toString))
    partChecksum.filter(_ => checksumMode && partNumber.isDefined).fold(withCount): c =>
      val kind = MultipartOperations.typeName(info.checksum.fold(ChecksumType.FullObject)(_.checksumType))
      withCount.set(c.algorithm.headerName, c.base64).set("x-amz-checksum-type", kind)

  /** The checks of the `response-*` overrides, which an unsigned request may not send, and of the version; then the
    * part to read, if any (never together with a `Range`).
    */
  private def readChecks(request: S3Request, context: RequestContext): Either[S3Error, Option[Int]] =
    for
      _ <- Either.cond(context.requester != Anonymous || !ObjectHeaders.overrides(request.query), (),
        S3Error.InvalidRequest("Request specific response headers cannot be used for anonymous GET requests."))
      _ <- versionCheck(request.query)
      partNumber <-
        if !request.query.contains("partNumber") then Right(None)
        else MultipartOperations.parsePartNumber(request.query.get("partNumber")).map(Some(_))
      _ <- Either.cond(partNumber.isEmpty || !request.http.headers.contains("Range"), (),
        S3Error.InvalidRequest("Cannot specify both Range header and partNumber query parameter"))
    yield partNumber

object ObjectOperations:
  /** S3's largest single PUT: 5 GiB. */
  val MaxPutBytes: Long = 5L << 30

  /** `versionId=null` names the current object of an unversioned bucket; any other version is invalid. */
  private[s3] def versionCheck(query: QueryParams): Either[S3Error, Unit] =
    query.get("versionId") match
      case Some(v) if v != "null" =>
        Left(S3Error.InvalidArgument("Invalid version id specified", Some("versionId" -> v)))
      case _ => Right(())
