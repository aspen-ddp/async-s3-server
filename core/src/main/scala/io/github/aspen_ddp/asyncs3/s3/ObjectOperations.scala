package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{ByteRange, DeleteObjectRequest, GetObjectRequest, HeadObjectRequest,
  ObjectInfo, PutObjectRequest, StorageBackend, WritePrecondition}
import java.util.Locale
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
        _ <- refusedHeader(headers).toLeft(())
        precondition <- writePrecondition(headers)
        metadata <- ObjectHeaders.metadata(headers)
      yield (length, precondition, metadata)
    checked match
      case Left(error) =>
        request.http.body.cancel()
        Future.failed(error)
      case Right((length, precondition, metadata)) =>
        backend
          .putObject(PutObjectRequest(bucket, key, length, request.http.body, context.digests, context.accessKeyId,
            metadata, precondition))
          .map: info =>
            val checksum = info.checksum.toSeq.flatMap(ObjectHeaders.checksumHeaders(_, info.partsCount))
            HttpResponse(200, Headers((("ETag" -> s"\"${info.etag}\"") +: checksum).toVector))

  def getObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    readChecks(request) match
      case Left(error) => Future.failed(error)
      case Right(()) =>
        val headers = request.http.headers
        backend.getObject(GetObjectRequest(bucket, key, info => select(headers, info))).map: data =>
          val length = data.range.fold(data.info.size)(_.length)
          HttpResponse(data.range.fold(200)(_ => 206), describe(request, data.info, data.range), data.body, Some(length))

  def headObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    readChecks(request) match
      case Left(error) => Future.failed(error)
      case Right(()) =>
        backend.headObject(HeadObjectRequest(bucket, key)).flatMap: info =>
          select(request.http.headers, info) match
            case Left(error) => Future.failed(error)
            case Right(range) =>
              val length = range.fold(info.size)(_.length)
              val headers = describe(request, info, range).set("Content-Length", length.toString)
              Future.successful(HttpResponse(range.fold(200)(_ => 206), headers))

  def deleteObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val checked =
      for
        _ <- versionCheck(request.query)
        _ <- Either.cond(!request.http.headers.contains("If-Match"), (),
          S3Error.NotImplemented("Conditional deletes are not implemented"))
      yield ()
    checked match
      case Left(error) => Future.failed(error)
      case Right(()) => backend.deleteObject(DeleteObjectRequest(bucket, key)).map(_ => HttpResponse(204))

  /** The conditions, then the range: `Right(None)` serves the whole object. */
  private def select(headers: Headers, info: ObjectInfo): Either[S3Error, Option[ByteRange]] =
    Preconditions.check(headers, info).flatMap: _ =>
      headers.get("Range").flatMap(h => RangeRequest.parse(h).map(_.resolve(info.size, h))) match
        case None => Right(None)
        case Some(resolved) => resolved.map(Some(_))

  private def describe(request: S3Request, info: ObjectInfo, range: Option[ByteRange]): Headers =
    val checksumMode = request.http.headers.get("x-amz-checksum-mode").exists(_.trim.equalsIgnoreCase("ENABLED"))
    val headers = ObjectHeaders.describe(info, request.query, withChecksum = checksumMode && range.isEmpty)
    range.fold(headers)(r => headers.set("Content-Range", s"bytes ${r.first}-${r.last}/${info.size}"))

  private def readChecks(request: S3Request): Either[S3Error, Unit] =
    for
      _ <- versionCheck(request.query)
      _ <- Either.cond(!request.query.contains("partNumber"), (),
        S3Error.NotImplemented("Reading a part (partNumber) is not implemented"))
    yield ()

object ObjectOperations:
  /** S3's largest single PUT: 5 GiB. */
  val MaxPutBytes: Long = 5L << 30

  private val RefusedPrefixes = Seq("x-amz-server-side-encryption", "x-amz-object-lock-")
  private val RefusedNames = Seq("x-amz-tagging", "x-amz-website-redirect-location")

  /** Later-phase PUT headers: encryption, tagging, Object Lock, website redirects. */
  private def refusedHeader(headers: Headers): Option[S3Error] =
    headers.entries.iterator.map(_._1.toLowerCase(Locale.ROOT))
      .find(n => RefusedNames.contains(n) || RefusedPrefixes.exists(n.startsWith))
      .map(n => S3Error.NotImplemented(s"The $n header is not implemented"))

  /** `If-Match` and `If-None-Match: *` become the backend's precondition (Phase 2); another `If-None-Match` is
    * refused here.
    */
  private def writePrecondition(headers: Headers): Either[S3Error, Option[WritePrecondition]] =
    (headers.get("If-Match"), headers.get("If-None-Match")) match
      case (_, Some(v)) if v.trim != "*" => Left(S3Error.NotImplemented("If-None-Match other than * is not implemented"))
      case (_, Some(_)) => Right(Some(WritePrecondition.IfNoneMatch))
      case (Some(v), None) => Right(Some(WritePrecondition.IfMatch(Preconditions.unquote(v.trim))))
      case (None, None) => Right(None)

  /** `versionId=null` names the current object of an unversioned bucket; any other version is invalid. */
  private def versionCheck(query: QueryParams): Either[S3Error, Unit] =
    query.get("versionId") match
      case Some(v) if v != "null" =>
        Left(S3Error.InvalidArgument("Invalid version id specified", Some("versionId" -> v)))
      case _ => Right(())
