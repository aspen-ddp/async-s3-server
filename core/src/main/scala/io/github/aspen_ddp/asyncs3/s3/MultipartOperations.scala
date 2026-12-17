package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{AbortUploadRequest, ChecksumType, CreateUploadRequest, Multipart,
  StorageBackend, UploadPartRequest}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.util.Locale
import scala.concurrent.{ExecutionContext, Future}

/** The multipart upload operations: CreateMultipartUpload, UploadPart, CompleteMultipartUpload,
  * AbortMultipartUpload, ListParts and ListMultipartUploads.
  */
final class MultipartOperations(backend: StorageBackend)(using ExecutionContext):
  import MultipartOperations.*

  private def objectOf(request: S3Request): (String, String) = request.resource match
    case Resource.Object(bucket, key) => (bucket, key)
    case other => throw IllegalArgumentException(s"not an object: $other")

  private def uploadIdOf(request: S3Request): String = request.query.get("uploadId").getOrElse("")

  def createMultipartUpload(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val headers = request.http.headers
    val checked =
      for
        _ <- ObjectHeaders.refused(headers).toLeft(())
        metadata <- ObjectHeaders.metadata(headers)
        checksum <- checksumConfig(headers)
      yield (metadata, checksum)
    checked match
      case Left(error) => Future.failed(error)
      case Right((metadata, checksum)) =>
        backend
          .createMultipartUpload(CreateUploadRequest(bucket, key, context.accessKeyId, metadata, checksum.map(_._1),
            checksum.map(_._2)))
          .map: upload =>
            val w = XmlWriter()
            w.open("InitiateMultipartUploadResult", "xmlns" -> XmlWriter.S3Namespace)
            w.leaf("Bucket", bucket).leaf("Key", upload.key).leaf("UploadId", upload.uploadId)
            w.close()
            val response = S3Handler.xmlResponse(200, w.toBytes)
            checksum.fold(response): (alg, kind) =>
              response.copy(headers = response.headers
                .set("x-amz-checksum-algorithm", alg.name)
                .set("x-amz-checksum-type", typeName(kind)))

  def uploadPart(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val headers = request.http.headers
    val checked =
      for
        partNumber <- parsePartNumber(request.query.get("partNumber"))
        length <- context.contentLength.toRight(S3Error.MissingContentLength())
        _ <- Either.cond(length <= Multipart.MaxPartSize, (), S3Error.EntityTooLarge(length, Multipart.MaxPartSize))
        _ <- refusedPartHeader(headers).toLeft(())
      yield (partNumber, length)
    checked match
      case Left(error) =>
        request.http.body.cancel()
        Future.failed(error)
      case Right((partNumber, length)) =>
        backend
          .uploadPart(UploadPartRequest(bucket, key, uploadIdOf(request), partNumber, length, request.http.body,
            context.digests))
          .map: part =>
            val checksum = part.checksum.map(c => c.algorithm.headerName -> c.base64)
            HttpResponse(200, Headers((("ETag" -> s"\"${part.etag}\"") +: checksum.toSeq).toVector))

  def abortMultipartUpload(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    backend.abortMultipartUpload(AbortUploadRequest(bucket, key, uploadIdOf(request))).map(_ => HttpResponse(204))

object MultipartOperations:

  /** `partNumber`: digits only, 1 to 10000; anything else (absent too) is `InvalidArgument`. */
  private[s3] def parsePartNumber(value: Option[String]): Either[S3Error, Int] =
    value.filter(v => v.nonEmpty && v.forall(c => c >= '0' && c <= '9')).flatMap(_.toIntOption)
      .filter(n => n >= 1 && n <= Multipart.MaxPartNumber)
      .toRight(S3Error.InvalidArgument("Part number must be an integer between 1 and 10000, inclusive",
        Some("partNumber" -> value.getOrElse(""))))

  private[s3] def typeName(kind: ChecksumType): String = kind match
    case ChecksumType.FullObject => "FULL_OBJECT"
    case ChecksumType.Composite => "COMPOSITE"

  private val Crcs = Set(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC32C, ChecksumAlgorithm.CRC64NVME)

  /** The upload's checksum algorithm and type from `x-amz-checksum-algorithm` and `x-amz-checksum-type`, with the
    * type's default (CRC64NVME full object, the others composite).
    */
  private def checksumConfig(headers: Headers): Either[S3Error, Option[(ChecksumAlgorithm, ChecksumType)]] =
    val algorithm = headers.get("x-amz-checksum-algorithm").map(_.trim)
    val kind = headers.get("x-amz-checksum-type").map(_.trim.toUpperCase(Locale.ROOT))
    for
      alg <- algorithm match
        case None => Right(None)
        case Some(a) => ChecksumAlgorithm.fromName(a).map(Some(_)).toRight(S3Error.InvalidRequest(
          "Checksum algorithm provided is unsupported. Please try again with any of the valid types: " +
            "[CRC32, CRC32C, CRC64NVME, SHA1, SHA256]"))
      parsedKind <- kind match
        case None => Right(None)
        case Some("COMPOSITE") => Right(Some(ChecksumType.Composite))
        case Some("FULL_OBJECT") => Right(Some(ChecksumType.FullObject))
        case Some(_) => Left(S3Error.InvalidRequest("Value for x-amz-checksum-type header is invalid."))
      result <- (alg, parsedKind) match
        case (None, None) => Right(None)
        case (None, Some(_)) => Left(S3Error.InvalidRequest(
          "The x-amz-checksum-type header can only be used with the x-amz-checksum-algorithm header."))
        case (Some(a), k) =>
          val resolved = k.getOrElse(if a == ChecksumAlgorithm.CRC64NVME then ChecksumType.FullObject
            else ChecksumType.Composite)
          val supported = resolved match
            case ChecksumType.FullObject => Crcs.contains(a)
            case ChecksumType.Composite => a != ChecksumAlgorithm.CRC64NVME
          if supported then Right(Some(a -> resolved))
          else Left(S3Error.InvalidRequest(
            s"The ${a.name} checksum algorithm does not support the ${typeName(resolved)} checksum type."))
    yield result

  /** Server-side encryption (SSE-C included) is a later phase. */
  private def refusedPartHeader(headers: Headers): Option[S3Error] =
    headers.entries.iterator.map(_._1.toLowerCase(Locale.ROOT)).find(_.startsWith("x-amz-server-side-encryption"))
      .map(n => S3Error.NotImplemented(s"The $n header is not implemented"))
