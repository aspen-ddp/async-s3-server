package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{AbortUploadRequest, BucketAccess, Checksum, ChecksumType,
  CompleteUploadRequest, CompletedPart, CreateUploadRequest, ListPartsRequest, ListUploadsRequest, Multipart,
  ObjectInfo, ObjectLock, ObjectTags, StorageBackend, UploadInfo, UploadPartRequest}
import io.github.aspen_ddp.asyncs3.xml.{XmlReader, XmlWriter}
import java.time.Clock
import java.util.Locale
import scala.concurrent.{ExecutionContext, Future}

/** The multipart upload operations: CreateMultipartUpload, UploadPart, CompleteMultipartUpload,
  * AbortMultipartUpload, ListParts and ListMultipartUploads. `clock` judges the retention date that an upload is begun
  * with.
  */
final class MultipartOperations(backend: StorageBackend, clock: Clock, publicEndpoint: Option[String] = None)(
  using ExecutionContext):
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
        acl <- AclHeaders.parse(headers, onObject = true)
        tags <- TagHeader.parse(headers)
        lock <- ObjectLockHeaders.asked(headers, clock.instant())
        metadata <- ObjectHeaders.metadata(headers)
        checksum <- checksumConfig(headers)
      yield (acl, tags, lock, metadata, checksum)
    checked match
      case Left(error) => Future.failed(error)
      case Right((acl, tags, lock, metadata, checksum)) =>
        // The ACL and the lock are judged here alone: the completed object gets them whatever the bucket's settings
        // and the time are by then.
        val authorize = Authorization.ofWrite(request, context, None, acl, tags, lock)
        backend
          .createMultipartUpload(CreateUploadRequest(authorize, bucket, key, context.account, metadata,
            checksum.map(_._1), checksum.map(_._2), AclHeaders.toStore(acl), tags, lock))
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
        val authorize = Authorization.ofRequest(request, context, S3Action.PutObject)
        backend
          .uploadPart(UploadPartRequest(authorize, bucket, key, uploadIdOf(request), partNumber, length,
            request.http.body, context.digests))
          .map: part =>
            val checksum = part.checksum.map(c => c.algorithm.headerName -> c.base64)
            HttpResponse(200, Headers((("ETag" -> s"\"${part.etag}\"") +: checksum.toSeq).toVector))

  def completeMultipartUpload(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val headers = request.http.headers
    for
      // A body declared too long is refused before any of it is read.
      _ <- if context.contentLength.exists(_ > MaxCompleteBytes) then Future.failed(S3Error.MalformedXML())
        else Future.unit
      body <- ByteStream.readAll(request.http.body, MaxCompleteBytes)
        .recoverWith { case _: BodyTooLarge => Future.failed(S3Error.MalformedXML()) }
      _ <- context.digests
      parsed <- (
        for
          parts <- parseParts(body)
          checksum <- objectChecksum(headers)
          objectSize <- parseObjectSize(headers)
          checksumType <- parseChecksumType(headers)
          precondition <- ObjectHeaders.writePrecondition(headers)
        yield CompleteUploadRequest(
          Authorization.ofWrite(request, context, precondition, None, ObjectTags.Empty, ObjectLock.None), bucket, key,
          uploadIdOf(request), parts, precondition, checksum, objectSize, checksumType)
      ).fold(Future.failed, Future.successful)
      info <- ObjectOperations.unnamed(request)(backend.completeMultipartUpload(parsed))
    yield
      val w = XmlWriter()
      w.open("CompleteMultipartUploadResult", "xmlns" -> XmlWriter.S3Namespace)
      // The Host as sent goes with the path as sent: either may name the bucket. A public endpoint is no bucket's.
      val location = publicEndpoint match
        case Some(endpoint) => endpoint.stripSuffix("/") + request.http.rawPath
        case None => "http://" + headers.get("Host").getOrElse("") + request.received.rawPath
      w.leaf("Location", location)
      w.leaf("Bucket", bucket).leaf("Key", key).leaf("ETag", "\"" + info.etag + "\"")
      checksumResult(w, info)
      w.close()
      val response = S3Handler.xmlResponse(200, w.toBytes)
      response.copy(headers = Headers(response.headers.entries ++ ObjectHeaders.expirationHeader(info) ++
        ObjectHeaders.writtenVersionHeader(info.versionId)))

  def listParts(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val q = request.query
    val parsed =
      for
        maxParts <- ListOperations.parseCount("max-parts", q.get("max-parts"))
        marker <- parseMarker("part-number-marker", q.get("part-number-marker"))
      yield (maxParts, marker)
    parsed match
      case Left(error) => Future.failed(error)
      case Right((maxParts, marker)) =>
        val seen = SeenAccess(Authorization.ofRequest(request, context, S3Action.ListMultipartUploadParts))
        val list = ListPartsRequest(seen.authorize, bucket, key, uploadIdOf(request), marker, maxParts)
        backend.listParts(list).map: r =>
          val w = XmlWriter()
          w.open("ListPartsResult", "xmlns" -> XmlWriter.S3Namespace)
          w.leaf("Bucket", bucket).leaf("Key", key).leaf("UploadId", r.upload.uploadId)
          w.leaf("PartNumberMarker", marker.getOrElse(0).toString)
          r.parts.lastOption.foreach(p => w.leaf("NextPartNumberMarker", p.partNumber.toString))
          w.leaf("MaxParts", maxParts.toString).leaf("IsTruncated", r.truncated.toString)
          people(w, r.upload, seen.last)
          w.leaf("StorageClass", "STANDARD")
          checksumConfig(w, r.upload)
          for p <- r.parts do
            w.open("Part")
            w.leaf("PartNumber", p.partNumber.toString)
            w.leaf("LastModified", BucketOperations.IsoDate.format(p.lastModified))
            w.leaf("ETag", "\"" + p.etag + "\"").leaf("Size", p.size.toString)
            p.checksum.foreach(c => w.leaf("Checksum" + c.algorithm.name, c.base64))
            w.close()
          w.close()
          S3Handler.xmlResponse(200, w.toBytes)

  def listMultipartUploads(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val bucket = request.resource match
      case Resource.Bucket(name) => name
      case other => throw IllegalArgumentException(s"not a bucket: $other")
    val q = request.query
    val parsed =
      for
        maxUploads <- ListOperations.parseCount("max-uploads", q.get("max-uploads"))
        urlEncoded <- ListOperations.parseEncodingType(q.get("encoding-type"))
      yield (maxUploads, urlEncoded)
    parsed match
      case Left(error) => Future.failed(error)
      case Right((maxUploads, urlEncoded)) =>
        val prefix = q.get("prefix").getOrElse("")
        val delimiter = q.get("delimiter").filter(_.nonEmpty)
        val keyMarker = q.get("key-marker").filter(_.nonEmpty)
        // AWS ignores upload-id-marker without key-marker.
        val uploadIdMarker = keyMarker.flatMap(_ => q.get("upload-id-marker").filter(_.nonEmpty))
        val seen = SeenAccess(Authorization.ofRequest(request, context, S3Action.ListBucketMultipartUploads))
        backend
          .listMultipartUploads(ListUploadsRequest(seen.authorize, bucket, prefix, delimiter, keyMarker,
            uploadIdMarker, maxUploads))
          .map: r =>
            val access = seen.last
            val w = ListOperations.Writer(urlEncoded)
            w.open("ListMultipartUploadsResult", "xmlns" -> XmlWriter.S3Namespace)
            w.leaf("Bucket", bucket)
            w.encoded("KeyMarker", keyMarker.getOrElse(""))
            w.leaf("UploadIdMarker", uploadIdMarker.getOrElse(""))
            if r.truncated then
              r.nextAfterKey.foreach(w.encoded("NextKeyMarker", _))
              r.nextAfterUploadId.foreach(w.leaf("NextUploadIdMarker", _))
            delimiter.foreach(w.encoded("Delimiter", _))
            w.encoded("Prefix", prefix)
            w.leaf("MaxUploads", maxUploads.toString).leaf("IsTruncated", r.truncated.toString)
            for u <- r.uploads do
              w.open("Upload")
              w.encoded("Key", u.key).leaf("UploadId", u.uploadId)
              people(w.xml, u, access)
              w.leaf("StorageClass", "STANDARD")
              w.leaf("Initiated", BucketOperations.IsoDate.format(u.initiated))
              for (alg, kind) <- u.checksumAlgorithm.zip(Multipart.checksumType(u)) do
                w.leaf("ChecksumAlgorithm", alg.name).leaf("ChecksumType", typeName(kind))
              w.close()
            for p <- r.commonPrefixes do
              w.open("CommonPrefixes").encoded("Prefix", p).close()
            if urlEncoded then w.leaf("EncodingType", "url")
            w.close()
            S3Handler.xmlResponse(200, w.toBytes)

  def abortMultipartUpload(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.AbortMultipartUpload)
    backend.abortMultipartUpload(AbortUploadRequest(authorize, bucket, key, uploadIdOf(request)))
      .map(_ => HttpResponse(204))

object MultipartOperations:
  /** The most CompleteMultipartUpload body read: 10000 parts with checksums, with room for XML escaping. */
  val MaxCompleteBytes: Long = 8L << 20
  /** The most elements parsed: `Part`, `PartNumber`, `ETag`, a checksum and a few more per part. */
  val MaxCompleteElements: Int = 8 * Multipart.MaxPartNumber


  /** `partNumber`: digits only, 1 to 10000; anything else (absent too) is `InvalidArgument`. */
  private[s3] def parsePartNumber(value: Option[String]): Either[S3Error, Int] =
    value.filter(v => v.nonEmpty && v.forall(c => c >= '0' && c <= '9')).flatMap(_.toIntOption)
      .filter(n => n >= 1 && n <= Multipart.MaxPartNumber)
      .toRight(S3Error.InvalidArgument("Part number must be an integer between 1 and 10000, inclusive",
        Some("partNumber" -> value.getOrElse(""))))

  /** A result document's `Checksum<ALG>` (with `-N` appended for a composite checksum of N parts) and
    * `ChecksumType`, of an object that has a checksum.
    */
  private[s3] def checksumResult(w: XmlWriter, info: ObjectInfo): Unit =
    for c <- info.checksum do
      val value = c.checksumType match
        case ChecksumType.Composite => c.base64 + info.partsCount.fold("")("-" + _)
        case ChecksumType.FullObject => c.base64
      w.leaf("Checksum" + c.algorithm.name, value).leaf("ChecksumType", typeName(c.checksumType))

  /** The upload's initiator, the account that began it, and the owner shown, in a bucket whose access is `access`. */
  private def people(w: XmlWriter, upload: UploadInfo, access: BucketAccess): Unit =
    def person(role: String, account: AccountId): Unit =
      val id = account.toString
      w.open(role).leaf("ID", id).leaf("DisplayName", id).close()
    person("Initiator", upload.owner)
    person("Owner", Authorization.shownOwner(access, upload.owner, upload.acl))

  private def checksumConfig(w: XmlWriter, upload: UploadInfo): Unit =
    for (alg, kind) <- upload.checksumAlgorithm.zip(Multipart.checksumType(upload)) do
      w.leaf("ChecksumAlgorithm", alg.name).leaf("ChecksumType", typeName(kind))

  /** The part number that a page of parts starts after (`part-number-marker`): absent or empty → none; digits fitting
    * an `Int`, else `InvalidArgument` naming it.
    */
  private[s3] def parseMarker(name: String, value: Option[String]): Either[S3Error, Option[Int]] =
    value.filter(_.nonEmpty) match
      case None => Right(None)
      case Some(v) =>
        v.toIntOption.filter(_ => v.forall(c => c >= '0' && c <= '9')).map(Some(_))
          .toRight(S3Error.InvalidArgument(s"Provided $name not an integer or within integer range", Some(name -> v)))

  private val CompleteRoots = Set("CompleteMultipartUpload", "CompletedMultipartUpload")

  /** The parts a CompleteMultipartUpload body names; any malformation is `MalformedXML` for the whole request. */
  private def parseParts(body: Array[Byte]): Either[S3Error, Vector[CompletedPart]] =
    XmlReader.parse(body, MaxCompleteElements).flatMap: root =>
      val parts = root.childrenNamed("Part")
      if !CompleteRoots.contains(root.name) || parts.isEmpty || parts.size > Multipart.MaxPartNumber then
        Left(S3Error.MalformedXML())
      else
        val parsed = parts.map: p =>
          for
            number <- p.leafText("PartNumber")
            etag <- p.leafText("ETag")
            sums <- traverse(ChecksumAlgorithm.values.toVector.map(a => p.leafText("Checksum" + a.name)))
            n <- number.map(_.trim).filter(t => t.nonEmpty && t.forall(c => c >= '0' && c <= '9'))
              .flatMap(_.toIntOption).toRight(S3Error.MalformedXML())
            e <- etag.toRight(S3Error.MalformedXML())
          yield CompletedPart(n, unquote(e.trim), sums.flatten.headOption)
        traverse(parsed)

  private def traverse[A](xs: Vector[Either[S3Error, A]]): Either[S3Error, Vector[A]] =
    xs.collectFirst { case Left(e) => e }.toLeft(xs.collect { case Right(a) => a })

  private def unquote(etag: String): String =
    if etag.length >= 2 && etag.startsWith("\"") && etag.endsWith("\"") then etag.substring(1, etag.length - 1)
    else etag

  /** The whole object's checksum the client sent (`x-amz-checksum-<alg>`), its `-N` part count removed. */
  private def objectChecksum(headers: Headers): Either[S3Error, Option[Checksum]] =
    ChecksumAlgorithm.values.toSeq.flatMap(a => headers.get(a.headerName).map(a -> _)) match
      case Seq() => Right(None)
      case Seq((alg, value)) => Right(Some(Checksum(alg, value.trim.replaceFirst("-[0-9]+$", ""))))
      case _ => Left(S3Error.InvalidRequest(
        "Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed."))

  private def parseObjectSize(headers: Headers): Either[S3Error, Option[Long]] =
    headers.get("x-amz-mp-object-size").map(_.trim) match
      case None => Right(None)
      case Some(v) =>
        v.toLongOption.filter(_ => v.nonEmpty && v.forall(c => c >= '0' && c <= '9')).map(Some(_))
          .toRight(S3Error.InvalidArgument("Invalid value for x-amz-mp-object-size", Some("x-amz-mp-object-size" -> v)))

  private[s3] def typeName(kind: ChecksumType): String = kind match
    case ChecksumType.FullObject => "FULL_OBJECT"
    case ChecksumType.Composite => "COMPOSITE"

  private val Crcs = Set(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC32C, ChecksumAlgorithm.CRC64NVME)

  /** The upload's checksum algorithm and type from `x-amz-checksum-algorithm` and `x-amz-checksum-type`, with the
    * type's default (CRC64NVME full object, the others composite).
    */
  private def checksumConfig(headers: Headers): Either[S3Error, Option[(ChecksumAlgorithm, ChecksumType)]] =
    val algorithm = headers.get("x-amz-checksum-algorithm").map(_.trim)
    for
      alg <- algorithm match
        case None => Right(None)
        case Some(a) => ChecksumAlgorithm.fromName(a).map(Some(_)).toRight(S3Error.InvalidRequest(
          "Checksum algorithm provided is unsupported. Please try again with any of the valid types: " +
            ChecksumAlgorithm.values.map(_.name).mkString("[", ", ", "]")))
      parsedKind <- parseChecksumType(headers)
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

  /** `x-amz-checksum-type`: `COMPOSITE` or `FULL_OBJECT` in any case, else `InvalidRequest`. */
  private def parseChecksumType(headers: Headers): Either[S3Error, Option[ChecksumType]] =
    headers.get("x-amz-checksum-type").map(_.trim.toUpperCase(Locale.ROOT)) match
      case None => Right(None)
      case Some("COMPOSITE") => Right(Some(ChecksumType.Composite))
      case Some("FULL_OBJECT") => Right(Some(ChecksumType.FullObject))
      case Some(_) => Left(S3Error.InvalidRequest("Value for x-amz-checksum-type header is invalid."))

  /** Server-side encryption (SSE-C included) is a later phase. */
  private[s3] def refusedPartHeader(headers: Headers): Option[S3Error] =
    headers.entries.iterator.map(_._1.toLowerCase(Locale.ROOT)).find(_.startsWith("x-amz-server-side-encryption"))
      .map(n => S3Error.NotImplemented(s"The $n header is not implemented"))
