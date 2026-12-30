package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{ByteRange, ChecksumType, CopyObjectRequest, CopySource,
  Multipart, ObjectInfo, ObjectMetadata, ObjectTags, PartInfo, StorageBackend, UploadPartCopyRequest}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Clock
import java.util.Locale
import scala.concurrent.{ExecutionContext, Future}

/** CopyObject and UploadPartCopy: a PUT with `x-amz-copy-source`. The request's body is not used. `clock` judges the
  * retention date that a CopyObject sends.
  */
final class CopyOperation(backend: StorageBackend, clock: Clock)(using ExecutionContext):
  import CopyOperation.*

  private def objectOf(request: S3Request): (String, String) = request.resource match
    case Resource.Object(bucket, key) => (bucket, key)
    case other => throw IllegalArgumentException(s"not an object: $other")

  def copyObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val headers = request.http.headers
    val checked =
      for
        _ <- ObjectHeaders.refused(headers).orElse(refused(headers)).toLeft(())
        acl <- AclHeaders.parse(headers, onObject = true)
        tags <- replacementTags(headers)
        lock <- ObjectLockHeaders.asked(headers, clock.instant())
        precondition <- ObjectHeaders.writePrecondition(headers)
        metadata <- replacementMetadata(headers)
        source <- parseSource(headers.get(SourceHeader).getOrElse(""))
        // A version named is how an old one is restored
        _ <- Either.cond(
          metadata.isDefined || source.versionId.isDefined || source.bucket != bucket || source.key != key, (),
          S3Error.InvalidRequest("This copy request is illegal because it is trying to copy an object to itself " +
            "without changing the object's metadata."))
        read = sourceRead(headers, context, source)
        seen = SourceVersion()
      yield (read, seen) -> CopyObjectRequest(
        Authorization.ofWrite(request, context, precondition, acl, tags.getOrElse(ObjectTags.Empty), lock),
        read.authorize, bucket, key, source, context.account, metadata,
        info =>
          seen.id = info.versionId
          for
            _ <- read.found(info)
            _ <- mayTakeTags(read, source, tags, info)
            _ <- selectSource(headers, info)
          yield (),
        precondition, AclHeaders.toStore(acl), tags, lock)
    checked match
      case Left(error) => Future.failed(error)
      case Right(((read, seen), copy)) =>
        copied(request, read, backend.copyObject(copy)).flatMap: made =>
          mayTakeTags(read, copy.source, copy.tags, made)
            .fold(Future.failed, _ => Future.successful(result(made, seen.id)))

  /** Whether a copy may have the tags of `info`: always if it `replaced` the source's, else only if there are none or
    * the requester may read them. Of the source, before the copy; and of the copy, whose backend may not have asked.
    * Only for a requester found to be allowed the object itself, as the refusal tells that it has tags.
    */
  private def mayTakeTags(read: JudgedRead, source: CopySource, replaced: Option[ObjectTags], info: ObjectInfo)
    : Either[S3Error, Unit] =
    def needed = Authorization.ofVersion(S3Action.GetObjectTagging, source.versionId).name
    Either.cond(replaced.isDefined || info.tags.isEmpty || read.maySeeTags, (), S3Error.AccessDenied(
      s"Access Denied: the source has tags, which you may not read ($needed). To copy it without them, send " +
        "x-amz-tagging-directive: REPLACE."))

  def uploadPartCopy(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val headers = request.http.headers
    val checked =
      for
        partNumber <- MultipartOperations.parsePartNumber(request.query.get("partNumber"))
        _ <- MultipartOperations.refusedPartHeader(headers).orElse(refusedSourceEncryption(headers)).toLeft(())
        source <- parseSource(headers.get(SourceHeader).getOrElse(""))
        range <- sourceRange(headers)
        read = sourceRead(headers, context, source)
        seen = SourceVersion()
      yield (read, seen) -> UploadPartCopyRequest(Authorization.ofRequest(request, context, S3Action.PutObject),
        read.authorize, bucket, key, request.query.get("uploadId").getOrElse(""), partNumber, source,
        info =>
          seen.id = info.versionId
          read.found(info).flatMap(_ => selectPart(headers, range, info)))
    checked match
      case Left(error) => Future.failed(error)
      case Right(((read, seen), copy)) =>
        copied(request, read, backend.uploadPartCopy(copy)).map(partResult(_, seen.id))

  /** What `copy` made of its source, if it had the source's info judged. A backend that did not has already written,
    * but its copy is not answered as made. A source that is a delete marker, named by its id, is `InvalidRequest`.
    */
  private def copied[T](request: S3Request, read: JudgedRead, copy: => Future[T]): Future[T] =
    val judged = read.hiding(copy).recoverWith:
      case _: S3Error.DeleteMarkerRead => Future.failed(S3Error.InvalidRequest(
        "The source of a copy request may not specifically refer to a delete marker by version id."))
    ObjectOperations.unnamed(request)(judged).flatMap: made =>
      if read.isJudged then Future.successful(made) else Future.failed(S3Error.AccessDenied())

  /** The read of `source`, which the requester must be allowed, and whose bucket's owner must be the one
    * `x-amz-source-expected-bucket-owner` names, if sent.
    */
  private def sourceRead(headers: Headers, context: RequestContext, source: CopySource): JudgedRead =
    JudgedRead(context.requester, source.key, headers.getAll(ExpectedOwnerHeader).map(_.trim),
      versionId = source.versionId)

  private def partResult(part: PartInfo, sourceVersion: Option[String]): HttpResponse =
    val w = XmlWriter()
    w.open("CopyPartResult", "xmlns" -> XmlWriter.S3Namespace)
    w.leaf("LastModified", BucketOperations.IsoDate.format(part.lastModified))
    w.leaf("ETag", "\"" + part.etag + "\"")
    part.checksum.foreach(c => w.leaf("Checksum" + c.algorithm.name, c.base64))
    w.close()
    ObjectHeaders.versioned(S3Handler.xmlResponse(200, w.toBytes), sourceVersion, SourceVersionHeader)

  private def result(info: ObjectInfo, sourceVersion: Option[String]): HttpResponse =
    val w = XmlWriter()
    w.open("CopyObjectResult", "xmlns" -> XmlWriter.S3Namespace)
    w.leaf("LastModified", BucketOperations.IsoDate.format(info.lastModified))
    w.leaf("ETag", "\"" + info.etag + "\"")
    MultipartOperations.checksumResult(w, info)
    w.close()
    val response = S3Handler.xmlResponse(200, w.toBytes)
    val written = response.copy(headers = Headers(response.headers.entries ++ ObjectHeaders.expirationHeader(info) ++
      ObjectHeaders.writtenVersionHeader(info.versionId)))
    ObjectHeaders.versioned(written, sourceVersion, SourceVersionHeader)

object CopyOperation:
  /** The id of the source last judged, whichever thread the backend judged it on */
  private final class SourceVersion:
    @volatile var id: Option[String] = None

  private val SourceHeader = "x-amz-copy-source"
  private val SourceVersionHeader = "x-amz-copy-source-version-id"
  private val VersionParameter = "versionId="
  /** Of the source's bucket. */
  private val ExpectedOwnerHeader = "x-amz-source-expected-bucket-owner"
  /** UploadPartCopy's: a CopyObject copies the whole source. */
  private val RangeHeader = "x-amz-copy-source-range"
  private val SourceEncryptionPrefix = "x-amz-copy-source-server-side-encryption-"

  /** `x-amz-copy-source`: `[/]bucket/key`, percent-decoded (a `+` stays a `+`), with an optional `?versionId=`, split
    * off before decoding, whose id, decoded likewise, the backend judges. Another parameter, a source without a bucket
    * or key, or one that does not decode is `InvalidArgument`; a key too long is `KeyTooLongError`.
    */
  def parseSource(header: String): Either[S3Error, CopySource] =
    def invalid(message: String) = S3Error.InvalidArgument(message, Some(SourceHeader -> header))
    val mark = header.indexOf('?')
    val (path, query) = if mark < 0 then (header, None) else (header.take(mark), Some(header.drop(mark + 1)))
    for
      versionId <- query match
        case None => Right(None)
        case Some(q) if q.startsWith(VersionParameter) && !q.contains('&') =>
          UriCodec.decode(q.stripPrefix(VersionParameter), plusIsSpace = false).map(Some(_))
            .toRight(invalid("Invalid version id specified"))
        case Some(_) => Left(invalid("Invalid copy source parameters"))
      decoded <- UriCodec.decode(path, plusIsSpace = false).toRight(invalid("Invalid copy source encoding"))
      named = decoded.stripPrefix("/")
      slash = named.indexOf('/')
      _ <- Either.cond(slash > 0 && slash < named.length - 1, (),
        invalid("Copy Source must mention the source bucket and key: sourcebucket/sourcekey"))
      key = named.substring(slash + 1)
      keyBytes = key.getBytes(UTF_8).length
      _ <- Either.cond(keyBytes <= Router.MaxKeyBytes, (), S3Error.KeyTooLongError(keyBytes, Router.MaxKeyBytes))
    yield CopySource(named.substring(0, slash), key, versionId)

  /** What a CopyObject refuses beyond what a PUT does: a range of the source, and the source's encryption. */
  private def refused(headers: Headers): Option[S3Error] =
    if headers.contains(RangeHeader) then Some(S3Error.NotImplemented(s"The $RangeHeader header is not implemented"))
    else refusedSourceEncryption(headers)

  private def refusedSourceEncryption(headers: Headers): Option[S3Error] =
    headers.entries.iterator.map(_._1.toLowerCase(Locale.ROOT)).find(_.startsWith(SourceEncryptionPrefix))
      .map(n => S3Error.NotImplemented(s"The $n header is not implemented"))

  /** `x-amz-copy-source-range`, if sent. */
  private def sourceRange(headers: Headers): Either[S3Error, Option[ByteRange]] =
    headers.get(RangeHeader) match
      case None => Right(None)
      case Some(v) => RangeRequest.parseCopySource(v).map(Some(_)).toRight(S3Error.InvalidArgument(
        s"The $RangeHeader value must be of the form bytes=first-last where first and last are the zero-based " +
          "offsets of the first and last bytes to copy", Some(RangeHeader -> v)))

  /** The new object's tags with `x-amz-tagging-directive: REPLACE`; `None`, keeping the source's, with `COPY` (the
    * default), whatever tags were sent.
    */
  private def replacementTags(headers: Headers): Either[S3Error, Option[ObjectTags]] =
    replaces(headers, "x-amz-tagging-directive").flatMap: replace =>
      if replace then TagHeader.parse(headers).map(Some(_)) else Right(None)

  /** The new object's metadata with `x-amz-metadata-directive: REPLACE`; `None`, keeping the source's, with `COPY`
    * (the default), whatever metadata was sent.
    */
  private def replacementMetadata(headers: Headers): Either[S3Error, Option[ObjectMetadata]] =
    replaces(headers, "x-amz-metadata-directive").flatMap: replace =>
      if replace then ObjectHeaders.metadata(headers).map(Some(_)) else Right(None)

  /** Whether the directive header `name` is `REPLACE`; absent or `COPY` is not, anything else `InvalidArgument`. */
  private def replaces(headers: Headers, name: String): Either[S3Error, Boolean] =
    headers.get(name).map(_.trim) match
      case None | Some("COPY") => Right(false)
      case Some("REPLACE") => Right(true)
      case Some(v) => Left(S3Error.InvalidArgument(s"Unknown $name", Some(name -> v)))

  private def checkSize(size: Long, max: Long): Either[S3Error, Unit] =
    Either.cond(size <= max, (), S3Error.InvalidRequest(
      s"The specified copy source is larger than the maximum allowable size for a copy source: $max"))

  /** What an UploadPartCopy takes of the source: its conditions are judged, then the range, which must lie within it
    * (unlike a GET's, it is not cut short), then the size of what is copied.
    */
  private def selectPart(headers: Headers, range: Option[ByteRange], info: ObjectInfo):
      Either[S3Error, Option[ByteRange]] =
    for
      _ <- Preconditions.checkCopySource(headers, info)
      _ <- Either.cond(range.forall(_.last < info.size), (),
        S3Error.InvalidRange(headers.get(RangeHeader).getOrElse(""), info.size))
      _ <- checkSize(range.fold(info.size)(_.length), Multipart.MaxPartSize)
    yield range

  /** Judged on the source: the `x-amz-copy-source-if-*` conditions, then S3's limit on what one CopyObject copies,
    * then `x-amz-checksum-algorithm`, which only the source's own full-object checksum satisfies (another would need
    * the data read).
    */
  private def selectSource(headers: Headers, info: ObjectInfo): Either[S3Error, Unit] =
    for
      _ <- Preconditions.checkCopySource(headers, info)
      _ <- checkSize(info.size, ObjectOperations.MaxPutBytes)
      _ <- headers.get("x-amz-checksum-algorithm").map(_.trim) match
        case None => Right(())
        case Some(name) =>
          val own = info.checksum.filter(_.checksumType == ChecksumType.FullObject).map(_.algorithm)
          Either.cond(ChecksumAlgorithm.fromName(name).exists(own.contains), (), S3Error.NotImplemented(
            s"A copy cannot compute a $name checksum: only the source's own full-object checksum is kept"))
    yield ()
