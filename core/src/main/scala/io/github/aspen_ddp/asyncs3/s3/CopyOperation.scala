package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{ChecksumType, CopyObjectRequest, CopySource, ObjectInfo, ObjectMetadata,
  StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale
import scala.concurrent.{ExecutionContext, Future}

/** CopyObject: a PUT with `x-amz-copy-source`. The request's body is not used. */
final class CopyOperation(backend: StorageBackend)(using ExecutionContext):
  import CopyOperation.*

  def copyObject(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = request.resource match
      case Resource.Object(bucket, key) => (bucket, key)
      case other => throw IllegalArgumentException(s"not an object: $other")
    val headers = request.http.headers
    val checked =
      for
        _ <- ObjectHeaders.refused(headers).orElse(refused(headers)).toLeft(())
        _ <- checkTaggingDirective(headers)
        precondition <- ObjectHeaders.writePrecondition(headers)
        metadata <- replacementMetadata(headers)
        source <- parseSource(headers.get(SourceHeader).getOrElse(""))
        _ <- Either.cond(metadata.isDefined || source.bucket != bucket || source.key != key, (), S3Error.InvalidRequest(
          "This copy request is illegal because it is trying to copy an object to itself without changing the " +
            "object's metadata."))
      yield CopyObjectRequest(bucket, key, source, context.accessKeyId, metadata,
        info => selectSource(headers, info), precondition)
    checked match
      case Left(error) => Future.failed(error)
      case Right(copy) => backend.copyObject(copy).map(result)

  private def result(info: ObjectInfo): HttpResponse =
    val w = XmlWriter()
    w.open("CopyObjectResult", "xmlns" -> XmlWriter.S3Namespace)
    w.leaf("LastModified", BucketOperations.IsoDate.format(info.lastModified))
    w.leaf("ETag", "\"" + info.etag + "\"")
    MultipartOperations.checksumResult(w, info)
    w.close()
    S3Handler.xmlResponse(200, w.toBytes)

object CopyOperation:
  private val SourceHeader = "x-amz-copy-source"
  /** UploadPartCopy's: a CopyObject copies the whole source. */
  private val RangeHeader = "x-amz-copy-source-range"
  private val SourceEncryptionPrefix = "x-amz-copy-source-server-side-encryption-"

  /** `x-amz-copy-source`: `[/]bucket/key`, percent-decoded (a `+` stays a `+`), with an optional `?versionId=`, split
    * off before decoding. `versionId=null` is the current object. Another version or parameter, a source without a
    * bucket or key, or one that does not decode is `InvalidArgument`; a key too long is `KeyTooLongError`.
    */
  def parseSource(header: String): Either[S3Error, CopySource] =
    def invalid(message: String) = S3Error.InvalidArgument(message, Some(SourceHeader -> header))
    val mark = header.indexOf('?')
    val (path, query) = if mark < 0 then (header, None) else (header.take(mark), Some(header.drop(mark + 1)))
    for
      _ <- Either.cond(query.forall(_ == "versionId=null"), (), invalid("Invalid version id specified"))
      decoded <- UriCodec.decode(path, plusIsSpace = false).toRight(invalid("Invalid copy source encoding"))
      named = decoded.stripPrefix("/")
      slash = named.indexOf('/')
      _ <- Either.cond(slash > 0 && slash < named.length - 1, (),
        invalid("Copy Source must mention the source bucket and key: sourcebucket/sourcekey"))
      key = named.substring(slash + 1)
      keyBytes = key.getBytes(UTF_8).length
      _ <- Either.cond(keyBytes <= Router.MaxKeyBytes, (), S3Error.KeyTooLongError(keyBytes, Router.MaxKeyBytes))
    yield CopySource(named.substring(0, slash), key)

  /** What a copy refuses beyond what a PUT does (and replacing the tags, [[checkTaggingDirective]]): a range of the
    * source, and the source's encryption.
    */
  private def refused(headers: Headers): Option[S3Error] =
    headers.entries.iterator.map(_._1.toLowerCase(Locale.ROOT))
      .find(n => n == RangeHeader || n.startsWith(SourceEncryptionPrefix))
      .map(n => S3Error.NotImplemented(s"The $n header is not implemented"))

  /** `x-amz-tagging-directive`: `COPY`, the default, copies the tags an object cannot yet have. */
  private def checkTaggingDirective(headers: Headers): Either[S3Error, Unit] =
    replaces(headers, "x-amz-tagging-directive").flatMap: replace =>
      Either.cond(!replace, (), S3Error.NotImplemented("x-amz-tagging-directive: REPLACE is not implemented"))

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

  /** Judged on the source: the `x-amz-copy-source-if-*` conditions, then S3's limit on what one CopyObject copies,
    * then `x-amz-checksum-algorithm`, which only the source's own full-object checksum satisfies (another would need
    * the data read).
    */
  private def selectSource(headers: Headers, info: ObjectInfo): Either[S3Error, Unit] =
    for
      _ <- Preconditions.checkCopySource(headers, info)
      _ <- Either.cond(info.size <= ObjectOperations.MaxPutBytes, (), S3Error.InvalidRequest(
        "The specified copy source is larger than the maximum allowable size for a copy source: " +
          ObjectOperations.MaxPutBytes))
      _ <- headers.get("x-amz-checksum-algorithm").map(_.trim) match
        case None => Right(())
        case Some(name) =>
          val own = info.checksum.filter(_.checksumType == ChecksumType.FullObject).map(_.algorithm)
          Either.cond(ChecksumAlgorithm.fromName(name).exists(own.contains), (), S3Error.NotImplemented(
            s"A copy cannot compute a $name checksum: only the source's own full-object checksum is kept"))
    yield ()
