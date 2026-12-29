package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, SigV4}
import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, ChecksumType, ListedVersion, ListObjectVersionsRequest,
  ListObjectsRequest, ListObjectsResult, ObjectAcl, ObjectInfo, StorageBackend, VersionIds}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets.UTF_8
import java.util.{Base64, Locale}
import scala.concurrent.{ExecutionContext, Future}

/** ListObjects (V1), ListObjectsV2 and ListObjectVersions. Marker, start-after and continuation tokens all map onto
  * the backend's `after`; a continuation token is the URL-safe Base64 of the last key or common prefix returned.
  */
final class ListOperations(backend: StorageBackend)(using ExecutionContext):
  import ListOperations.*

  private def bucketName(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")

  /** The parameters both versions share. */
  private final case class Common(prefix: String, delimiter: Option[String], maxKeys: Int, urlEncoded: Boolean)

  private def common(q: QueryParams): Either[S3Error, Common] =
    for
      maxKeys <- parseCount("max-keys", q.get("max-keys"))
      urlEncoded <- parseEncodingType(q.get("encoding-type"))
      delimiter = q.get("delimiter").filter(_.nonEmpty)
      _ <- checkUnordered(q.get("allow-unordered"), delimiter)
    yield Common(q.get("prefix").getOrElse(""), delimiter, maxKeys, urlEncoded)

  /** rgw's `allow-unordered`: `true` in any case asks for keys in any order, which cannot be grouped by a delimiter,
    * so with one it is `InvalidArgument`; any other value is false. Listings stay ordered either way.
    */
  private def checkUnordered(value: Option[String], delimiter: Option[String]): Either[S3Error, Unit] =
    value match
      case Some(v) if v.equalsIgnoreCase("true") && delimiter.isDefined =>
        Left(S3Error.InvalidArgument("allow-unordered cannot be used with a delimiter",
          Some("allow-unordered" -> v)))
      case _ => Right(())

  /** The page, and the access of the bucket it was checked on. */
  private def fetch(request: S3Request, context: RequestContext, c: Common, after: Option[String])
    : Future[(ListObjectsResult, BucketAccess)] =
    val bucket = bucketName(request)
    // The prefix as sent: a policy may allow the empty one, and still refuse a listing without any.
    val seen = SeenAccess(Authorization.authorize(context.requester, S3Action.ListBucket, bucket, None,
      Authorization.expectedOwners(request), request.query.get("prefix")))
    backend.listObjects(ListObjectsRequest(seen.authorize, bucket, c.prefix, c.delimiter, after, c.maxKeys))
      .map(_ -> seen.last)

  def listObjects(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val q = request.query
    common(q) match
      case Left(error) => Future.failed(error)
      case Right(c) =>
        val marker = q.get("marker").getOrElse("")
        fetch(request, context, c, Some(marker).filter(_.nonEmpty)).map: (r, access) =>
          val w = Writer(c.urlEncoded)
          w.open("ListBucketResult", "xmlns" -> XmlWriter.S3Namespace)
          w.leaf("Name", bucketName(request))
          // V1's own Prefix is never url-encoded (as in rgw; botocore decodes it only in V2).
          w.leaf("Prefix", c.prefix)
          w.encoded("Marker", marker)
          w.leaf("MaxKeys", c.maxKeys.toString)
          header(w, c)
          w.leaf("IsTruncated", r.truncated.toString)
          r.nextAfter.foreach(w.encoded("NextMarker", _))
          entries(w, r, Some(access))
          w.close()
          S3Handler.xmlResponse(200, w.toBytes)

  def listObjectsV2(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val q = request.query
    val token = q.get("continuation-token")
    val startAfter = q.get("start-after")
    val parsed =
      for
        c <- common(q)
        // A present token (even empty) replaces start-after, as in rgw.
        after <- token.fold(Right(startAfter.filter(_.nonEmpty)))(decodeToken)
      yield (c, after)
    parsed match
      case Left(error) => Future.failed(error)
      case Right((c, after)) =>
        fetch(request, context, c, after).map: (r, access) =>
          val w = Writer(c.urlEncoded)
          w.open("ListBucketResult", "xmlns" -> XmlWriter.S3Namespace)
          w.leaf("Name", bucketName(request))
          w.encoded("Prefix", c.prefix)
          w.leaf("MaxKeys", c.maxKeys.toString)
          header(w, c)
          w.leaf("IsTruncated", r.truncated.toString)
          val withOwner = q.get("fetch-owner").exists(_.equalsIgnoreCase("true"))
          entries(w, r, Option.when(withOwner)(access))
          token.foreach(w.leaf("ContinuationToken", _))
          r.nextAfter.foreach(a => w.leaf("NextContinuationToken", encodeToken(a)))
          w.leaf("KeyCount", (r.objects.size + r.commonPrefixes.size).toString)
          startAfter.foreach(w.encoded("StartAfter", _))
          w.close()
          S3Handler.xmlResponse(200, w.toBytes)

  def listObjectVersions(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val q = request.query
    val keyMarker = q.get("key-marker").filter(_.nonEmpty)
    val versionIdMarker = q.get("version-id-marker").filter(_.nonEmpty)
    val parsed = common(q).flatMap: c =>
      versionIdMarker.filter(_ => keyMarker.isEmpty) match
        case Some(id) => Left(S3Error.InvalidArgument("A version-id marker cannot be specified without a key marker.",
          Some("version-id-marker" -> id)))
        case None => Right(c)
    parsed match
      case Left(error) => Future.failed(error)
      case Right(c) =>
        val bucket = bucketName(request)
        val seen = SeenAccess(Authorization.authorize(context.requester, S3Action.ListBucketVersions, bucket, None,
          Authorization.expectedOwners(request), q.get("prefix")))
        val list = ListObjectVersionsRequest(seen.authorize, bucket, c.prefix, c.delimiter, keyMarker,
          versionIdMarker, c.maxKeys)
        backend.listObjectVersions(list).map: r =>
          val access = seen.last
          val w = Writer(c.urlEncoded)
          w.open("ListVersionsResult", "xmlns" -> XmlWriter.S3Namespace)
          w.leaf("Name", bucket)
          w.encoded("Prefix", c.prefix)
          w.encoded("KeyMarker", keyMarker.getOrElse(""))
          w.leaf("VersionIdMarker", versionIdMarker.getOrElse(""))
          r.nextAfterKey.foreach(w.encoded("NextKeyMarker", _))
          r.nextAfterVersionId.foreach(w.leaf("NextVersionIdMarker", _))
          w.leaf("MaxKeys", c.maxKeys.toString)
          header(w, c)
          w.leaf("IsTruncated", r.truncated.toString)
          r.versions.foreach(version(w, _, access))
          commonPrefixes(w, r.commonPrefixes)
          w.close()
          S3Handler.xmlResponse(200, w.toBytes)

  private def header(w: Writer, c: Common): Unit =
    c.delimiter.foreach(w.encoded("Delimiter", _))
    if c.urlEncoded then w.leaf("EncodingType", "url")

  /** The page's objects, with their owners as `ownersBy` has them shown, if set, and its common prefixes. */
  private def entries(w: Writer, r: ListObjectsResult, ownersBy: Option[BucketAccess]): Unit =
    for o <- r.objects do contents(w, o, ownersBy)
    commonPrefixes(w, r.commonPrefixes)

  private def commonPrefixes(w: Writer, prefixes: Vector[String]): Unit =
    for p <- prefixes do
      w.open("CommonPrefixes")
      w.encoded("Prefix", p)
      w.close()

  private def contents(w: Writer, o: ObjectInfo, ownersBy: Option[BucketAccess]): Unit =
    w.open("Contents")
    w.encoded("Key", o.key)
    properties(w, o, ownersBy)
    w.close()

  /** A `Version` or `DeleteMarker` element, its owner as `access` has it shown */
  private def version(w: Writer, listed: ListedVersion, access: BucketAccess): Unit =
    def head(element: String, key: String, id: String, isLatest: Boolean): Unit =
      w.open(element)
      w.encoded("Key", key)
      w.leaf("VersionId", id)
      w.leaf("IsLatest", isLatest.toString)
    listed match
      case ListedVersion.Object(info, isLatest) =>
        head("Version", info.key, info.versionId.getOrElse(VersionIds.Null), isLatest)
        properties(w, info, Some(access))
      case ListedVersion.Marker(key, id, lastModified, writer, isLatest) =>
        head("DeleteMarker", key, id, isLatest)
        w.leaf("LastModified", BucketOperations.IsoDate.format(lastModified))
        owner(w, Authorization.shownOwner(access, writer, ObjectAcl()))
    w.close()

  /** What `Contents` and `Version` say of an object */
  private def properties(w: Writer, o: ObjectInfo, ownersBy: Option[BucketAccess]): Unit =
    w.leaf("LastModified", BucketOperations.IsoDate.format(o.lastModified))
    w.leaf("ETag", "\"" + o.etag + "\"")
    w.leaf("Size", o.size.toString)
    w.leaf("StorageClass", "STANDARD")
    for access <- ownersBy do owner(w, Authorization.shownOwner(access, o.owner, o.acl))
    for c <- o.checksum do
      w.leaf("ChecksumAlgorithm", c.algorithm.name)
      w.leaf("ChecksumType", c.checksumType match
        case ChecksumType.FullObject => "FULL_OBJECT"
        case ChecksumType.Composite => "COMPOSITE")

  private def owner(w: Writer, account: AccountId): Unit =
    val id = account.toString
    w.open("Owner").leaf("ID", id).leaf("DisplayName", id).close()

object ListOperations:
  /** The most items one listing page returns; larger `max-keys` values are clamped to it. */
  val MaxKeys = 1000

  /** The continuation token for a page ending at `after`: unpadded URL-safe Base64 of its UTF-8 bytes. */
  def encodeToken(after: String): String = Base64.getUrlEncoder.withoutPadding.encodeToString(after.getBytes(UTF_8))

  /** The `after` a continuation token stands for; `""` means none. */
  def decodeToken(token: String): Either[S3Error, Option[String]] =
    if token.isEmpty then Right(None)
    else
      val decoder = UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
      try Right(Some(decoder.decode(ByteBuffer.wrap(Base64.getUrlDecoder.decode(token))).toString))
      catch
        case _: IllegalArgumentException | _: CharacterCodingException =>
          Left(S3Error.InvalidArgument("The continuation token provided is incorrect",
            Some("continuation-token" -> token)))

  /** A page size parameter (`max-keys`, `max-parts`, `max-uploads`): absent or empty → 1000; digits fitting an
    * `Int`, clamped to 1000; else `InvalidArgument` naming it.
    */
  private[s3] def parseCount(name: String, value: Option[String]): Either[S3Error, Int] = value.filter(_.nonEmpty) match
    case None => Right(MaxKeys)
    case Some(v) =>
      v.toIntOption.filter(_ => v.forall(c => c >= '0' && c <= '9')) match
        case Some(n) => Right(math.min(n, MaxKeys))
        case None => Left(S3Error.InvalidArgument(s"Provided $name not an integer or within integer range",
          Some(name -> v)))

  private[s3] def parseEncodingType(value: Option[String]): Either[S3Error, Boolean] = value match
    case None => Right(false)
    case Some(v) if v.toLowerCase(Locale.ROOT) == "url" => Right(true)
    case Some(v) => Left(S3Error.InvalidArgument("Invalid Encoding Method specified in Request",
      Some("encoding-type" -> v)))

  /** An `XmlWriter` whose `encoded` fields are percent-encoded (`/` kept) when the listing asked for it. */
  private[s3] final class Writer(urlEncoded: Boolean):
    private[s3] val xml = XmlWriter()
    def open(name: String, attrs: (String, String)*): Writer = { xml.open(name, attrs*); this }
    def close(): Writer = { xml.close(); this }
    def leaf(name: String, text: String): Writer = { xml.leaf(name, text); this }
    def encoded(name: String, text: String): Writer =
      leaf(name, if urlEncoded then SigV4.uriEncode(text.getBytes(UTF_8), encodeSlash = false) else text)
    def toBytes: Array[Byte] = xml.toBytes
