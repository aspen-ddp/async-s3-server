package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.SigV4
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{Checksum, ChecksumType, ObjectInfo, ObjectMetadata, VersionIds,
  WritePrecondition}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.ZoneOffset
import java.util.Locale

/** Maps request headers to the metadata a PUT stores, and a stored object to the headers a GET or HEAD sends. */
object ObjectHeaders:
  /** S3's limit on user metadata: the bytes of every name (without `x-amz-meta-`) and value, added up. */
  val MaxUserMetadataBytes = 2048

  private val MetaPrefix = "x-amz-meta-"

  /** The content headers as received (byte strings), `aws-chunked` taken out of `Content-Encoding`, and the
    * `x-amz-meta-*` headers, names lowercased, in first-appearance order, repeats joined with `,`, their values decoded
    * as [[MetadataText]] says (and sized in UTF-8 bytes).
    */
  def metadata(headers: Headers): Either[S3Error, ObjectMetadata] =
    val user = scala.collection.mutable.LinkedHashMap.empty[String, String]
    for (n, v) <- headers.entries do
      val name = n.toLowerCase(Locale.ROOT)
      if name.startsWith(MetaPrefix) then
        val key = name.substring(MetaPrefix.length)
        val text = MetadataText.decode(v)
        user(key) = user.get(key).fold(text)(_ + "," + text)
    val size = user.iterator.map((k, v) => k.length + v.getBytes(UTF_8).length).sum
    if size > MaxUserMetadataBytes then Left(S3Error.MetadataTooLarge(size, MaxUserMetadataBytes))
    else
      Right(ObjectMetadata(
        contentType = headers.get("Content-Type"),
        contentEncoding = headers.get("Content-Encoding").flatMap(withoutAwsChunked),
        contentDisposition = headers.get("Content-Disposition"),
        contentLanguage = headers.get("Content-Language"),
        cacheControl = headers.get("Cache-Control"),
        expires = headers.get("Expires"),
        user = user.toVector))

  /** The value as received when it has no `aws-chunked` coding; else the other codings joined with `, `. */
  private def withoutAwsChunked(v: String): Option[String] =
    val all = v.split(',').iterator.map(_.trim).filter(_.nonEmpty).toSeq
    val codings = all.filterNot(_.equalsIgnoreCase("aws-chunked"))
    if codings.isEmpty then None
    else if codings.length == all.length then Some(v)
    else Some(codings.mkString(", "))

  private val Overrides = Seq(
    "response-content-type" -> "Content-Type",
    "response-content-language" -> "Content-Language",
    "response-expires" -> "Expires",
    "response-cache-control" -> "Cache-Control",
    "response-content-disposition" -> "Content-Disposition",
    "response-content-encoding" -> "Content-Encoding")

  /** Whether `query` has any of the `response-*` overrides. */
  private[s3] def overrides(query: QueryParams): Boolean = Overrides.exists((name, _) => query.contains(name))

  /** The headers describing `info` (`Content-Type` defaults to `binary/octet-stream`), with the `response-*` query
    * overrides, and the stored checksum when `withChecksum`.
    */
  def describe(info: ObjectInfo, query: QueryParams, withChecksum: Boolean): Headers =
    val m = info.metadata
    val content = Seq(
      "Content-Encoding" -> m.contentEncoding,
      "Content-Disposition" -> m.contentDisposition,
      "Content-Language" -> m.contentLanguage,
      "Cache-Control" -> m.cacheControl,
      "Expires" -> m.expires).collect { case (n, Some(v)) => n -> v }
    val base = Seq(
      "Last-Modified" -> S3Error.HttpDate.format(info.lastModified),
      "ETag" -> s"\"${info.etag}\"",
      "Content-Type" -> m.contentType.getOrElse("binary/octet-stream"))
      ++ content
      ++ m.user.map((k, v) => (MetaPrefix + k) -> MetadataText.encode(v))
      ++ Seq("Accept-Ranges" -> "bytes")
      ++ (if withChecksum then info.checksum.toSeq.flatMap(checksumHeaders(_, info.partsCount)) else Nil)
    Overrides.foldLeft(Headers(base.toVector)): (h, o) =>
      query.get(o._1).fold(h)(h.set(o._2, _))

  /** `x-amz-checksum-<alg>` (with `-N` appended for a composite checksum of N parts) and `x-amz-checksum-type`. */
  def checksumHeaders(checksum: Checksum, partsCount: Option[Int]): Seq[(String, String)] =
    val (value, kind) = checksum.checksumType match
      case ChecksumType.FullObject => (checksum.base64, "FULL_OBJECT")
      case ChecksumType.Composite => (checksum.base64 + partsCount.fold("")("-" + _), "COMPOSITE")
    Seq(checksum.algorithm.headerName -> value, "x-amz-checksum-type" -> kind)

  /** `name` with the id of a version read or changed, none in a bucket whose versioning was never set */
  def versionHeader(versionId: Option[String], name: String = "x-amz-version-id"): Seq[(String, String)] =
    versionId.toSeq.map(name -> _)

  /** `response` with the header of `versionHeader` */
  def versioned(response: HttpResponse, versionId: Option[String], name: String = "x-amz-version-id"): HttpResponse =
    response.copy(headers = Headers(response.headers.entries ++ versionHeader(versionId, name)))

  /** `x-amz-version-id` of a version written: none for the null one */
  def writtenVersionHeader(versionId: Option[String]): Seq[(String, String)] =
    versionHeader(versionId.filter(_ != VersionIds.Null))

  /** x-amz-expiration, none if `info` has no expiration or one past the year 9999, which an HTTP date cannot say */
  def expirationHeader(info: ObjectInfo): Seq[(String, String)] =
    info.expiration.filter(_.at.atOffset(ZoneOffset.UTC).getYear <= 9999).toSeq.map: expiration =>
      val date = S3Error.HttpDate.format(expiration.at)
      val id = SigV4.uriEncode(expiration.ruleId.getBytes(UTF_8), encodeSlash = true)
      "x-amz-expiration" -> s"expiry-date=\"$date\", rule-id=\"$id\""

  private val RefusedPrefixes = Seq("x-amz-server-side-encryption", "x-amz-object-lock-")
  private val RefusedNames = Seq("x-amz-website-redirect-location")

  /** Later-phase PUT headers: encryption, Object Lock, website redirects. */
  def refused(headers: Headers): Option[S3Error] =
    headers.entries.iterator.map(_._1.toLowerCase(Locale.ROOT))
      .find(n => RefusedNames.contains(n) || RefusedPrefixes.exists(n.startsWith))
      .map(n => S3Error.NotImplemented(s"The $n header is not implemented"))

  /** `If-Match` and `If-None-Match: *` become the backend's precondition. Refused here: `If-Unmodified-Since` and
    * another `If-None-Match` (NotImplemented), and `If-Match` with `If-None-Match` (InvalidRequest, they contradict
    * each other).
    */
  def writePrecondition(headers: Headers): Either[S3Error, Option[WritePrecondition]] =
    unsupportedCondition(headers, "If-Unmodified-Since").toLeft(()).flatMap(_ => matchPrecondition(headers))

  private def matchPrecondition(headers: Headers): Either[S3Error, Option[WritePrecondition]] =
    (combined(headers, "If-Match"), combined(headers, "If-None-Match")) match
      case (Some(_), Some(_)) =>
        Left(S3Error.InvalidRequest("If-Match and If-None-Match cannot be combined on a write"))
      case (None, Some(v)) if v.trim != "*" =>
        Left(S3Error.NotImplemented("If-None-Match other than * is not implemented"))
      case (None, Some(_)) => Right(Some(WritePrecondition.IfNoneMatch))
      case (Some(v), None) => Right(Some(WritePrecondition.IfMatch(Preconditions.unquote(v.trim))))
      case (None, None) => Right(None)

  /** A condition a write or delete does not support is refused, never ignored: NotImplemented for the first of
    * `names` sent.
    */
  private[s3] def unsupportedCondition(headers: Headers, names: String*): Option[S3Error] =
    names.find(headers.contains).map(n => S3Error.NotImplemented(s"The $n header is not implemented here"))

  /** The header's value, a repeated header's values joined with `,` (RFC 9110, section 5.3): a condition sent twice
    * is judged or refused as a whole, never by its first value alone.
    */
  private[s3] def combined(headers: Headers, name: String): Option[String] =
    Option(headers.getAll(name)).filter(_.nonEmpty).map(_.mkString(","))
