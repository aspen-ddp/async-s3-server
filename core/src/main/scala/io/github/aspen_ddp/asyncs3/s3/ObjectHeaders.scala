package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{Checksum, ChecksumType, ObjectInfo, ObjectMetadata}
import java.util.Locale

/** Maps request headers to the metadata a PUT stores, and a stored object to the headers a GET or HEAD sends. */
object ObjectHeaders:
  /** S3's limit on user metadata: the bytes of every name (without `x-amz-meta-`) and value, added up. */
  val MaxUserMetadataBytes = 2048

  private val MetaPrefix = "x-amz-meta-"

  /** The content headers as received (byte strings), `aws-chunked` taken out of `Content-Encoding`, and the
    * `x-amz-meta-*` headers, names lowercased, in first-appearance order, repeats joined with `,`.
    */
  def metadata(headers: Headers): Either[S3Error, ObjectMetadata] =
    val user = scala.collection.mutable.LinkedHashMap.empty[String, String]
    for (n, v) <- headers.entries do
      val name = n.toLowerCase(Locale.ROOT)
      if name.startsWith(MetaPrefix) then
        val key = name.substring(MetaPrefix.length)
        user(key) = user.get(key).fold(v)(_ + "," + v)
    val size = user.iterator.map((k, v) => k.length + v.length).sum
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

  private def withoutAwsChunked(v: String): Option[String] =
    val codings = v.split(',').iterator.map(_.trim).filter(c => c.nonEmpty && !c.equalsIgnoreCase("aws-chunked")).toSeq
    if codings.isEmpty then None else Some(codings.mkString(","))

  private val Overrides = Seq(
    "response-content-type" -> "Content-Type",
    "response-content-language" -> "Content-Language",
    "response-expires" -> "Expires",
    "response-cache-control" -> "Cache-Control",
    "response-content-disposition" -> "Content-Disposition",
    "response-content-encoding" -> "Content-Encoding")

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
      ++ m.user.map((k, v) => (MetaPrefix + k) -> v)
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
