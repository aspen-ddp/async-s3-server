package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.s3.UriCodec
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.security.MessageDigest
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/** AWS Signature Version 4: canonicalization and signing, as S3 applies it (no path normalization, each path
  * segment encoded once). Every request string given here is a byte string (one char per byte), as adapters
  * deliver `rawPath`, `rawQuery` and header values; the canonical request is hashed as those bytes.
  */
object SigV4:
  val Algorithm = "AWS4-HMAC-SHA256"
  val EmptySha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
  val UnsignedPayload = "UNSIGNED-PAYLOAD"

  private val Hex = "0123456789ABCDEF"

  /** Keeps `A-Z a-z 0-9 - . _ ~` (and `/` unless `encodeSlash`); every other byte becomes `%XX`, uppercase. */
  def uriEncode(bytes: Array[Byte], encodeSlash: Boolean): String =
    val sb = new StringBuilder(bytes.length * 3)
    for b <- bytes do
      val c = (b & 0xFF).toChar
      if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || "-._~".indexOf(c) >= 0 ||
        (c == '/' && !encodeSlash)
      then sb.append(c)
      else sb.append('%').append(Hex.charAt((b >> 4) & 0xF)).append(Hex.charAt(b & 0xF))
    sb.toString

  /** The raw path decoded once and re-encoded, as rgw does, so every spelling of a path signs alike. */
  def canonicalUri(rawPath: String): Option[String] =
    UriCodec.decodeBytes(rawPath, plusIsSpace = false).map: bytes =>
      val encoded = uriEncode(bytes, encodeSlash = false)
      if encoded.isEmpty then "/" else encoded

  /** Query parameters decoded (`+` as space) and re-encoded, sorted by name then value, as `n=v` joined by `&`.
    * Every parameter whose decoded name is in `without` is left out: a presigned URL's signature is not signed.
    */
  def canonicalQuery(rawQuery: String, without: Set[String] = Set.empty): Option[String] =
    val omitted = without.map(n => uriEncode(n.getBytes(UTF_8), encodeSlash = true))
    val pairs = rawQuery.split('&').iterator.filter(_.nonEmpty).map: piece =>
      val eq = piece.indexOf('=')
      val (n, v) = if eq < 0 then (piece, "") else (piece.substring(0, eq), piece.substring(eq + 1))
      for name <- UriCodec.decodeBytes(n, plusIsSpace = true); value <- UriCodec.decodeBytes(v, plusIsSpace = true)
      yield uriEncode(name, encodeSlash = true) -> uriEncode(value, encodeSlash = true)
    val decoded = pairs.toVector
    if decoded.forall(_.isDefined) then
      Some(decoded.flatten.filterNot((n, _) => omitted.contains(n)).sorted.map((n, v) => s"$n=$v").mkString("&"))
    else None

  /** Each value trimmed, with runs of spaces and tabs inside collapsed to one space; values joined by `,`. */
  def canonicalHeaderValue(values: Seq[String]): String =
    values.map(_.trim.replaceAll("[ \t]+", " ")).mkString(",")

  def canonicalRequest(method: String, canonicalUri: String, canonicalQuery: String, headers: Headers,
    signedHeaders: Seq[String], payloadHash: String): String =
    val sb = new StringBuilder
    sb.append(method).append('\n').append(canonicalUri).append('\n').append(canonicalQuery).append('\n')
    for name <- signedHeaders do
      sb.append(name).append(':').append(canonicalHeaderValue(headers.getAll(name))).append('\n')
    sb.append('\n').append(signedHeaders.mkString(";")).append('\n').append(payloadHash)
    sb.toString

  def scope(date: String, region: String, service: String): String = s"$date/$region/$service/aws4_request"

  def stringToSign(amzDate: String, scope: String, canonicalRequest: String): String =
    s"$Algorithm\n$amzDate\n$scope\n${sha256Hex(canonicalRequest.getBytes(ISO_8859_1))}"

  /** The string to sign for one aws-chunked chunk: chained from the previous signature (the seed's for the first). */
  def chunkStringToSign(amzDate: String, scope: String, previousSignature: String, chunkSha256Hex: String): String =
    s"AWS4-HMAC-SHA256-PAYLOAD\n$amzDate\n$scope\n$previousSignature\n$EmptySha256\n$chunkSha256Hex"

  /** The string to sign for an aws-chunked trailer. `canonicalTrailers` is one `name:value\n` per trailer but
    * `x-amz-trailer-signature`, names lowercased and values trimmed, sorted by name; `previousSignature` is the
    * final chunk's. Like the canonical request, it is a byte string, hashed as ISO-8859-1.
    */
  def trailerStringToSign(amzDate: String, scope: String, previousSignature: String, canonicalTrailers: String)
    : String =
    s"AWS4-HMAC-SHA256-TRAILER\n$amzDate\n$scope\n$previousSignature\n${sha256Hex(canonicalTrailers.getBytes(ISO_8859_1))}"

  def signingKey(secret: String, date: String, region: String, service: String): Array[Byte] =
    Seq(date, region, service, "aws4_request").foldLeft(("AWS4" + secret).getBytes(UTF_8))(hmac)

  def signature(signingKey: Array[Byte], stringToSign: String): String = hex(hmac(signingKey, stringToSign))

  def sha256Hex(bytes: Array[Byte]): String = hex(MessageDigest.getInstance("SHA-256").digest(bytes))

  private def hmac(key: Array[Byte], data: String): Array[Byte] =
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(key, "HmacSHA256"))
    mac.doFinal(data.getBytes(UTF_8))

  private[auth] def hex(bytes: Array[Byte]): String =
    val sb = new StringBuilder(bytes.length * 2)
    for b <- bytes do sb.append(f"${b & 0xFF}%02x")
    sb.toString
