package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{Checksum, ChecksumType, ObjectExpiration, ObjectInfo, ObjectMetadata}
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

class ObjectHeadersSuite extends AnyFunSuite:

  test("metadata takes the content headers and the x-amz-meta- headers, names lowercased, in order"):
    val hs = Headers("Content-Type" -> "text/plain", "Cache-Control" -> "public, max-age=14400",
      "Expires" -> "Thu, 01 Dec 2094 16:00:00 GMT", "Content-Disposition" -> "attachment",
      "Content-Language" -> "fr", "X-Amz-Meta-Zeta" -> "1", "x-amz-meta-alpha" -> "", "Host" -> "h")
    assert(ObjectHeaders.metadata(hs) == Right(ObjectMetadata(Some("text/plain"), None, Some("attachment"),
      Some("fr"), Some("public, max-age=14400"), Some("Thu, 01 Dec 2094 16:00:00 GMT"),
      Vector("zeta" -> "1", "alpha" -> ""))))

  test("repeated x-amz-meta- names, in any case, are joined with commas"):
    val hs = Headers("x-amz-meta-a" -> "1", "x-amz-meta-b" -> "2", "X-AMZ-META-A" -> "3")
    assert(ObjectHeaders.metadata(hs).map(_.user) == Right(Vector("a" -> "1,3", "b" -> "2")))

  test("aws-chunked is removed from Content-Encoding"):
    def enc(v: String) = ObjectHeaders.metadata(Headers("Content-Encoding" -> v)).map(_.contentEncoding)
    assert(enc("aws-chunked") == Right(None))
    assert(enc("aws-chunked,gzip") == Right(Some("gzip")))
    assert(enc("gzip, AWS-CHUNKED") == Right(Some("gzip")))
    assert(enc("gzip") == Right(Some("gzip")))
    assert(enc("aws-chunked, deflate, gzip") == Right(Some("deflate, gzip")))
    assert(enc("deflate,aws-chunked,gzip") == Right(Some("deflate, gzip")))
    assert(enc("deflate,gzip") == Right(Some("deflate,gzip")))

  test("user metadata of 2048 bytes is accepted, 2049 is MetadataTooLarge"):
    val ok = Headers("x-amz-meta-k" -> "v" * 2047)
    assert(ObjectHeaders.metadata(ok).isRight)
    assert(ObjectHeaders.metadata(ok.add("x-amz-meta-x", "")) == Left(S3Error.MetadataTooLarge(2049, 2048)))

  /** A header value as it arrives: one char per octet of `s` in UTF-8. */
  private def octets(s: String): String = new String(s.getBytes(UTF_8), ISO_8859_1)
  private def user(value: String) = ObjectHeaders.metadata(Headers("x-amz-meta-m" -> value)).map(_.user)

  test("a value sent as UTF-8 octets is stored as the text they encode"):
    assert(user(octets("Hello World\u00e9")) == Right(Vector("m" -> "Hello World\u00e9")))

  test("non-ASCII octets that are not UTF-8 are read as ISO-8859-1"):
    assert(user("caf\u00e9") == Right(Vector("m" -> "caf\u00e9")))

  test("RFC 2047 encoded-words are decoded before storing"):
    assert(user("=?UTF-8?B?SGVsbG8gV29ybGTDqQ==?=") == Right(Vector("m" -> "Hello World\u00e9")))
    assert(user("=?utf-8?q?caf=C3=A9_au_lait?=") == Right(Vector("m" -> "caf\u00e9 au lait")))
    assert(user("=?ISO-8859-1?Q?caf=E9?= =?UTF-8?B?IQ==?= ok") == Right(Vector("m" -> "caf\u00e9! ok")))
    assert(user("plain =?bogus?B?xx?=") == Right(Vector("m" -> "plain =?bogus?B?xx?=")))

  test("metadata size counts the UTF-8 bytes of the stored text"):
    assert(ObjectHeaders.metadata(Headers("x-amz-meta-k" -> octets("\u00e9" * 1023))).isRight)
    assert(ObjectHeaders.metadata(Headers("x-amz-meta-k" -> octets("\u00e9" * 1024))) ==
      Left(S3Error.MetadataTooLarge(2049, 2048)))

  test("describe sends a non-ASCII value RFC 2047 encoded, an ASCII one as it is"):
    val info = ObjectInfo("k", 1, "e", Instant.EPOCH, AccountId.hashOf("o"),
      ObjectMetadata(user = Vector("m" -> "Hello World\u00e9", "a" -> "plain =?x?=")))
    val headers = ObjectHeaders.describe(info, QueryParams.empty, withChecksum = false)
    assert(headers.get("x-amz-meta-m").contains("=?UTF-8?B?SGVsbG8gV29ybGTDqQ==?="))
    assert(headers.get("x-amz-meta-a").contains("plain =?x?="))

  test("describe renders an object's headers, defaulting Content-Type"):
    val info = ObjectInfo("k", 3, "abc", Instant.parse("2026-12-06T08:09:10.500Z"), AccountId.hashOf("o"),
      ObjectMetadata(cacheControl = Some("no-cache"), user = Vector("m" -> "v")))
    val h = ObjectHeaders.describe(info, QueryParams.empty, withChecksum = false)
    assert(h.get("ETag").contains("\"abc\""))
    assert(h.get("Last-Modified").contains("Sun, 06 Dec 2026 08:09:10 GMT"))
    assert(h.get("Content-Type").contains("binary/octet-stream"))
    assert(h.get("Cache-Control").contains("no-cache"))
    assert(h.get("x-amz-meta-m").contains("v"))
    assert(h.get("Accept-Ranges").contains("bytes"))
    assert(!h.contains("Content-Encoding") && !h.contains("Expires"))

  test("response-* query parameters override the stored headers"):
    val info = ObjectInfo("k", 3, "abc", Instant.EPOCH, AccountId.hashOf("o"),
      ObjectMetadata(contentType = Some("text/plain")))
    val q = QueryParams(Vector("response-content-type" -> "a/b", "response-content-language" -> "de",
      "response-expires" -> "x", "response-cache-control" -> "c", "response-content-disposition" -> "d",
      "response-content-encoding" -> "e"))
    val h = ObjectHeaders.describe(info, q, withChecksum = false)
    assert(Seq("Content-Type", "Content-Language", "Expires", "Cache-Control", "Content-Disposition",
      "Content-Encoding").map(h.getAll) == Seq("a/b", "de", "x", "c", "d", "e").map(Vector(_)))

  test("the checksum is described only when asked for"):
    val info = ObjectInfo("k", 3, "abc", Instant.EPOCH, AccountId.hashOf("o"),
      checksum = Some(Checksum(ChecksumAlgorithm.CRC32, "AAAAAA==")))
    assert(!ObjectHeaders.describe(info, QueryParams.empty, withChecksum = false).contains("x-amz-checksum-crc32"))
    val h = ObjectHeaders.describe(info, QueryParams.empty, withChecksum = true)
    assert(h.get("x-amz-checksum-crc32").contains("AAAAAA==") && h.get("x-amz-checksum-type").contains("FULL_OBJECT"))
    assert(ObjectHeaders.checksumHeaders(Checksum(ChecksumAlgorithm.SHA256, "Zm9v", ChecksumType.Composite), Some(3)) ==
      Seq("x-amz-checksum-sha256" -> "Zm9v-3", "x-amz-checksum-type" -> "COMPOSITE"))

  private def expirationHeader(at: String, id: String): Seq[(String, String)] =
    ObjectHeaders.expirationHeader(ObjectInfo("k", 3, "abc", Instant.EPOCH, AccountId.hashOf("o"),
      expiration = Some(ObjectExpiration(Instant.parse(at), id))))

  test("x-amz-expiration has the expiry's date and the rule's id"):
    assert(expirationHeader("2012-12-23T00:00:00Z", "picture-deletion-rule") == Seq("x-amz-expiration" ->
      "expiry-date=\"Sun, 23 Dec 2012 00:00:00 GMT\", rule-id=\"picture-deletion-rule\""))
    val none = ObjectInfo("k", 3, "abc", Instant.EPOCH, AccountId.hashOf("o"))
    assert(ObjectHeaders.expirationHeader(none).isEmpty)

  test("the rule's id is URL-encoded, so it cannot break the header"):
    val Seq((_, value)) = expirationHeader("2012-12-23T00:00:00Z", "a \"b\" é\r\n"): @unchecked
    assert(value.endsWith(", rule-id=\"a%20%22b%22%20%C3%A9%0D%0A\""))

  test("an expiry past the year 9999 has no header"):
    assert(expirationHeader("9999-12-31T00:00:00Z", "r").map(_._2) ==
      Seq("expiry-date=\"Fri, 31 Dec 9999 00:00:00 GMT\", rule-id=\"r\""))
    assert(expirationHeader("+10000-01-01T00:00:00Z", "r").isEmpty)
