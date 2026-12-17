package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{Checksum, ChecksumType, ObjectInfo, ObjectMetadata}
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

  test("user metadata of 2048 bytes is accepted, 2049 is MetadataTooLarge"):
    val ok = Headers("x-amz-meta-k" -> "v" * 2047)
    assert(ObjectHeaders.metadata(ok).isRight)
    assert(ObjectHeaders.metadata(ok.add("x-amz-meta-x", "")) == Left(S3Error.MetadataTooLarge(2049, 2048)))

  test("a raw UTF-8 value is kept byte for byte and counted in bytes"):
    val latin1 = new String("Hello World\u00e9".getBytes(UTF_8), ISO_8859_1)
    assert(ObjectHeaders.metadata(Headers("x-amz-meta-meta1" -> latin1)).map(_.user) == Right(Vector("meta1" -> latin1)))

  test("describe renders an object's headers, defaulting Content-Type"):
    val info = ObjectInfo("k", 3, "abc", Instant.parse("2026-12-06T08:09:10.500Z"), "o",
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
    val info = ObjectInfo("k", 3, "abc", Instant.EPOCH, "o", ObjectMetadata(contentType = Some("text/plain")))
    val q = QueryParams(Vector("response-content-type" -> "a/b", "response-content-language" -> "de",
      "response-expires" -> "x", "response-cache-control" -> "c", "response-content-disposition" -> "d",
      "response-content-encoding" -> "e"))
    val h = ObjectHeaders.describe(info, q, withChecksum = false)
    assert(Seq("Content-Type", "Content-Language", "Expires", "Cache-Control", "Content-Disposition",
      "Content-Encoding").map(h.getAll) == Seq("a/b", "de", "x", "c", "d", "e").map(Vector(_)))

  test("the checksum is described only when asked for"):
    val info = ObjectInfo("k", 3, "abc", Instant.EPOCH, "o", checksum = Some(Checksum(ChecksumAlgorithm.CRC32, "AAAAAA==")))
    assert(!ObjectHeaders.describe(info, QueryParams.empty, withChecksum = false).contains("x-amz-checksum-crc32"))
    val h = ObjectHeaders.describe(info, QueryParams.empty, withChecksum = true)
    assert(h.get("x-amz-checksum-crc32").contains("AAAAAA==") && h.get("x-amz-checksum-type").contains("FULL_OBJECT"))
    assert(ObjectHeaders.checksumHeaders(Checksum(ChecksumAlgorithm.SHA256, "Zm9v", ChecksumType.Composite), Some(3)) ==
      Seq("x-amz-checksum-sha256" -> "Zm9v-3", "x-amz-checksum-type" -> "COMPOSITE"))
