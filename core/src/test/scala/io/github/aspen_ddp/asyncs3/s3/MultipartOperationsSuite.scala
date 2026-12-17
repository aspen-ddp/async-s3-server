package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.SigV4
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.funsuite.AnyFunSuite
import org.w3c.dom.Element
import scala.concurrent.Await
import scala.concurrent.duration.*

class MultipartOperationsSuite extends AnyFunSuite with HandlerTesting:

  /** A handler over an in-memory backend holding bucket `bkt1`, and that backend. */
  private def setup(): (S3Handler, InMemoryBackend) =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("bkt1", Creds.accessKeyId)), 5.seconds)
    (new S3Handler(S3Config(), provider, backend, clock), backend)

  private def handler(): S3Handler = setup()._1

  private def path(key: String): String = "/bkt1/" + SigV4.uriEncode(key.getBytes(UTF_8), encodeSlash = true)

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  private def ok(response: (HttpResponse, Array[Byte])): Element =
    val (r, body) = response
    assert(r.status == 200, new String(body, UTF_8))
    TestXml.parse(body)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString
  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)
  private def b64(bytes: Array[Byte]): String = Base64.getEncoder.encodeToString(bytes)

  private def checksum(alg: ChecksumAlgorithm, bytes: Array[Byte]): String =
    val d = alg.newDigest()
    d.update(ByteBuffer.wrap(bytes))
    b64(d.result())

  /** A body yielding `bytes` that records reads and cancellation. */
  private class Recording(bytes: Array[Byte] = Array.emptyByteArray) extends ByteStream:
    private val inner = ByteStream(bytes)
    val reads = AtomicInteger()
    @volatile var cancelled = false
    def read() = { reads.incrementAndGet(); inner.read() }
    def cancel() = { cancelled = true; inner.cancel() }

  private def createResponse(h: S3Handler, key: String, headers: Headers = Headers.empty)
    : (HttpResponse, Array[Byte]) =
    send(h, signed("POST", path(key), "uploads", headers = headers))

  /** Creates an upload and returns its id. */
  private def create(h: S3Handler, key: String, headers: Headers = Headers.empty): String =
    TestXml.child(ok(createResponse(h, key, headers)), "UploadId").get

  private def uploadPart(h: S3Handler, key: String, id: String, n: Int, bytes: Array[Byte],
    headers: Headers = Headers.empty): (HttpResponse, Array[Byte]) =
    send(h, signed("PUT", path(key), s"partNumber=$n&uploadId=$id", payload = SigV4.sha256Hex(bytes),
      body = ByteStream(bytes), headers = headers.add("Content-Length", bytes.length.toString)))

  test("CreateMultipartUpload answers the upload id"):
    val h = handler()
    val (r, body) = createResponse(h, "k")
    assert(r.status == 200 && r.headers.get("Content-Type").contains("application/xml"))
    assert(r.headers.get("x-amz-checksum-algorithm").isEmpty)
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "InitiateMultipartUploadResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(TestXml.child(doc, "Bucket").contains("bkt1") && TestXml.child(doc, "Key").contains("k"))
    assert(TestXml.child(doc, "UploadId").exists(_.nonEmpty))

  test("a key with special characters is echoed exactly"):
    val h = handler()
    val key = " a&b<ü "
    assert(TestXml.child(ok(createResponse(h, key)), "Key").contains(key))

  test("the checksum algorithm and type are resolved and echoed"):
    val h = handler()
    def resolved(headers: (String, String)*): (Option[String], Option[String]) =
      val (r, body) = createResponse(h, "k", Headers(headers*))
      assert(r.status == 200, new String(body, UTF_8))
      (r.headers.get("x-amz-checksum-algorithm"), r.headers.get("x-amz-checksum-type"))
    assert(resolved("x-amz-checksum-algorithm" -> "crc32") == (Some("CRC32"), Some("COMPOSITE")))
    assert(resolved("x-amz-checksum-algorithm" -> "CRC64NVME") == (Some("CRC64NVME"), Some("FULL_OBJECT")))
    assert(resolved("x-amz-checksum-algorithm" -> "CRC32C", "x-amz-checksum-type" -> "full_object") ==
      (Some("CRC32C"), Some("FULL_OBJECT")))

  test("bad checksum headers are InvalidRequest"):
    val h = handler()
    for headers <- Seq(
        Headers("x-amz-checksum-algorithm" -> "MD5"),
        Headers("x-amz-checksum-algorithm" -> "CRC32", "x-amz-checksum-type" -> "PARTIAL"),
        Headers("x-amz-checksum-type" -> "COMPOSITE"),
        Headers("x-amz-checksum-algorithm" -> "CRC64NVME", "x-amz-checksum-type" -> "COMPOSITE"),
        Headers("x-amz-checksum-algorithm" -> "SHA256", "x-amz-checksum-type" -> "FULL_OBJECT")) do
      val (r, body) = createResponse(h, "k", headers)
      assert(r.status == 400 && code(body).contains("InvalidRequest"), headers)

  test("later-phase headers on Create are NotImplemented"):
    val (r, body) = createResponse(handler(), "k", Headers("x-amz-tagging" -> "a=b"))
    assert(r.status == 501 && code(body).contains("NotImplemented"))

  test("UploadPart answers the part's ETag and checksum"):
    val h = handler()
    val id = create(h, "k")
    val bytes = "abc".getBytes(UTF_8)
    val (r, body) = uploadPart(h, "k", id, 1, bytes)
    assert(r.status == 200, new String(body, UTF_8))
    assert(r.headers.get("ETag").contains("\"" + hex(md5(bytes)) + "\""))
    val crc = checksum(ChecksumAlgorithm.CRC32, bytes)
    val (r2, _) = uploadPart(h, "k", id, 2, bytes, Headers("x-amz-checksum-crc32" -> crc))
    assert(r2.status == 200 && r2.headers.get("x-amz-checksum-crc32").contains(crc))
    assert(r2.headers.get("x-amz-checksum-type").isEmpty)

  test("a bad partNumber is InvalidArgument"):
    val h = handler()
    val id = create(h, "k")
    for query <- Seq(s"uploadId=$id", s"partNumber=0&uploadId=$id", s"partNumber=10001&uploadId=$id",
        s"partNumber=x&uploadId=$id", s"partNumber=-1&uploadId=$id") do
      val body = Recording("abc".getBytes(UTF_8))
      val (r, doc) = send(h, signed("PUT", path("k"), query, body = body, headers = Headers("Content-Length" -> "3")))
      assert(r.status == 400 && code(doc).contains("InvalidArgument"), query)
      assert(TestXml.child(TestXml.parse(doc), "ArgumentName").contains("partNumber"), query)
      assert(body.cancelled, query)

  test("UploadPart without a length, or too large, is refused unread"):
    val h = handler()
    val id = create(h, "k")
    for (headers, status, expected) <- Seq(
        (Headers.empty, 411, "MissingContentLength"),
        (Headers("Content-Length" -> "5368709121"), 400, "EntityTooLarge")) do
      val body = Recording("abc".getBytes(UTF_8))
      val (r, doc) = send(h, signed("PUT", path("k"), s"partNumber=1&uploadId=$id", body = body, headers = headers))
      assert(r.status == status && code(doc).contains(expected))
      assert(body.cancelled && body.reads.get == 0)

  test("UploadPart to a missing upload is NoSuchUpload"):
    val (r, body) = uploadPart(handler(), "k", "nosuchupload", 1, "abc".getBytes(UTF_8))
    assert(r.status == 404 && code(body).contains("NoSuchUpload"))
    assert(TestXml.child(TestXml.parse(body), "UploadId").contains("nosuchupload"))

  test("a part with a wrong Content-MD5 is BadDigest and not stored"):
    val (h, backend) = setup()
    val id = create(h, "k")
    val (r, body) = uploadPart(h, "k", id, 1, "abc".getBytes(UTF_8), Headers("Content-MD5" -> "1B2M2Y8AsgTpgAmY7PhCfg=="))
    assert(r.status == 400 && code(body).contains("BadDigest"))
    assert(Await.result(backend.listParts(ListPartsRequest("bkt1", "k", id)), 5.seconds).parts.isEmpty)

  test("AbortMultipartUpload answers 204; a second abort is NoSuchUpload"):
    val h = handler()
    val id = create(h, "k")
    assert(send(h, signed("DELETE", path("k"), s"uploadId=$id"))._1.status == 204)
    val (r, body) = send(h, signed("DELETE", path("k"), s"uploadId=$id"))
    assert(r.status == 404 && code(body).contains("NoSuchUpload"))
