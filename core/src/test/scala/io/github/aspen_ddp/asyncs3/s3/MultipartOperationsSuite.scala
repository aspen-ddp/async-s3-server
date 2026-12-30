package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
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

class MultipartOperationsSuite extends AnyFunSuite with ObjectAclTesting:

  /** A handler over an in-memory backend holding bucket `bkt1`, and that backend. */
  private def setup(config: S3Config = S3Config()): (S3Handler, InMemoryBackend) =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    (new S3Handler(config, provider, backend, clock), backend)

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
    assert(resolved("x-amz-checksum-algorithm" -> "xxhash3") == (Some("XXHASH3"), Some("COMPOSITE")))
    assert(resolved("x-amz-checksum-algorithm" -> "CRC32C", "x-amz-checksum-type" -> "full_object") ==
      (Some("CRC32C"), Some("FULL_OBJECT")))

  test("bad checksum headers are InvalidRequest"):
    val h = handler()
    for headers <- Seq(
        Headers("x-amz-checksum-algorithm" -> "SHA384"),
        Headers("x-amz-checksum-algorithm" -> "CRC32", "x-amz-checksum-type" -> "PARTIAL"),
        Headers("x-amz-checksum-type" -> "COMPOSITE"),
        Headers("x-amz-checksum-algorithm" -> "CRC64NVME", "x-amz-checksum-type" -> "COMPOSITE"),
        Headers("x-amz-checksum-algorithm" -> "SHA256", "x-amz-checksum-type" -> "FULL_OBJECT"),
        Headers("x-amz-checksum-algorithm" -> "MD5", "x-amz-checksum-type" -> "FULL_OBJECT")) do
      val (r, body) = createResponse(h, "k", headers)
      assert(r.status == 400 && code(body).contains("InvalidRequest"), headers)

  test("later-phase headers on Create are NotImplemented"):
    val (r, body) = createResponse(handler(), "k", Headers("x-amz-website-redirect-location" -> "/x"))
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
    assert(Await.result(backend.listParts(ListPartsRequest(Always, "bkt1", "k", id)), 5.seconds).parts.isEmpty)

  test("AbortMultipartUpload answers 204; a second abort is NoSuchUpload"):
    val h = handler()
    val id = create(h, "k")
    assert(send(h, signed("DELETE", path("k"), s"uploadId=$id"))._1.status == 204)
    val (r, body) = send(h, signed("DELETE", path("k"), s"uploadId=$id"))
    assert(r.status == 404 && code(body).contains("NoSuchUpload"))

  // ---- CompleteMultipartUpload ----

  private def completeXml(h: S3Handler, key: String, id: String, xml: String, headers: Headers = Headers.empty)
    : (HttpResponse, Array[Byte]) =
    val bytes = xml.getBytes(UTF_8)
    send(h, signed("POST", path(key), s"uploadId=$id", payload = SigV4.sha256Hex(bytes), body = ByteStream(bytes),
      headers = headers.add("Content-Length", bytes.length.toString).add("Host", "s3.example.com")))

  private def partsXml(parts: Seq[(Int, String)], root: String = "CompleteMultipartUpload"): String =
    parts.map((n, e) => s"<Part><PartNumber>$n</PartNumber><ETag>&quot;$e&quot;</ETag></Part>")
      .mkString(s"<$root>", "", s"</$root>")

  private def complete(h: S3Handler, key: String, id: String, parts: Seq[(Int, String)],
    headers: Headers = Headers.empty): (HttpResponse, Array[Byte]) =
    completeXml(h, key, id, partsXml(parts), headers)

  private val big = Array.fill[Byte](5 << 20)(1)
  private val tail = "end".getBytes(UTF_8)

  /** An upload of `k` with parts 1 (5 MiB) and 2 (3 bytes); its id and the parts' ETags. */
  private def twoParts(h: S3Handler, headers: Headers = Headers.empty, partHeaders: Int => Headers = _ => Headers.empty)
    : (String, Seq[(Int, String)]) =
    val id = create(h, "k", headers)
    val etags = Seq(1 -> big, 2 -> tail).map: (n, bytes) =>
      val (r, body) = uploadPart(h, "k", id, n, bytes, partHeaders(n))
      assert(r.status == 200, new String(body, UTF_8))
      n -> r.headers.get("ETag").get.stripPrefix("\"").stripSuffix("\"")
    (id, etags)

  test("Location uses S3Config.publicEndpoint when set, in place of http:// and the Host header"):
    val h = setup(S3Config(publicEndpoint = Some("https://s3.public.example:8443/")))._1
    val (id, parts) = twoParts(h)
    val doc = ok(complete(h, "k", id, parts))
    assert(TestXml.child(doc, "Location").contains("https://s3.public.example:8443/bkt1/k"))

  test("a completion's condition: 412 over an object, the upload stays; 200 once it holds"):
    val h = handler()
    val old = "old".getBytes(UTF_8)
    send(h, signed("PUT", path("k"), payload = SigV4.sha256Hex(old), body = ByteStream(old),
      headers = Headers("Content-Length" -> "3")))
    val id = create(h, "k")
    val etag = uploadPart(h, "k", id, 1, tail)._1.headers.get("ETag").get.stripPrefix("\"").stripSuffix("\"")
    def completing(headers: (String, String)*) = complete(h, "k", id, Seq(1 -> etag), Headers(headers*))
    val (r, body) = completing("If-None-Match" -> "*")
    assert(r.status == 412 && code(body).contains("PreconditionFailed"))
    val (both, bothBody) = completing("If-None-Match" -> "*", "If-Match" -> "*")
    assert(both.status == 400 && code(bothBody).contains("InvalidRequest"))
    assert(new String(send(h, signed("GET", path("k")))._2, UTF_8) == "old")
    assert(send(h, signed("GET", path("k"), s"uploadId=$id"))._1.status == 200)
    assert(send(h, signed("DELETE", path("k")))._1.status == 204)
    ok(completing("If-None-Match" -> "*"))
    assert(new String(send(h, signed("GET", path("k")))._2, UTF_8) == "end")

  test("a completion with If-Unmodified-Since is NotImplemented and completes nothing"):
    val h = handler()
    val id = create(h, "k")
    val etag = uploadPart(h, "k", id, 1, tail)._1.headers.get("ETag").get.stripPrefix("\"").stripSuffix("\"")
    val (r, body) = complete(h, "k", id, Seq(1 -> etag),
      Headers("If-Unmodified-Since" -> "Sat, 29 Oct 1994 19:43:31 GMT"))
    assert(r.status == 501 && code(body).contains("NotImplemented"))
    assert(send(h, signed("GET", path("k")))._1.status == 404)
    assert(send(h, signed("GET", path("k"), s"uploadId=$id"))._1.status == 200)

  private def checksumOf(alg: ChecksumAlgorithm, bytes: Array[Byte]): String =
    val d = alg.newDigest()
    d.update(ByteBuffer.wrap(bytes))
    alg.encode(d.result())
  private def crc64(bytes: Array[Byte]): String = checksumOf(ChecksumAlgorithm.CRC64NVME, bytes)
  private def crc32(bytes: Array[Byte]): String = checksumOf(ChecksumAlgorithm.CRC32, bytes)

  test("an upload without a checksum algorithm gets S3's default: a full-object CRC64NVME combined from its parts"):
    val h = handler()
    val (id, parts) = twoParts(h)
    val doc = ok(complete(h, "k", id, parts))
    assert(TestXml.child(doc, "ChecksumCRC64NVME").contains(crc64(big ++ tail)))
    assert(TestXml.child(doc, "ChecksumType").contains("FULL_OBJECT"))
    val (r, _) = send(h, signed("HEAD", path("k"), headers = Headers("x-amz-checksum-mode" -> "ENABLED")))
    assert(r.headers.get("x-amz-checksum-crc64nvme").contains(crc64(big ++ tail)))
    assert(r.headers.get("x-amz-checksum-type").contains("FULL_OBJECT"))

  test("a whole-object checksum on completing an upload created without an algorithm is InvalidRequest, default or not"):
    val h = handler()
    val (id, parts) = twoParts(h)
    val (r, body) = complete(h, "k", id, parts, Headers("x-amz-checksum-crc64nvme" -> crc64(big ++ tail)))
    assert(r.status == 400 && code(body).contains("InvalidRequest"))
    assert(TestXml.child(TestXml.parse(body), "Message").contains("The upload was created without a checksum algorithm"))

  test("an upload without an algorithm whose parts sent other checksums gets no object checksum"):
    val h = handler()
    val (id, parts) = twoParts(h, partHeaders = n =>
      if n == 1 then Headers("x-amz-checksum-crc32" -> crc32(big)) else Headers.empty)
    val doc = ok(complete(h, "k", id, parts))
    assert(Seq("ChecksumCRC64NVME", "ChecksumCRC32", "ChecksumType").forall(TestXml.child(doc, _).isEmpty))

  test("a part without a checksum, in an upload with an algorithm, is refused naming none, not the default"):
    val h = handler()
    val id = create(h, "k", Headers("x-amz-checksum-algorithm" -> "CRC32"))
    val (r, body) = uploadPart(h, "k", id, 1, tail)
    assert(r.status == 400 && code(body).contains("InvalidRequest"))
    assert(TestXml.child(TestXml.parse(body), "Message").contains(
      "Checksum Type mismatch occurred, expected checksum Type: crc32, actual checksum Type: null"))

  test("CompleteMultipartUpload makes the object"):
    val h = handler()
    val (id, parts) = twoParts(h)
    val doc = ok(complete(h, "k", id, parts))
    val etag = "\"" + hex(md5(md5(big) ++ md5(tail))) + "-2\""
    assert(doc.getLocalName == "CompleteMultipartUploadResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(TestXml.child(doc, "Location").contains("http://s3.example.com/bkt1/k"))
    assert(TestXml.child(doc, "Bucket").contains("bkt1") && TestXml.child(doc, "Key").contains("k"))
    assert(TestXml.child(doc, "ETag").contains(etag))
    val r = Await.result(h.handle(signed("GET", path("k"))), 5.seconds)
    val bytes = Await.result(ByteStream.readAll(r.body, 6 << 20), 5.seconds)
    assert(r.status == 200 && r.headers.get("ETag").contains(etag) && bytes.sameElements(big ++ tail))

  test("a retried completion answers the same object"):
    val h = handler()
    val (id, parts) = twoParts(h)
    val first = TestXml.child(ok(complete(h, "k", id, parts)), "ETag")
    assert(TestXml.child(ok(complete(h, "k", id, parts)), "ETag") == first)

  test("malformed completions are MalformedXML and complete nothing"):
    val h = handler()
    val id = create(h, "k")
    val (r1, _) = uploadPart(h, "k", id, 1, tail)
    val etag = r1.headers.get("ETag").get.stripPrefix("\"").stripSuffix("\"")
    val manyParts = (1 to 10001).map(n => s"<Part><PartNumber>$n</PartNumber><ETag>$etag</ETag></Part>").mkString
    for xml <- Seq(
        "",
        "not xml",
        s"<Parts><Part><PartNumber>1</PartNumber><ETag>$etag</ETag></Part></Parts>",
        "<CompleteMultipartUpload></CompleteMultipartUpload>",
        s"<CompleteMultipartUpload><Part><ETag>$etag</ETag></Part></CompleteMultipartUpload>",
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>",
        s"<CompleteMultipartUpload><Part><PartNumber>x</PartNumber><ETag>$etag</ETag></Part></CompleteMultipartUpload>",
        s"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><PartNumber>1</PartNumber><ETag>$etag</ETag></Part></CompleteMultipartUpload>",
        s"<CompleteMultipartUpload>$manyParts</CompleteMultipartUpload>") do
      val (r, body) = completeXml(h, "k", id, xml)
      assert(r.status == 400 && code(body).contains("MalformedXML"), xml.take(80))
    ok(complete(h, "k", id, Seq(1 -> etag)))

  test("CompletedMultipartUpload is accepted as the root"):
    val h = handler()
    val (id, parts) = twoParts(h)
    ok(completeXml(h, "k", id, partsXml(parts, "CompletedMultipartUpload")))

  test("part errors are rendered"):
    val h = handler()
    val (id, parts) = twoParts(h)
    def error(parts: Seq[(Int, String)], uploadId: String = id): (Int, Option[String], org.w3c.dom.Element) =
      val (r, body) = complete(h, "k", uploadId, parts)
      (r.status, code(body), TestXml.parse(body))
    assert(error(Seq(1 -> parts(0)._2, 2 -> ("f" * 32))).take(2) == (400, Some("InvalidPart")))
    assert(error(parts.reverse).take(2) == (400, Some("InvalidPartOrder")))
    val small = create(h, "small")
    val smallEtags = Seq(1, 2).map: n =>
      n -> uploadPart(h, "small", small, n, Array(n.toByte))._1.headers.get("ETag").get.stripPrefix("\"").stripSuffix("\"")
    val (r, body) = completeXml(h, "small", small, partsXml(smallEtags))
    val doc = TestXml.parse(body)
    assert(r.status == 400 && code(body).contains("EntityTooSmall"))
    assert(TestXml.child(doc, "ProposedSize").contains("1") && TestXml.child(doc, "MinSizeAllowed").contains("5242880"))
    assert(error(parts, "nosuchupload").take(2) == (404, Some("NoSuchUpload")))

  test("the checksum header is the object's, not the body's"):
    val h = handler()
    val sha = ChecksumAlgorithm.SHA256
    val id = create(h, "k", Headers("x-amz-checksum-algorithm" -> "SHA256"))
    val partSum = checksum(sha, tail)
    val (r1, _) = uploadPart(h, "k", id, 1, tail, Headers("x-amz-checksum-sha256" -> partSum))
    val etag = r1.headers.get("ETag").get.stripPrefix("\"").stripSuffix("\"")
    val composite = checksum(sha, Base64.getDecoder.decode(partSum)) + "-1"
    def withPartSum(sum: String) =
      s"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$etag</ETag>" +
        s"<ChecksumSHA256>$sum</ChecksumSHA256></Part></CompleteMultipartUpload>"
    val (bad, badBody) = completeXml(h, "k", id, withPartSum(partSum), Headers("x-amz-checksum-sha256" -> "bad"))
    assert(bad.status == 400 && code(badBody).contains("BadDigest"))
    val (wrongPart, wrongBody) = completeXml(h, "k", id, withPartSum(checksum(sha, big)))
    assert(wrongPart.status == 400 && code(wrongBody).contains("InvalidPart"))
    val doc = ok(completeXml(h, "k", id, withPartSum(partSum), Headers("x-amz-checksum-sha256" -> composite)))
    assert(TestXml.child(doc, "ChecksumSHA256").contains(composite))
    assert(TestXml.child(doc, "ChecksumType").contains("COMPOSITE"))

  test("a full-object CRC upload answers the combined CRC"):
    val h = handler()
    val crc = ChecksumAlgorithm.CRC32
    val (id, parts) = twoParts(h, Headers("x-amz-checksum-algorithm" -> "CRC32", "x-amz-checksum-type" -> "FULL_OBJECT"),
      n => Headers("x-amz-checksum-crc32" -> checksum(crc, if n == 1 then big else tail)))
    val doc = ok(complete(h, "k", id, parts))
    val whole = checksum(crc, big ++ tail)
    assert(TestXml.child(doc, "ChecksumCRC32").contains(whole))
    assert(TestXml.child(doc, "ChecksumType").contains("FULL_OBJECT"))
    val (r, _) = send(h, signed("HEAD", path("k"), headers = Headers("x-amz-checksum-mode" -> "ENABLED")))
    assert(r.headers.get("x-amz-checksum-crc32").contains(whole))
    assert(r.headers.get("x-amz-checksum-type").contains("FULL_OBJECT"))

  test("x-amz-mp-object-size is checked"):
    val h = handler()
    val (id, parts) = twoParts(h)
    val total = (big.length + tail.length).toString
    val (wrong, wrongBody) = complete(h, "k", id, parts, Headers("x-amz-mp-object-size" -> "7"))
    assert(wrong.status == 400 && code(wrongBody).contains("InvalidRequest"))
    val (junk, junkBody) = complete(h, "k", id, parts, Headers("x-amz-mp-object-size" -> "abc"))
    assert(junk.status == 400 && code(junkBody).contains("InvalidArgument"))
    ok(complete(h, "k", id, parts, Headers("x-amz-mp-object-size" -> total)))

  test("a body over 8 MiB is MalformedXML"):
    val h = handler()
    val id = create(h, "k")
    val body = Recording("<CompleteMultipartUpload/>".getBytes(UTF_8))
    val (r, doc) = send(h, signed("POST", path("k"), s"uploadId=$id", body = body,
      headers = Headers("Content-Length" -> "8388609")))
    assert(r.status == 400 && code(doc).contains("MalformedXML"))
    assert(body.cancelled && body.reads.get == 0)
    assert(MultipartOperations.MaxCompleteBytes == 8L << 20)

  // ---- ListParts and ListMultipartUploads ----

  private def elements(doc: Element, name: String): Vector[Element] =
    val nodes = doc.getChildNodes
    (0 until nodes.getLength).map(nodes.item).collect { case c: Element if c.getLocalName == name => c }.toVector

  private def nested(e: Element, outer: String, inner: String): Option[String] =
    elements(e, outer).headOption.flatMap(TestXml.child(_, inner))

  private def listParts(h: S3Handler, key: String, id: String, extra: String = ""): (HttpResponse, Array[Byte]) =
    send(h, signed("GET", path(key), s"uploadId=$id$extra"))

  private def listUploads(h: S3Handler, query: String = "", bucket: String = "bkt1"): (HttpResponse, Array[Byte]) =
    send(h, signed("GET", s"/$bucket", if query.isEmpty then "uploads" else s"uploads&$query"))

  test("ListParts lists the parts"):
    val h = handler()
    val id = create(h, "k")
    uploadPart(h, "k", id, 2, "bb".getBytes(UTF_8))
    uploadPart(h, "k", id, 1, "a".getBytes(UTF_8))
    val doc = ok(listParts(h, "k", id))
    assert(doc.getLocalName == "ListPartsResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    for (name, value) <- Seq("Bucket" -> "bkt1", "Key" -> "k", "UploadId" -> id, "PartNumberMarker" -> "0",
        "NextPartNumberMarker" -> "2", "MaxParts" -> "1000", "IsTruncated" -> "false", "StorageClass" -> "STANDARD") do
      assert(TestXml.child(doc, name).contains(value), name)
    assert(nested(doc, "Initiator", "ID").contains(Creds.account.toString))
    assert(nested(doc, "Owner", "ID").contains(Creds.account.toString))
    val parts = elements(doc, "Part")
    assert(parts.flatMap(TestXml.child(_, "PartNumber")) == Vector("1", "2"))
    assert(TestXml.child(parts(0), "ETag").contains("\"" + hex(md5("a".getBytes(UTF_8))) + "\""))
    assert(parts.flatMap(TestXml.child(_, "Size")) == Vector("1", "2"))
    assert(TestXml.child(parts(0), "LastModified").contains("2026-12-06T08:09:10.000Z"))

  test("ListParts pages"):
    val h = handler()
    val id = create(h, "k")
    (1 to 3).foreach(n => uploadPart(h, "k", id, n, Array(n.toByte)))
    val first = ok(listParts(h, "k", id, "&max-parts=2"))
    assert(elements(first, "Part").flatMap(TestXml.child(_, "PartNumber")) == Vector("1", "2"))
    assert(TestXml.child(first, "IsTruncated").contains("true"))
    assert(TestXml.child(first, "NextPartNumberMarker").contains("2"))
    val rest = ok(listParts(h, "k", id, "&part-number-marker=2"))
    assert(elements(rest, "Part").flatMap(TestXml.child(_, "PartNumber")) == Vector("3"))
    assert(TestXml.child(rest, "PartNumberMarker").contains("2"))

  test("ListParts parameters are checked"):
    val h = handler()
    val id = create(h, "k")
    for (param, extra) <- Seq("max-parts" -> "&max-parts=x", "part-number-marker" -> "&part-number-marker=x") do
      val (r, body) = listParts(h, "k", id, extra)
      assert(r.status == 400 && code(body).contains("InvalidArgument"), param)
      assert(TestXml.child(TestXml.parse(body), "ArgumentName").contains(param))
    assert(TestXml.child(ok(listParts(h, "k", id, "&max-parts=5000")), "MaxParts").contains("1000"))
    val (r, body) = listParts(h, "k", "nosuchupload")
    assert(r.status == 404 && code(body).contains("NoSuchUpload"))

  test("ListParts shows checksums"):
    val h = handler()
    val id = create(h, "k", Headers("x-amz-checksum-algorithm" -> "CRC32"))
    val bytes = "abc".getBytes(UTF_8)
    val crc = checksum(ChecksumAlgorithm.CRC32, bytes)
    uploadPart(h, "k", id, 1, bytes, Headers("x-amz-checksum-crc32" -> crc))
    val doc = ok(listParts(h, "k", id))
    assert(TestXml.child(doc, "ChecksumAlgorithm").contains("CRC32"))
    assert(TestXml.child(doc, "ChecksumType").contains("COMPOSITE"))
    assert(TestXml.child(elements(doc, "Part").head, "ChecksumCRC32").contains(crc))

  test("ListMultipartUploads lists uploads"):
    val h = handler()
    val b1 = create(h, "b")
    val a = create(h, "a")
    val b2 = create(h, "b")
    val doc = ok(listUploads(h))
    assert(doc.getLocalName == "ListMultipartUploadsResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    for (name, value) <- Seq("Bucket" -> "bkt1", "KeyMarker" -> "", "UploadIdMarker" -> "", "Prefix" -> "",
        "MaxUploads" -> "1000", "IsTruncated" -> "false") do
      assert(TestXml.child(doc, name).contains(value), name)
    val uploads = elements(doc, "Upload")
    assert(uploads.flatMap(TestXml.child(_, "Key")) == Vector("a", "b", "b"))
    assert(uploads.flatMap(TestXml.child(_, "UploadId")) == Vector(a, b1, b2))
    assert(nested(uploads(0), "Initiator", "ID").contains(Creds.account.toString))
    assert(nested(uploads(0), "Owner", "DisplayName").contains(Creds.account.toString))
    assert(TestXml.child(uploads(0), "StorageClass").contains("STANDARD"))
    assert(TestXml.child(uploads(0), "Initiated").contains("2026-12-06T08:09:10.000Z"))

  test("ListMultipartUploads pages with key-marker and upload-id-marker"):
    val h = handler()
    create(h, "a")
    val b1 = create(h, "b")
    val b2 = create(h, "b")
    val first = ok(listUploads(h, "max-uploads=2"))
    assert(elements(first, "Upload").flatMap(TestXml.child(_, "Key")) == Vector("a", "b"))
    assert(TestXml.child(first, "IsTruncated").contains("true"))
    assert(TestXml.child(first, "NextKeyMarker").contains("b"))
    assert(TestXml.child(first, "NextUploadIdMarker").contains(b1))
    val next = ok(listUploads(h, s"key-marker=b&upload-id-marker=$b1"))
    assert(elements(next, "Upload").flatMap(TestXml.child(_, "UploadId")) == Vector(b2))
    assert(TestXml.child(next, "KeyMarker").contains("b") && TestXml.child(next, "UploadIdMarker").contains(b1))
    val ignored = ok(listUploads(h, s"upload-id-marker=$b1"))
    assert(elements(ignored, "Upload").size == 3)

  test("encoding-type=url encodes keys and prefixes"):
    val h = handler()
    create(h, "x y/ü")
    val grouped = ok(listUploads(h, "delimiter=%2F&encoding-type=url"))
    assert(nested(grouped, "CommonPrefixes", "Prefix").contains("x%20y/"))
    assert(TestXml.child(grouped, "EncodingType").contains("url"))
    val listed = ok(listUploads(h, "prefix=x%20y%2F&encoding-type=url"))
    assert(elements(listed, "Upload").flatMap(TestXml.child(_, "Key")) == Vector("x%20y/%C3%BC"))
    assert(TestXml.child(listed, "Prefix").contains("x%20y/"))

  test("ListMultipartUploads of a missing bucket is NoSuchBucket"):
    val (r, body) = listUploads(handler(), bucket = "nobkt")
    assert(r.status == 404 && code(body).contains("NoSuchBucket"))

  test("GET and HEAD of a part show the part's checksum with checksum mode"):
    val h = handler()
    val sha = ChecksumAlgorithm.SHA256
    val (id, parts) = twoParts(h, Headers("x-amz-checksum-algorithm" -> "SHA256"),
      n => Headers("x-amz-checksum-sha256" -> checksum(sha, if n == 1 then big else tail)))
    ok(complete(h, "k", id, parts))
    for method <- Seq("GET", "HEAD") do
      val (r, _) = send(h, signed(method, path("k"), "partNumber=2", headers = Headers("x-amz-checksum-mode" -> "ENABLED")))
      assert(r.status == 206, method)
      assert(r.headers.get("x-amz-checksum-sha256").contains(checksum(sha, tail)), method)
      assert(r.headers.get("x-amz-checksum-type").contains("COMPOSITE"), method)
      val (plain, _) = send(h, signed(method, path("k"), "partNumber=2"))
      assert(plain.headers.get("x-amz-checksum-sha256").isEmpty, method)

  test("a key with special characters round-trips through Complete and both listings"):
    val h = handler()
    val key = " a&b<ü "
    val id = create(h, key)
    val (r1, _) = uploadPart(h, key, id, 1, tail)
    val etag = r1.headers.get("ETag").get.stripPrefix("\"").stripSuffix("\"")
    assert(TestXml.child(ok(listParts(h, key, id)), "Key").contains(key))
    assert(elements(ok(listUploads(h)), "Upload").flatMap(TestXml.child(_, "Key")) == Vector(key))
    val doc = ok(complete(h, key, id, Seq(1 -> etag)))
    assert(TestXml.child(doc, "Key").contains(key))
    assert(TestXml.child(doc, "Location").contains("http://s3.example.com" + path(key)))

  test("a completion retried after the key was overwritten is NoSuchUpload"):
    val h = handler()
    val (id, parts) = twoParts(h)
    ok(complete(h, "k", id, parts))
    assert(send(h, signed("PUT", path("k"), payload = SigV4.sha256Hex(tail), body = ByteStream(tail),
      headers = Headers("Content-Length" -> "3")))._1.status == 200)
    val (r, body) = complete(h, "k", id, parts)
    assert(r.status == 404 && code(body).contains("NoSuchUpload"))

  test("x-amz-checksum-type on completion must match the upload's"):
    val h = handler()
    val sha = ChecksumAlgorithm.SHA256
    val (id, parts) = twoParts(h, Headers("x-amz-checksum-algorithm" -> "SHA256"),
      n => Headers("x-amz-checksum-sha256" -> checksum(sha, if n == 1 then big else tail)))
    for value <- Seq("FULL_OBJECT", "bogus") do
      val (r, body) = complete(h, "k", id, parts, Headers("x-amz-checksum-type" -> value))
      assert(r.status == 400 && code(body).contains("InvalidRequest"), value)
    ok(complete(h, "k", id, parts, Headers("x-amz-checksum-type" -> "composite")))

  private def begin(world: AclWorld, key: String, headers: Seq[(String, String)], who: Credentials): String =
    TestXml.child(ok(world.request("POST", s"/bucket/$key", "uploads", headers, who = Some(who))), "UploadId").get

  private def finish(world: AclWorld, key: String, id: String, who: Credentials): Unit =
    val (r, _) = world.request("PUT", s"/bucket/$key", s"partNumber=1&uploadId=$id", body = "part", who = Some(who))
    val etag = r.headers.get("ETag").get
    ok(world.request("POST", s"/bucket/$key", s"uploadId=$id", body = "<CompleteMultipartUpload><Part>" +
      s"<PartNumber>1</PartNumber><ETag>$etag</ETag></Part></CompleteMultipartUpload>", who = Some(who)))

  test("a completed upload has the ACL it was begun with, also once ACLs are off or blocked"):
    val world = AclWorld()
    def unsigned() = world.request("GET", "/bucket/up", who = None)._1.status
    val id = begin(world, "up", Seq("x-amz-acl" -> "public-read"), Creds)
    world.own(Some(ObjectOwnership.BucketOwnerEnforced))
    world.block(PublicAccessBlock(blockPublicAcls = true))
    finish(world, "up", id, Creds)
    assert(unsigned() == 403)
    world.own(Some(ObjectOwnership.ObjectWriter))
    assert(unsigned() == 200)
    finish(world, "up", begin(world, "up", Nil, Creds), Creds)
    assert(unsigned() == 403)

  test("an upload's ACL is judged as it is begun, and nothing begins if it is refused"):
    val world = AclWorld()
    world.grant(Permission.Write)
    for acl <- Seq("public-read", "authenticated-read") do
      val answer = world.request("POST", "/bucket/up", "uploads", Seq("x-amz-acl" -> acl), who = Some(Other))
      assert(refusal(answer) == (403, Some("AccessDenied")), acl)
    val listed = Await.result(world.backend.listMultipartUploads(ListUploadsRequest(Always, "bucket")), 5.seconds)
    assert(listed.uploads.isEmpty)
    val id = begin(world, "up", FullControl, Other)
    finish(world, "up", id, Other)
    assert(world.info("bucket", "up").get.acl == ObjectAcl(bucketOwnerFullControl = true))

  test("ListParts and ListMultipartUploads show the owner by the Object Ownership, and the initiator as it is"):
    val world = AclWorld()
    world.grant(Permission.Write)
    val full = begin(world, "full", FullControl, Other)
    val plain = begin(world, "plain", Nil, Other)
    for (ownership, ofFull, ofPlain) <- ShownOwners do
      world.own(ownership)
      val uploads = elements(ok(world.request("GET", "/bucket", "uploads")), "Upload")
      val parts = for (key, id) <- Seq("full" -> full, "plain" -> plain) yield
        ok(world.request("GET", s"/bucket/$key", s"uploadId=$id", who = Some(Other)))
      for shown <- Seq(uploads, parts) do
        assert(shown.map(nested(_, "Owner", "ID").get) == Seq(ofFull, ofPlain).map(_.toString), ownership)
        assert(shown.map(nested(_, "Initiator", "ID").get).forall(_ == Other.account.toString), ownership)

  test("a completed upload has the tags it was begun with, completed again too; a part's x-amz-tagging is ignored"):
    val world = AclWorld()
    def tags = world.info("bucket", "up").map(_.tags.entries)
    val id = begin(world, "up", Seq("x-amz-tagging" -> "b=2&a=1"), Creds)
    val ignored = Seq("x-amz-tagging" -> "a=%zz")
    val (part, _) = world.request("PUT", "/bucket/up", s"partNumber=1&uploadId=$id", ignored, "part")
    assert(part.status == 200)
    val list = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>" +
      s"<ETag>${part.headers.get("ETag").get}</ETag></Part></CompleteMultipartUpload>"
    for _ <- 1 to 2 do
      ok(world.request("POST", "/bucket/up", s"uploadId=$id", body = list))
      assert(tags.contains(Vector("a" -> "1", "b" -> "2")))
    finish(world, "up", begin(world, "up", Nil, Creds), Creds)
    assert(tags.contains(Vector.empty))

  test("a bad x-amz-tagging is refused as an upload is begun"):
    for (value, error) <- Seq("a=%zz" -> "InvalidArgument", "a=1&a=2" -> "InvalidTag") do
      val (h, backend) = setup()
      val (r, body) = createResponse(h, "k", Headers("x-amz-tagging" -> value))
      assert(r.status == 400 && code(body).contains(error), value)
      val listed = Await.result(backend.listMultipartUploads(ListUploadsRequest(Always, "bkt1")), 5.seconds)
      assert(listed.uploads.isEmpty, value)

  test("x-amz-expiration is on a completion, made again too, if a rule matches, and on nothing before it"):
    val (h, backend) = setup()
    val rule = LifecycleRule("old", enabled = true, LifecycleFilter(prefix = Some("a/")),
      Some(LifecycleExpiration.Days(1)), abortUploadsAfterDays = Some(1))
    Await.result(backend.putBucketLifecycle(PutBucketLifecycleRequest(Always, "bkt1",
      LifecycleConfiguration(Vector(rule)))), 5.seconds)
    val header = "x-amz-expiration"
    for (key, expected) <- Seq(
        "a/k" -> Vector("expiry-date=\"Tue, 08 Dec 2026 00:00:00 GMT\", rule-id=\"old\""), "b/k" -> Vector.empty) do
      val (created, body) = createResponse(h, key)
      val id = TestXml.child(ok((created, body)), "UploadId").get
      val (sent, _) = uploadPart(h, key, id, 1, "part".getBytes(UTF_8))
      assert(sent.status == 200 && !created.headers.contains(header) && !sent.headers.contains(header), key)
      for _ <- 1 to 2 do
        val (r, _) = complete(h, key, id, Seq(1 -> hex(md5("part".getBytes(UTF_8)))))
        assert(r.status == 200 && r.headers.getAll(header) == expected, key)


  test("Complete answers x-amz-version-id when Enabled, and none when Suspended or never set"):
    for (states, expected) <- Seq((Seq(BucketVersioning.Enabled), true), (Seq(BucketVersioning.Suspended), false),
        (Nil, false)) do
      val world = VersionedWorld(states)
      val created = ok(world.request("POST", "/bucket/k", "uploads"))
      val upload = TestXml.child(created, "UploadId").get
      val (part, _) = world.request("PUT", "/bucket/k", s"partNumber=1&uploadId=$upload", body = "one")
      val etag = part.headers.get("ETag").get
      val (r, _) = world.request("POST", "/bucket/k", s"uploadId=$upload",
        body = s"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$etag</ETag></Part>" +
          "</CompleteMultipartUpload>")
      assert(r.status == 200)
      assert(r.headers.get("x-amz-version-id").map(_.matches("[0-9a-f]{32}")) == Option.when(expected)(true), states)
