package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{Credentials, SigV4, TestSigner}
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

class ObjectOperationsSuite extends AnyFunSuite with ObjectAclTesting:

  private val LastModified = "Sun, 06 Dec 2026 08:09:10 GMT"

  /** A handler over an in-memory backend holding bucket `bkt1`. */
  private def handler(): S3Handler =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    new S3Handler(S3Config(), provider, backend, clock)

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  private def put(h: S3Handler, key: String, body: Array[Byte], headers: Headers = Headers.empty,
    stream: Option[ByteStream] = None): (HttpResponse, Array[Byte]) =
    send(h, signed("PUT", s"/bkt1/$key", payload = SigV4.sha256Hex(body), body = stream.getOrElse(ByteStream(body)),
      headers = headers.add("Content-Length", body.length.toString)))

  /** A body yielding `bytes` that records whether it was cancelled. */
  private class Recording(bytes: Array[Byte] = Array.emptyByteArray) extends ByteStream:
    private val inner = ByteStream(bytes)
    val reads = AtomicInteger()
    @volatile var cancelled = false
    def read() = { reads.incrementAndGet(); inner.read() }
    def cancel() = { cancelled = true; inner.cancel() }

  private def get(h: S3Handler, key: String, headers: Headers = Headers.empty, query: String = "",
    method: String = "GET"): (HttpResponse, Array[Byte]) =
    send(h, signed(method, s"/bkt1/$key", query, headers = headers))

  test("PUT answers 200 with the ETag; GET returns the bytes and the object's headers"):
    val h = handler()
    val (p, _) = put(h, "foo", "bar".getBytes(UTF_8), Headers("Content-Type" -> "text/plain", "x-amz-meta-meta1" -> "mymeta"))
    assert(p.status == 200 && p.headers.get("ETag").contains("\"37b51d194a7513e45b56f6524f2d51f2\""))
    val (g, body) = get(h, "foo")
    assert(g.status == 200 && new String(body, UTF_8) == "bar" && g.contentLength.contains(3L))
    assert(g.headers.get("ETag").contains("\"37b51d194a7513e45b56f6524f2d51f2\""))
    assert(g.headers.get("Content-Type").contains("text/plain"))
    assert(g.headers.get("x-amz-meta-meta1").contains("mymeta"))
    assert(g.headers.get("Last-Modified").contains(LastModified))
    assert(g.headers.get("Accept-Ranges").contains("bytes"))

  test("HEAD has the headers and Content-Length, and no body"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8))
    val (r, body) = get(h, "foo", method = "HEAD")
    assert(r.status == 200 && body.isEmpty && r.headers.get("Content-Length").contains("3"))
    put(h, "empty", Array.emptyByteArray)
    assert(get(h, "empty", method = "HEAD")._1.headers.get("Content-Length").contains("0"))

  test("a PUT with a checksum answers it; GET returns it only with x-amz-checksum-mode: ENABLED"):
    val h = handler()
    val bytes = "bar".getBytes(UTF_8)
    val crc = ChecksumAlgorithm.CRC32.encode({ val d = ChecksumAlgorithm.CRC32.newDigest(); d.update(ByteBuffer.wrap(bytes)); d.result() })
    val (p, _) = put(h, "foo", bytes, Headers("x-amz-checksum-crc32" -> crc))
    assert(p.headers.get("x-amz-checksum-crc32").contains(crc) && p.headers.get("x-amz-checksum-type").contains("FULL_OBJECT"))
    assert(!get(h, "foo")._1.headers.contains("x-amz-checksum-crc32"))
    assert(get(h, "foo", Headers("x-amz-checksum-mode" -> "ENABLED"))._1.headers.get("x-amz-checksum-crc32").contains(crc))
    assert(!get(h, "foo", Headers("x-amz-checksum-mode" -> "ENABLED", "Range" -> "bytes=0-0"))._1.headers
      .contains("x-amz-checksum-crc32"))

  test("a PUT without a checksum gets S3's default, a full-object CRC64NVME, answered and kept for checksum mode"):
    val h = handler()
    val (p, _) = put(h, "foo", "123456789".getBytes(UTF_8))
    assert(p.headers.get("x-amz-checksum-crc64nvme").contains("rosUhgp5mIg="))
    assert(p.headers.get("x-amz-checksum-type").contains("FULL_OBJECT"))
    val (g, _) = get(h, "foo", Headers("x-amz-checksum-mode" -> "ENABLED"), method = "HEAD")
    assert(g.headers.get("x-amz-checksum-crc64nvme").contains("rosUhgp5mIg="))
    assert(g.headers.get("x-amz-checksum-type").contains("FULL_OBJECT"))
    assert(!get(h, "foo", method = "HEAD")._1.headers.contains("x-amz-checksum-crc64nvme"))

  test("a PUT with a wrong Content-MD5 is BadDigest and the old object stays"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8))
    val wrong = java.util.Base64.getEncoder.encodeToString(new Array[Byte](16))
    val (r, body) = put(h, "foo", "soup".getBytes(UTF_8), Headers("Content-MD5" -> wrong))
    assert(r.status == 400 && code(body).contains("BadDigest"))
    assert(new String(get(h, "foo")._2, UTF_8) == "bar")

  test("a PUT overwrites bytes and metadata"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8), Headers("x-amz-meta-meta1" -> "bar"))
    put(h, "foo", "soup".getBytes(UTF_8))
    val (g, body) = get(h, "foo")
    assert(new String(body, UTF_8) == "soup" && !g.headers.contains("x-amz-meta-meta1"))

  test("Range: 206 with Content-Range; unsatisfiable is 416 InvalidRange; ignored when malformed"):
    val h = handler()
    put(h, "obj", "testcontent".getBytes(UTF_8))
    val (r, body) = get(h, "obj", Headers("Range" -> "bytes=4-"))
    assert(r.status == 206 && new String(body, UTF_8) == "content")
    assert(r.headers.get("Content-Range").contains("bytes 4-10/11") && r.contentLength.contains(7L))
    val (bad, badBody) = get(h, "obj", Headers("Range" -> "bytes=40-50"))
    assert(bad.status == 416 && code(badBody).contains("InvalidRange"))
    assert(get(h, "obj", Headers("Range" -> "bytes=0-1,3-4"))._1.status == 200)
    val (head, _) = get(h, "obj", Headers("Range" -> "bytes=-7"), method = "HEAD")
    assert(head.status == 206 && head.headers.get("Content-Range").contains("bytes 4-10/11")
      && head.headers.get("Content-Length").contains("7"))

  test("conditional GET: 412 PreconditionFailed, 304 with ETag and no body, and conditions before range"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8))
    val (pf, pfBody) = get(h, "foo", Headers("If-Match" -> "\"ABCORZ\""))
    assert(pf.status == 412 && code(pfBody).contains("PreconditionFailed"))
    val (nm, nmBody) = get(h, "foo", Headers("If-None-Match" -> "\"37b51d194a7513e45b56f6524f2d51f2\""))
    assert(nm.status == 304 && nmBody.isEmpty && nm.headers.get("ETag").contains("\"37b51d194a7513e45b56f6524f2d51f2\""))
    assert(get(h, "foo", Headers("If-Modified-Since" -> LastModified))._1.status == 304)
    assert(get(h, "foo", Headers("If-Unmodified-Since" -> "Sat, 29 Oct 1994 19:43:31 GMT"))._1.status == 412)
    assert(get(h, "foo", Headers("If-Match" -> "\"x\"", "Range" -> "bytes=40-50"))._1.status == 412)
    assert(get(h, "foo", Headers("If-None-Match" -> "*"), method = "HEAD")._1.status == 304)

  test("response-content-type overrides Content-Type"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8), Headers("Content-Type" -> "text/plain"))
    assert(get(h, "foo", query = "response-content-type=application%2Fjson")._1.headers.get("Content-Type")
      .contains("application/json"))

  test("a missing key is 404 NoSuchKey; a missing bucket is NoSuchBucket"):
    val h = handler()
    val (r, body) = get(h, "nope")
    assert(r.status == 404 && code(body).contains("NoSuchKey"))
    assert(get(h, "nope", method = "HEAD")._1.status == 404)
    val (nb, nbBody) = send(h, signed("GET", "/nobucket/k"))
    assert(nb.status == 404 && code(nbBody).contains("NoSuchBucket"))

  test("DELETE answers 204, for a missing key too"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8))
    assert(get(h, "foo", method = "DELETE")._1.status == 204)
    assert(get(h, "foo")._1.status == 404)
    assert(get(h, "foo", method = "DELETE")._1.status == 204)

  test("versionId=null is the current object; any other versionId is InvalidArgument"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8))
    assert(get(h, "foo", query = "versionId=null")._1.status == 200)
    for m <- Seq("GET", "DELETE") do
      val (r, body) = get(h, "foo", query = "versionId=abc", method = m)
      assert(r.status == 400 && code(body).contains("InvalidArgument"), m)

  test("PUT without Content-Length is 411; over 5 GiB is EntityTooLarge; neither reads the body"):
    val h = handler()
    val (s1, s2) = (Recording(), Recording())
    val (r1, b1) = send(h, signed("PUT", "/bkt1/k", body = s1))
    assert(r1.status == 411 && code(b1).contains("MissingContentLength"))
    val (r2, b2) = send(h, signed("PUT", "/bkt1/k", body = s2,
      headers = Headers("Content-Length" -> ((5L << 30) + 1).toString)))
    assert(r2.status == 400 && code(b2).contains("EntityTooLarge"))
    assert(Seq(s1, s2).forall(s => s.reads.get == 0 && s.cancelled))

  test("later-phase PUT headers are NotImplemented and store nothing"):
    val h = handler()
    for hs <- Seq("x-amz-server-side-encryption" -> "AES256",
        "x-amz-object-lock-mode" -> "GOVERNANCE", "x-amz-website-redirect-location" -> "/x") do
      val stream = Recording("x".getBytes(UTF_8))
      val (r, body) = put(h, "k", "x".getBytes(UTF_8), Headers(hs), Some(stream))
      assert(r.status == 501 && code(body).contains("NotImplemented"), hs)
      assert(stream.cancelled, hs)
    assert(get(h, "k")._1.status == 404)

  /** The quoted ETag of `bar`. */
  private val BarTag = "\"37b51d194a7513e45b56f6524f2d51f2\""

  test("conditional PUTs: 200, 412 and 404 as S3 answers them"):
    val h = handler()
    def write(key: String, body: String, header: (String, String)): (Int, Option[String]) =
      val (r, doc) = put(h, key, body.getBytes(UTF_8), Headers(header))
      (r.status, Option.when(r.status != 200)(code(doc)).flatten)
    def stored(key: String): String = new String(get(h, key)._2, UTF_8)
    val refused = (412, Some("PreconditionFailed"))
    assert(write("k", "bar", "If-None-Match" -> "*") == (200, None))
    assert(write("k", "new", "If-None-Match" -> "*") == refused)
    assert(stored("k") == "bar")
    for tag <- Seq(BarTag, BarTag.stripPrefix("\"").stripSuffix("\""), "*") do
      assert(write("k", "bar", "If-Match" -> tag) == (200, None), tag)
    assert(write("k", "new", "If-Match" -> "\"abc\"") == refused)
    assert(write("k", "new", "If-Match" -> "") == refused)
    assert(stored("k") == "bar")
    assert(write("none", "new", "If-Match" -> BarTag) == (404, Some("NoSuchKey")))
    assert(get(h, "none")._1.status == 404)

  test("If-None-Match with an ETag on a PUT is NotImplemented; with If-Match it is InvalidRequest"):
    val h = handler()
    for (headers, status, expected) <- Seq(
        (Headers("If-None-Match" -> "\"abc\""), 501, "NotImplemented"),
        (Headers("If-Match" -> "\"a\"", "If-None-Match" -> "*"), 400, "InvalidRequest"),
        (Headers("If-Match" -> "\"a\"", "If-None-Match" -> "\"abc\""), 400, "InvalidRequest"),
        // A repeated header is all of its values, not the first one.
        (Headers("If-None-Match" -> "*", "If-None-Match" -> "\"abc\""), 501, "NotImplemented")) do
      val stream = Recording("x".getBytes(UTF_8))
      val (r, body) = put(h, "k", "x".getBytes(UTF_8), headers, Some(stream))
      assert(r.status == status && code(body).contains(expected), headers)
      assert(stream.cancelled, headers)
    assert(get(h, "k")._1.status == 404)

  private def delete(h: S3Handler, key: String, headers: (String, String)*): (HttpResponse, Array[Byte]) =
    get(h, key, Headers(headers*), method = "DELETE")

  test("conditional DELETEs: 204 and 412; 204 for a missing key"):
    val h = handler()
    for (name, no, yes) <- Seq(
        ("If-Match", "\"abc\"", BarTag),
        ("If-Match", "", "*"),
        ("x-amz-if-match-last-modified-time", "Sun, 06 Dec 2026 08:09:11 GMT", LastModified),
        ("x-amz-if-match-last-modified-time", "2026-12-06T08:09:09Z", "2026-12-06T08:09:10Z"),
        ("X-Amz-If-Match-Size", "4", " 3 ")) do
      put(h, "d", "bar".getBytes(UTF_8))
      val (refused, body) = delete(h, "d", name -> no)
      assert(refused.status == 412 && code(body).contains("PreconditionFailed"), (name, no))
      assert(get(h, "d")._1.status == 200, (name, no))
      assert(delete(h, "d", name -> yes)._1.status == 204, (name, yes))
      assert(get(h, "d")._1.status == 404, (name, yes))
      assert(delete(h, "d", name -> no)._1.status == 204, (name, "missing"))

  test("a DELETE condition that does not parse is InvalidArgument and deletes nothing"):
    val h = handler()
    put(h, "d", "bar".getBytes(UTF_8))
    for headers <- Seq(
        Seq("x-amz-if-match-last-modified-time" -> "yesterday"),
        Seq("x-amz-if-match-size" -> "x"),
        Seq("x-amz-if-match-size" -> "-1"),
        Seq("x-amz-if-match-size" -> "3", "x-amz-if-match-size" -> "4")) do
      val (r, body) = delete(h, "d", headers*)
      assert(r.status == 400 && code(body).contains("InvalidArgument"), headers)
      assert(get(h, "d")._1.status == 200, headers)

  test("a write or delete with a condition the server does not support is NotImplemented and changes nothing"):
    val h = handler()
    put(h, "k", "bar".getBytes(UTF_8))
    val since = "If-Unmodified-Since" -> "Sat, 29 Oct 1994 19:43:31 GMT"
    for headers <- Seq(Headers(since), Headers(since, "If-Match" -> "*")) do
      val stream = Recording("new".getBytes(UTF_8))
      val (r, body) = put(h, "k", "new".getBytes(UTF_8), headers, Some(stream))
      assert(r.status == 501 && code(body).contains("NotImplemented"), headers)
      assert(stream.reads.get == 0 && stream.cancelled, headers)
    for header <- Seq(since, "If-None-Match" -> "*", "If-None-Match" -> BarTag) do
      val (r, body) = delete(h, "k", header)
      assert(r.status == 501 && code(body).contains("NotImplemented"), header)
    assert(new String(get(h, "k")._2, UTF_8) == "bar")

  test("If-Modified-Since is ignored on writes and deletes"):
    val h = handler()
    val since = "If-Modified-Since" -> LastModified
    assert(put(h, "k", "bar".getBytes(UTF_8), Headers(since))._1.status == 200)
    assert(delete(h, "k", since)._1.status == 204)
    assert(get(h, "k")._1.status == 404)

  /** Makes `key` a multipart object of a 5 MiB part and the 3-byte part `end`; returns its quoted ETag. */
  private def multipart(h: S3Handler, key: String): String =
    val (c, cBody) = send(h, signed("POST", s"/bkt1/$key", "uploads"))
    val id = TestXml.child(TestXml.parse(cBody), "UploadId").get
    val etags = Seq(1 -> Array.fill[Byte](5 << 20)(1), 2 -> "end".getBytes(UTF_8)).map: (n, bytes) =>
      val (r, _) = send(h, signed("PUT", s"/bkt1/$key", s"partNumber=$n&uploadId=$id",
        payload = SigV4.sha256Hex(bytes), body = ByteStream(bytes), headers = Headers("Content-Length" -> bytes.length.toString)))
      n -> r.headers.get("ETag").get
    val xml = etags.map((n, e) => s"<Part><PartNumber>$n</PartNumber><ETag>$e</ETag></Part>")
      .mkString("<CompleteMultipartUpload>", "", "</CompleteMultipartUpload>").getBytes(UTF_8)
    val (done, doneBody) = send(h, signed("POST", s"/bkt1/$key", s"uploadId=$id", payload = SigV4.sha256Hex(xml),
      body = ByteStream(xml), headers = Headers("Content-Length" -> xml.length.toString)))
    assert(done.status == 200, new String(doneBody, UTF_8))
    TestXml.child(TestXml.parse(doneBody), "ETag").get

  test("GET partNumber of a multipart object is a 206 of the part"):
    val h = handler()
    val etag = multipart(h, "mp")
    for method <- Seq("GET", "HEAD") do
      val (r, body) = get(h, "mp", query = "partNumber=2", method = method)
      assert(r.status == 206, method)
      assert(r.headers.get("Content-Range").contains("bytes 5242880-5242882/5242883"), method)
      assert(r.headers.get("x-amz-mp-parts-count").contains("2"), method)
      assert(r.headers.get("ETag").contains(etag), method)
      if method == "GET" then assert(r.contentLength.contains(3L) && new String(body, UTF_8) == "end")
      else assert(r.headers.get("Content-Length").contains("3") && body.isEmpty)

  test("GET partNumber 1 of a PUT object is the whole object"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8))
    val (r, body) = get(h, "foo", query = "partNumber=1")
    assert(r.status == 200 && new String(body, UTF_8) == "bar" && r.headers.get("x-amz-mp-parts-count").isEmpty)
    val (r2, body2) = get(h, "foo", query = "partNumber=2")
    assert(r2.status == 400 && code(body2).contains("InvalidPart"))

  test("partNumber with Range, or invalid, is refused"):
    val h = handler()
    put(h, "foo", "bar".getBytes(UTF_8))
    val (r, body) = get(h, "foo", Headers("Range" -> "bytes=0-1"), query = "partNumber=1")
    assert(r.status == 400 && code(body).contains("InvalidRequest"))
    val (r2, body2) = get(h, "foo", query = "partNumber=0")
    assert(r2.status == 400 && code(body2).contains("InvalidArgument"))

  test("too much user metadata is MetadataTooLarge"):
    val h = handler()
    val stream = Recording("x".getBytes(UTF_8))
    val (r, body) = put(h, "k", "x".getBytes(UTF_8), Headers("x-amz-meta-k" -> "v" * 2048), Some(stream))
    assert(r.status == 400 && code(body).contains("MetadataTooLarge"))
    assert(stream.cancelled)

  test("aws-chunked is not stored as a Content-Encoding"):
    val h = handler()
    put(h, "k", "x".getBytes(UTF_8), Headers("Content-Encoding" -> "aws-chunked,gzip"))
    assert(get(h, "k")._1.headers.get("Content-Encoding").contains("gzip"))

  test("UTF-8 metadata comes back RFC 2047 encoded, and the limit counts its bytes"):
    val h = handler()
    val value = new String("Hello World\u00e9".getBytes(UTF_8), ISO_8859_1)
    put(h, "foo", "bar".getBytes(UTF_8), Headers("x-amz-meta-meta1" -> value))
    assert(get(h, "foo")._1.headers.get("x-amz-meta-meta1").contains("=?UTF-8?B?SGVsbG8gV29ybGTDqQ==?="))
    val e = new String("\u00e9".getBytes(UTF_8), ISO_8859_1) // 2 bytes
    assert(put(h, "ok", "x".getBytes(UTF_8), Headers("x-amz-meta-k" -> (e * 1023 + "v")))._1.status == 200) // 1 + 2047
    assert(put(h, "big", "x".getBytes(UTF_8), Headers("x-amz-meta-k" -> e * 1024))._1.status == 400) // 1 + 2048

  test("a signed aws-chunked PUT with a trailing checksum: decoded length, no stored aws-chunked, checksum answered"):
    val h = handler()
    val data = Array.tabulate(200000)(i => (i % 251).toByte)
    val crc = ChecksumAlgorithm.CRC32C.encode({ val d = ChecksumAlgorithm.CRC32C.newDigest(); d.update(ByteBuffer.wrap(data)); d.result() })
    val headers = Headers("Host" -> "x", "Content-Encoding" -> "aws-chunked",
      "x-amz-decoded-content-length" -> data.length.toString, "x-amz-trailer" -> "x-amz-checksum-crc32c")
    val r = TestSigner.sign(HttpRequest("PUT", "/bkt1/chunked", "", headers, ByteStream.empty), Creds, "us-east-1",
      clock.instant(), "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER")
    val body = TestSigner.awsChunked(data.grouped(65536).toSeq, Some(TestSigner.chunkSigning(r, Creds, "us-east-1")),
      Some("x-amz-checksum-crc32c" -> crc))
    val (p, pBody) = send(h, r.copy(headers = r.headers.add("Content-Length", body.length.toString), body = ByteStream(body)))
    assert(p.status == 200, new String(pBody, UTF_8))
    assert(p.headers.get("x-amz-checksum-crc32c").contains(crc))
    val (g, got) = get(h, "chunked", Headers("x-amz-checksum-mode" -> "ENABLED"))
    assert(got.sameElements(data) && g.contentLength.contains(data.length.toLong))
    assert(!g.headers.contains("Content-Encoding"))
    assert(g.headers.get("x-amz-checksum-crc32c").contains(crc))

  test("a missing key is told only to who may list it"):
    val inner = InMemoryBackend(clock)
    Await.result(inner.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    put(new S3Handler(S3Config(), provider, inner, clock), "dir/there", "bar".getBytes(UTF_8))
    for
      (name, access, told) <- JudgedBackend.readers(Creds.account, "dir/missing")
      (method, query) <- Seq("GET" -> "", "HEAD" -> "", "GET" -> "partNumber=1", "HEAD" -> "partNumber=1")
    do
      val clue = (name, method, query)
      val h = new S3Handler(S3Config(), provider, JudgedBackend(inner, access), clock)
      assert(get(h, "dir/there", query = query, method = method)._1.status == 200, clue)
      val (r, body) = get(h, "dir/missing", query = query, method = method)
      assert(r.status == (if told then 404 else 403), clue)
      if method == "HEAD" then assert(body.isEmpty, clue)
      else assert(code(body).contains(if told then "NoSuchKey" else "AccessDenied"), clue)

  test("a missing bucket is NoSuchBucket for who may not list it"):
    val h = new S3Handler(S3Config(), provider, JudgedBackend(InMemoryBackend(clock), JudgedBackend.ReadOnly), clock)
    val (r, body) = get(h, "k")
    assert(r.status == 404 && code(body).contains("NoSuchBucket"))

  /** Each way of reading an object: the method and the query. */
  private val Reads = Seq("GET" -> "", "HEAD" -> "", "GET" -> "partNumber=1", "HEAD" -> "partNumber=1")

  test("an object's ACL gives reading it, whole and by part"):
    val world = AclWorld()
    for (key, who, allowed) <- ByAcl; (method, query) <- Reads do
      val clue = s"$method $key?$query by $who"
      val (r, body) = world.request(method, s"/bucket/$key", query, who = who)
      assert(r.status == (if allowed then 200 else 403), clue)
      if method == "GET" then
        if allowed then assert(String(body, UTF_8) == s"at $key", clue)
        else assert(code(body).contains("AccessDenied"), clue)

  test("while ACLs are off or ignored, objects' ACLs give nothing, and then again"):
    val world = AclWorld()
    def assertOpen(open: Boolean): Unit =
      for (key, who, allowed) <- ByAcl; (method, query) <- Reads do
        val (r, _) = world.request(method, s"/bucket/$key", query, who = who)
        assert(r.status == (if open && allowed then 200 else 403), s"$open $method $key?$query by $who")
    world.block(PublicAccessBlock(ignorePublicAcls = true))
    assertOpen(false)
    world.block(PublicAccessBlock(blockPublicAcls = true, restrictPublicBuckets = true))
    assertOpen(true)
    world.own(Some(ObjectOwnership.BucketOwnerEnforced))
    assertOpen(false)
    world.own(None)
    assertOpen(true)

  test("whoever an object's ACL refuses learns nothing of it, whatever the conditions, the range or the part"):
    val world = AclWorld()
    val etag = "\"" + world.info("bucket", "private").get.etag + "\""
    val asked = Seq(
      "" -> Seq("If-None-Match" -> etag),
      "" -> Seq("If-Match" -> "\"no\""),
      "" -> Seq("If-Modified-Since" -> LastModified),
      "" -> Seq("Range" -> "bytes=100-200"),
      "partNumber=1" -> Seq("If-None-Match" -> etag),
      "partNumber=2" -> Nil)
    def refused(key: String): Unit =
      for who <- Seq(Some(Other), None); method <- Seq("GET", "HEAD"); (query, headers) <- asked do
        val clue = s"$method $key?$query $headers by $who"
        val answer = world.request(method, s"/bucket/$key", query, headers, who = who)
        assert(refusal(answer) == (403, Option.when(method == "GET")("AccessDenied")), clue)
        assert(!answer._1.headers.contains("ETag"), clue)
    refused("private")
    refused("missing")
    world.setBucketAcl(CannedAcl.PublicRead)
    refused("private")
    for who <- Seq(Some(Other), None); (method, query) <- Reads do
      assert(world.request(method, "/bucket/missing", query, who = who)._1.status == 404, s"$method $query $who")

  test("a grant and ownership read whatever an object's ACL says, and only reading is an ACL's to give"):
    val world = AclWorld()
    for (method, query) <- Reads do
      assert(world.request(method, "/bucket/private", query)._1.status == 200)
    assert(world.request("GET", "/bucket/public", "tagging", who = Some(Other))._1.status == 403)
    assert(world.request("GET", "/bucket/public", "acl", who = Some(Other))._1.status == 403)
    world.grant(Permission.Read)
    for (method, query) <- Reads do
      assert(world.request(method, "/bucket/private", query, who = Some(Other))._1.status == 200)
    // A condition that tells of the object needs the right to read it from elsewhere than its ACL.
    world.grant(Permission.Write)
    val any = Seq("If-Match" -> "*")
    assert(world.request("PUT", "/bucket/public", headers = any, who = Some(Other))._1.status == 403)
    val etag = Seq("If-Match" -> world.info("bucket", "public").get.etag)
    assert(world.request("DELETE", "/bucket/public", headers = etag, who = Some(Other))._1.status == 403)

  test("a GET whose backend did not have its info judged is AccessDenied, its body cancelled"):
    /** Answers `stream` for every object, calling `select` if `asking`, but not heeding it. */
    class Careless(inner: InMemoryBackend, stream: ByteStream, asking: Boolean) extends StorageBackend:
      export inner.{getObject as _, *}
      def getObject(request: GetObjectRequest): Future[ObjectData] =
        inner.headObject(HeadObjectRequest(request.authorize, request.bucket, request.key)).map: info =>
          if asking then request.select(info)
          ObjectData(info, None, stream)
    for (asking, key) <- Seq(false -> "public", false -> "private", true -> "private"); (method, query) <- Reads
        if method == "GET" || query.nonEmpty do
      val clue = s"$asking $method $key?$query"
      val stream = Recording("secret".getBytes(UTF_8))
      val world = AclWorld(Careless(_, stream, asking))
      assert(world.request(method, s"/bucket/$key", query, who = None)._1.status == 403, clue)
      assert(stream.reads.get == 0 && stream.cancelled, clue)
    val stream = Recording("mine".getBytes(UTF_8))
    val world = AclWorld(Careless(_, stream, asking = false))
    assert(world.request("GET", "/bucket/private")._1.status == 200)

  test("a write that asks for a public ACL needs more than a write grant, and is refused unread"):
    val world = AclWorld()
    world.grant(Permission.Write, Permission.Read)
    def write(acl: String, stream: ByteStream) =
      world.stream("PUT", "/bucket/new", "", Seq("x-amz-acl" -> acl, "Content-Length" -> "3"), stream, Some(Other))
    for acl <- Seq("public-read", "authenticated-read", "public-read-write") do
      val stream = Recording("abc".getBytes(UTF_8))
      assert(refusal(write(acl, stream)) == (403, Some("AccessDenied")), acl)
      assert(stream.reads.get == 0 && stream.cancelled && world.info("bucket", "new").isEmpty, acl)
    for (acl, stored) <- Seq("private" -> ObjectAcl(), "bucket-owner-full-control" ->
        ObjectAcl(bucketOwnerFullControl = true)) do
      assert(write(acl, Recording("abc".getBytes(UTF_8)))._1.status == 200, acl)
      assert(world.info("bucket", "new").get.acl == stored, acl)

  test("an overwrite without an ACL is private"):
    val world = AclWorld()
    assert(world.request("PUT", "/bucket/public", body = "new")._1.status == 200)
    assert(world.request("GET", "/bucket/public", who = None)._1.status == 403)

  private def tagsOf(world: AclWorld, key: String): Option[Vector[(String, String)]] =
    world.info("bucket", key).map(_.tags.entries)

  test("x-amz-tagging gives the object its tags, and an overwrite without it leaves none"):
    val world = AclWorld()
    assert(world.request("PUT", "/bucket/new", headers = Seq("x-amz-tagging" -> "b=2%20x&a&c=+"))._1.status == 200)
    assert(tagsOf(world, "new").contains(Vector("a" -> "", "b" -> "2 x", "c" -> " ")))
    val (r, body) = world.request("GET", "/bucket/new", "tagging")
    assert(r.status == 200 && TagDocument.parse(body).map(_.entries) == Right(tagsOf(world, "new").get))
    assert(world.request("PUT", "/bucket/new")._1.status == 200)
    assert(tagsOf(world, "new").contains(Vector.empty))

  test("a bad x-amz-tagging is refused, the body unread and nothing stored"):
    val world = AclWorld()
    for (values, error) <- Seq(
        Seq("a=%zz") -> "InvalidArgument",
        Seq("a=1", "b=2") -> "InvalidArgument",
        Seq("a=1&a=2") -> "InvalidTag",
        Seq("aws:a=1") -> "InvalidTag",
        Seq((1 to 11).map(n => s"$n=").mkString("&")) -> "InvalidTag") do
      val stream = Recording("abc".getBytes(UTF_8))
      val headers = values.map("x-amz-tagging" -> _) :+ ("Content-Length" -> "3")
      val answer = world.stream("PUT", "/bucket/new", "", headers, stream, Some(Creds))
      assert(refusal(answer) == (400, Some(error)), values)
      assert(stream.reads.get == 0 && stream.cancelled && world.info("bucket", "new").isEmpty, values)

  test("a write grant is enough to send tags"):
    val world = AclWorld()
    world.grant(Permission.Write)
    val tagged = Seq("x-amz-tagging" -> "a=1")
    assert(world.request("PUT", "/bucket/new", headers = tagged, who = Some(Other))._1.status == 200)
    assert(tagsOf(world, "new").contains(Vector("a" -> "1")))

  private val Count = "x-amz-tagging-count"

  /** Each way of reading an object, a range and a part included: the method, the query, the headers and the status. */
  private val AllReads = Reads.map((method, query) => (method, query, Nil, 200)) ++
    Seq("GET", "HEAD").map(method => (method, "", Seq("Range" -> "bytes=0-0"), 206))

  test("GET and HEAD, of a range or a part too, show how many tags the object has, if any"):
    val world = AclWorld()
    world.request("PUT", "/bucket/tagged", headers = Seq("x-amz-tagging" -> "a=1&b=2"), body = "abc")
    for (method, query, headers, status) <- AllReads do
      val clue = s"$method $query $headers"
      val (tagged, _) = world.request(method, "/bucket/tagged", query, headers)
      assert(tagged.status == status && tagged.headers.getAll(Count) == Vector("2"), clue)
      val (plain, _) = world.request(method, "/bucket/private", query, headers)
      assert(plain.status == status && !plain.headers.contains(Count), clue)

  test("who may read the object but not its tags is not told of them"):
    val all = Vector(KeyPattern("", prefix = true))
    val world = AclWorld()
    for (key, acl) <- Seq("byAcl" -> "public-read", "byPolicy" -> "private") do
      val headers = Seq("x-amz-tagging" -> "a=1&b=2", "x-amz-acl" -> acl)
      assert(world.request("PUT", s"/bucket/$key", headers = headers, body = "abc")._1.status == 200)
    def assertCount(key: String, expected: Option[String], readers: Option[Credentials]*): Unit =
      for who <- readers; (method, query, headers, status) <- AllReads do
        val clue = s"$method $key?$query $headers by $who"
        val (r, _) = world.request(method, s"/bucket/$key", query, headers, who = who)
        assert(r.status == status && r.headers.get(Count) == expected, clue)
    assertCount("byAcl", None, Some(Other), None)
    world.setRules(PublicRules(readTags = all))
    assertCount("byAcl", Some("2"), Some(Other), None)
    world.setRules(PublicRules(read = all))
    assertCount("byPolicy", None, Some(Other), None)
    world.setRules(PublicRules(read = all, readTags = all))
    assertCount("byPolicy", Some("2"), Some(Other), None)
    world.setRules(PublicRules())
    world.grant(Permission.Read)
    assertCount("byPolicy", Some("2"), Some(Other))

  private val Expiration = "x-amz-expiration"

  /** A handler over bucket `bkt1`, whose objects under `a/` expire after `days`. */
  private def expiring(days: Int, id: String = "old"): S3Handler =
    val backend = InMemoryBackend(clock)
    val rule = LifecycleRule(id, enabled = true, LifecycleFilter(prefix = Some("a/")),
      Some(LifecycleExpiration.Days(days)))
    Await.result(backend.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    Await.result(backend.putBucketLifecycle(PutBucketLifecycleRequest(Authorize.Always, "bkt1",
      LifecycleConfiguration(Vector(rule)))), 5.seconds)
    S3Handler(S3Config(), provider, backend, clock)

  test("x-amz-expiration is on PUT, GET, a range or part of it, and HEAD, if a rule matches the object"):
    val h = expiring(1)
    val expected = Vector("expiry-date=\"Tue, 08 Dec 2026 00:00:00 GMT\", rule-id=\"old\"")
    val range = Headers("Range" -> "bytes=1-2")
    for (key, header) <- Seq("a/k" -> expected, "b/k" -> Vector.empty) do
      val (stored, _) = put(h, key, "hello".getBytes(UTF_8))
      assert(stored.status == 200 && stored.headers.getAll(Expiration) == header, key)
      for method <- Seq("GET", "HEAD"); (headers, query, status) <- Seq((Headers.empty, "", 200), (range, "", 206),
          (Headers.empty, "partNumber=1", 200)) do
        val (r, _) = get(h, key, headers, query, method)
        assert(r.status == status && r.headers.getAll(Expiration) == header, s"$method $key?$query $headers")

  test("x-amz-expiration is on no 304 and no error"):
    val h = expiring(1)
    val (stored, _) = put(h, "a/k", "hello".getBytes(UTF_8))
    val etag = stored.headers.get("ETag").get
    for (headers, status) <- Seq(Headers("If-None-Match" -> etag) -> 304, Headers("If-Match" -> "other") -> 412,
        Headers("Range" -> "bytes=9-") -> 416); method <- Seq("GET", "HEAD") do
      val (r, _) = get(h, "a/k", headers, method = method)
      assert(r.status == status && !r.headers.contains(Expiration), s"$method $status")
    val (refused, _) = put(h, "a/k", "x".getBytes(UTF_8), Headers("If-None-Match" -> "*"))
    assert(refused.status == 412 && !refused.headers.contains(Expiration))

  test("an expiry past the year 9999 leaves the header out, and the request works"):
    val h = expiring(Int.MaxValue)
    for (r, _) <- Seq(put(h, "a/k", "hello".getBytes(UTF_8)), get(h, "a/k"), get(h, "a/k", method = "HEAD")) do
      assert(r.status == 200 && !r.headers.contains(Expiration))


  private def text(answer: (HttpResponse, Array[Byte])): String = new String(answer._2, UTF_8)

  private def versionOf(answer: (HttpResponse, Array[Byte])): Option[String] = answer._1.headers.get("x-amz-version-id")

  test("x-amz-version-id is on PUT, GET and HEAD when Enabled, and on none when never set"):
    val enabled = VersionedWorld()
    val first = enabled.put("k", "one").get
    val second = enabled.put("k", "two").get
    assert(first.matches("[0-9a-f]{32}") && second.matches("[0-9a-f]{32}") && first != second)
    for method <- Seq("GET", "HEAD") do
      assert(versionOf(enabled.request(method, "/bucket/k")).contains(second), method)
      assert(versionOf(enabled.request(method, "/bucket/k", s"versionId=$first")).contains(first), method)
    assert(text(enabled.request("GET", "/bucket/k", s"versionId=$first")) == "one")
    assert(versionOf(enabled.request("GET", "/bucket/k", "partNumber=1")).contains(second))
    val never = VersionedWorld(Nil)
    assert(never.put("k", "one").isEmpty)
    for query <- Seq("", "versionId=null"); method <- Seq("GET", "HEAD") do
      val answer = never.request(method, "/bucket/k", query)
      assert(answer._1.status == 200 && versionOf(answer).isEmpty, s"$method $query")
    assert(never.remove("k").isEmpty)

  test("when Suspended PUT sends no id, and GET and HEAD send null"):
    val world = VersionedWorld(Seq(BucketVersioning.Suspended))
    assert(world.put("k", "one").isEmpty)
    for method <- Seq("GET", "HEAD") do assert(versionOf(world.request(method, "/bucket/k")).contains("null"), method)

  test("GET and HEAD of a missing version, of a marker by id and behind a key, with their headers"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    val marker = world.remove("k").get
    for method <- Seq("GET", "HEAD") do
      val missing = world.request(method, "/bucket/k", s"versionId=$NoVersion")
      assert(missing._1.status == 404 && marked(missing) == (None, None), method)
      val byId = world.request(method, "/bucket/k", s"versionId=$marker")
      assert(byId._1.status == 405 && marked(byId) == (Some("true"), Some(marker)), method)
      assert(byId._1.headers.get("Last-Modified").contains(LastModified), method)
      val current = world.request(method, "/bucket/k")
      assert(current._1.status == 404 && marked(current) == (Some("true"), Some(marker)), method)
    assert(code(world.request("GET", "/bucket/k", s"versionId=$NoVersion")._2).contains("NoSuchVersion"))
    assert(code(world.request("GET", "/bucket/k", s"versionId=$marker")._2).contains("MethodNotAllowed"))
    assert(code(world.request("GET", "/bucket/k")._2).contains("NoSuchKey"))
    assert(text(world.request("GET", "/bucket/k", s"versionId=$first")) == "one")

  test("an id that is not one is InvalidArgument, an empty one included; DELETE of no version is 204"):
    val world = VersionedWorld()
    world.put("k", "one")
    for id <- Seq("", "abc", "A" * 32, "0" * 31, "0" * 33); method <- Seq("GET", "HEAD", "DELETE") do
      val answer = world.request(method, "/bucket/k", s"versionId=$id")
      assert(answer._1.status == 400, s"$method $id")
      if method != "HEAD" then assert(code(answer._2).contains("InvalidArgument"), s"$method $id")
    val none = world.request("DELETE", "/bucket/k", s"versionId=$NoVersion")
    assert(none._1.status == 204 && marked(none) == (None, None))
    assert(world.request("GET", "/bucket/k")._1.status == 200)

  test("who may not list the versions is told of no missing version and of no marker"):
    val world = VersionedWorld()
    world.put("k", "one", Seq("x-amz-acl" -> "public-read"))
    val marker = world.remove("k").get
    world.setRules(PublicRules(read = Vector(KeyPattern("", true)), listAll = true))
    val behind = world.request("GET", "/bucket/k", who = None)
    assert(behind._1.status == 404 && code(behind._2).contains("NoSuchKey") && marked(behind) == (None, None))
    for id <- Seq(NoVersion, marker); method <- Seq("GET", "HEAD") do
      val answer = world.request(method, "/bucket/k", s"versionId=$id", who = None)
      assert(answer._1.status == 403 && marked(answer) == (None, None), s"$method $id")

  test("DELETE says that it made a marker, or removed one, and gives the id of what it removed"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    val made = world.request("DELETE", "/bucket/k")
    val marker = versionOf(made).get
    assert(made._1.status == 204 && marked(made)._1.contains("true") && marker != first)
    val unmade = world.request("DELETE", "/bucket/k", s"versionId=$marker")
    assert(unmade._1.status == 204 && marked(unmade) == (Some("true"), Some(marker)))
    val removed = world.request("DELETE", "/bucket/k", s"versionId=$first")
    assert(removed._1.status == 204 && marked(removed) == (None, Some(first)))
    world.version(BucketVersioning.Suspended)
    assert(marked(world.request("DELETE", "/bucket/k")) == (Some("true"), Some("null")))

  test("a write whose condition finds a marker says nothing of it"):
    val world = VersionedWorld()
    world.put("k", "one")
    world.remove("k")
    val answer = world.request("PUT", "/bucket/k", headers = Seq("If-Match" -> "*"), body = "two")
    assert(answer._1.status == 404 && code(answer._2).contains("NoSuchKey") && marked(answer) == (None, None))

  test("a Write grant deletes and destroys no version; a Read grant reads one"):
    for states <- Seq(Seq(BucketVersioning.Enabled), Nil) do
      val world = VersionedWorld(states)
      val first = world.put("k", "one").getOrElse("null")
      world.grant(Permission.Write)
      for id <- Seq(first, "null", NoVersion) do
        val refused = world.request("DELETE", "/bucket/k", s"versionId=$id", who = Some(Other))
        assert(refused._1.status == 403 && code(refused._2).contains("AccessDenied"), id)
      assert(world.request("DELETE", "/bucket/k", who = Some(Other))._1.status == 204)
      world.grant(Permission.Read)
      if states.nonEmpty then
        assert(text(world.request("GET", "/bucket/k", s"versionId=$first", who = Some(Other))) == "one")

  test("x-amz-tagging-count of a version needs s3:GetObjectVersionTagging"):
    val world = VersionedWorld()
    val first = world.put("k", "one", Seq("x-amz-tagging" -> "a=1")).get
    world.setRules(PublicRules(read = Vector(KeyPattern("", true)), readTags = Vector(KeyPattern("", true))))
    world.put("k", "two", Seq("x-amz-tagging" -> "a=1", "x-amz-acl" -> "public-read"))
    assert(world.request("GET", "/bucket/k", who = None)._1.headers.get("x-amz-tagging-count").contains("1"))
    val acl = world.request("PUT", "/bucket/k", s"acl&versionId=$first", Seq("x-amz-acl" -> "public-read"))
    assert(acl._1.status == 200, text(acl))
    val old = world.request("GET", "/bucket/k", s"versionId=$first", who = None)
    assert(old._1.status == 200 && !old._1.headers.contains("x-amz-tagging-count"))
    world.grant(Permission.Read)
    assert(world.request("GET", "/bucket/k", s"versionId=$first", who = Some(Other))
      ._1.headers.get("x-amz-tagging-count").contains("1"))
