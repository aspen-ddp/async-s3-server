package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{ByteRange, Checksum, CopySource, CreateBucketRequest, CreateUploadRequest,
  InMemoryBackend, ListPartsRequest, ObjectInfo, ObjectTags, PartInfo, PutObjectRequest, PutObjectTagsRequest,
  StorageBackend, UploadPartCopyRequest}
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

/** UploadPartCopy. */
class PartCopyOperationSuite extends AnyFunSuite with ObjectAclTesting:

  private val GiB5 = 5L << 30
  private val Source = ObjectInfo("k", 11, "abc", Instant.parse("2026-12-06T08:09:10.500Z"), AccountId.hashOf("o"))
  private val Part = PartInfo(3, "def", 11, Instant.parse("2026-12-07T01:02:03.004Z"),
    Some(Checksum(ChecksumAlgorithm.CRC64NVME, "AAAAAAAAAAA=")))
  private val Before = "Sun, 06 Dec 2026 08:09:09 GMT"
  private val At = "Sun, 06 Dec 2026 08:09:10 GMT"

  /** Its copy checks the source's bucket, judges `select` on `source`, and answers `Part`. */
  private def stub(source: ObjectInfo = Source): PartCopyStubBackend =
    PartCopyStubBackend(InMemoryBackend(clock)): request =>
      request.authorizeSource(JudgedBackend.Listed).flatMap(_ => request.select(source))
        .fold(Future.failed, _ => Future.successful(Part))

  private def copy(backend: PartCopyStubBackend, headers: Seq[(String, String)] = Nil, from: String = "/src/k",
    query: String = "partNumber=3&uploadId=u"): (HttpResponse, Array[Byte]) =
    val all = Headers((("x-amz-copy-source" -> from) +: headers)*)
    send(S3Handler(S3Config(), provider, backend, clock), signed("PUT", "/dst-bucket/dst", query, headers = all))

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  /** Refused with `status` and `error`, before the backend is called. */
  private def refused(status: Int, error: String, headers: Seq[(String, String)] = Nil, from: String = "/src/k",
    query: String = "partNumber=3&uploadId=u"): Unit =
    val backend = stub()
    val (r, body) = copy(backend, headers, from, query)
    assert(r.status == status && code(body).contains(error), s"$from $query $headers")
    assert(backend.requests.isEmpty, s"$from $query $headers")

  /** Refused with `status` and `error` by `select`, judging `source`. */
  private def failed(status: Int, error: String, headers: Seq[(String, String)] = Nil,
    source: ObjectInfo = Source): Unit =
    val backend = stub(source)
    val (r, body) = copy(backend, headers)
    assert(r.status == status && code(body).contains(error), headers)
    assert(backend.requests.size == 1)

  private def range(value: String) = "x-amz-copy-source-range" -> value

  test("the request reaches the backend: upload, part number, decoded source"):
    val backend = stub()
    assert(copy(backend, from = "src/a%20b")._1.status == 200)
    val Vector(r) = backend.requests: @unchecked
    assert(r.bucket == "dst-bucket" && r.key == "dst" && r.uploadId == "u" && r.partNumber == 3)
    assert(r.source == CopySource("src", "a b"))

  test("without a range the whole source is selected, an empty one included; with one, that range"):
    val whole = stub()
    copy(whole)
    assert(whole.requests.head.select(Source) == Right(None))
    assert(whole.requests.head.select(Source.copy(size = 0)) == Right(None))
    for (header, expected) <- Seq("bytes=0-10" -> ByteRange(0, 10), "bytes=3-3" -> ByteRange(3, 3)) do
      val ranged = stub()
      assert(copy(ranged, Seq(range(header)))._1.status == 200)
      assert(ranged.requests.head.select(Source) == Right(Some(expected)))

  test("a malformed range is InvalidArgument"):
    for v <- Seq("", "0-2", "bytes=0", "bytes=hello-world", "bytes=0-bar", "bytes=hello-", "bytes=0-2,3-5", "bytes=5-",
        "bytes=-5", "bytes=3-2", "bytes=0-99999999999999999999") do
      refused(400, "InvalidArgument", Seq(range(v)))

  test("a range not wholly inside the source is InvalidRange, not cut short"):
    for v <- Seq("bytes=0-11", "bytes=11-11", "bytes=5-100") do failed(416, "InvalidRange", Seq(range(v)))
    failed(416, "InvalidRange", Seq(range("bytes=0-0")), Source.copy(size = 0))

  test("5 GiB are copied, whole or by range; one byte more is InvalidRequest"):
    val most = s"bytes=1-$GiB5"
    val over = s"bytes=0-$GiB5"
    val big = Source.copy(size = GiB5 + 10)
    assert(copy(stub(Source.copy(size = GiB5)))._1.status == 200)
    assert(copy(stub(big), Seq(range(most)))._1.status == 200)
    failed(400, "InvalidRequest", source = Source.copy(size = GiB5 + 1))
    failed(400, "InvalidRequest", Seq(range(over)), big)

  test("a false source condition is 412, never 304, and judged before the range"):
    for header <- Seq("x-amz-copy-source-if-match" -> "\"x\"", "x-amz-copy-source-if-none-match" -> "\"abc\"",
        "x-amz-copy-source-if-unmodified-since" -> Before, "x-amz-copy-source-if-modified-since" -> At) do
      failed(412, "PreconditionFailed", Seq(header))
      failed(412, "PreconditionFailed", Seq(header, range("bytes=0-11")))
    assert(copy(stub(), Seq("x-amz-copy-source-if-match" -> "\"abc\""))._1.status == 200)

  test("a bad part number or source is InvalidArgument"):
    for q <- Seq("uploadId=u", "partNumber=0&uploadId=u", "partNumber=10001&uploadId=u", "partNumber=x&uploadId=u") do
      refused(400, "InvalidArgument", query = q)
    for from <- Seq("b", "b/", "b/%zz", "b/k?other=1") do refused(400, "InvalidArgument", from = from)

  test("encryption, of the source or the part, is NotImplemented"):
    for name <- Seq("x-amz-copy-source-server-side-encryption-customer-algorithm", "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-customer-algorithm") do
      refused(501, "NotImplemented", Seq(name -> "AES256"))

  test("the reply is a CopyPartResult with LastModified, ETag and the part's checksum"):
    val (r, body) = copy(stub())
    assert(r.status == 200 && r.contentLength.contains(body.length.toLong))
    assert(r.headers.get("Content-Type").contains("application/xml"))
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "CopyPartResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(TestXml.children(doc) == Vector("LastModified" -> "2026-12-07T01:02:03.004Z", "ETag" -> "\"def\"",
      "ChecksumCRC64NVME" -> "AAAAAAAAAAA="))

  test("a request body is not read"):
    var reads = 0
    val body = new ByteStream:
      def read() = { reads += 1; ByteStream.empty.read() }
      def cancel() = ()
    val request = signed("PUT", "/dst-bucket/dst", "partNumber=3&uploadId=u", body = body,
      headers = Headers("x-amz-copy-source" -> "/src/k", "Content-Length" -> "5"))
    assert(send(S3Handler(S3Config(), provider, stub(), clock), request)._1.status == 200)
    assert(reads == 0)

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** A backend with bucket `b`, holding `keys`, each with the bytes `hello world`. */
  private def stored(keys: String*): InMemoryBackend =
    val backend = InMemoryBackend(clock)
    await(backend.createBucket(CreateBucketRequest("b", Creds.account)))
    val data = "hello world".getBytes
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(data)
    for key <- keys do
      await(backend.putObject(PutObjectRequest(Always, "b", key, data.length, ByteStream(data),
        Future.successful(BodyDigests(data.length, md5, None)), AccountId.hashOf("o"))))
    backend

  test("a copy against a backend: the part, and the errors of a missing upload, bucket and key in their order"):
    val backend = stored("k")
    val upload = await(backend.createMultipartUpload(CreateUploadRequest(Always, "b", "dst",
      AccountId.hashOf("o")))).uploadId
    val handler = S3Handler(S3Config(), provider, backend, clock)
    def ask(from: String, uploadId: String = upload, headers: Seq[(String, String)] = Nil) =
      send(handler, signed("PUT", "/b/dst", s"partNumber=3&uploadId=$uploadId",
        headers = Headers((("x-amz-copy-source" -> from) +: headers)*)))
    for (from, id, status, error) <- Seq(("/none/k", upload, 404, "NoSuchBucket"), ("/b/none", upload, 404, "NoSuchKey"),
        ("/b/k", "none", 404, "NoSuchUpload"), ("/none/none", "none", 404, "NoSuchUpload")) do
      val (r, body) = ask(from, id)
      assert(r.status == status && code(body).contains(error), from)
    assert(ask("/b/k", headers = Seq(range("bytes=6-10")))._1.status == 200)
    val parts = await(backend.listParts(ListPartsRequest(Always, "b", "dst", upload))).parts
    assert(parts.map(p => (p.partNumber, p.size, p.etag)) == Vector((3, 5, "7d793037a0760186574b0282f2f435e7")))

  test("a missing source key is told only to who may list it"):
    val inner = stored("k")
    val upload = await(inner.createMultipartUpload(CreateUploadRequest(Always, "b", "dst", Creds.account))).uploadId
    for (name, access, told) <- JudgedBackend.readers(Creds.account, "missing") do
      val handler = S3Handler(S3Config(), provider, JudgedBackend(inner, access), clock)
      def ask(from: String, id: String = upload) = send(handler, signed("PUT", "/b/dst", s"partNumber=1&uploadId=$id",
        headers = Headers("x-amz-copy-source" -> from)))
      assert(ask("/b/k")._1.status == 200, name)
      val (r, body) = ask("/b/missing")
      assert(r.status == (if told then 404 else 403), name)
      assert(code(body).contains(if told then "NoSuchKey" else "AccessDenied"), name)
      val (gone, goneBody) = ask("/b/missing", "none")
      assert(gone.status == 404 && code(goneBody).contains("NoSuchUpload"), name)

  /** `Other` begins an upload of `/target/dst`. */
  private def begin(world: AclWorld): String =
    await(world.backend.createMultipartUpload(CreateUploadRequest(Always, "target", "dst", Other.account))).uploadId

  private def copyPart(world: AclWorld, upload: String, key: String, headers: (String, String)*) =
    world.request("PUT", "/target/dst", s"partNumber=1&uploadId=$upload",
      ("x-amz-copy-source" -> s"/bucket/$key") +: headers, who = Some(Other))

  private def partsOf(world: AclWorld, upload: String): Vector[PartInfo] =
    await(world.backend.listParts(ListPartsRequest(Always, "target", "dst", upload))).parts

  test("a part is copied from what its object's ACL gives; a private source tells no more than a missing one"):
    for (key, who, allowed) <- ByAcl if who.isDefined do
      val world = AclWorld()
      val upload = begin(world)
      assert(copyPart(world, upload, key)._1.status == (if allowed then 200 else 403), key)
      assert(partsOf(world, upload).size == (if allowed then 1 else 0), key)
    val world = AclWorld()
    val upload = begin(world)
    val etag = world.info("bucket", "private").get.etag
    for
      key <- Seq("private", "missing")
      headers <- Seq(Nil, Seq("x-amz-copy-source-if-none-match" -> etag), Seq("x-amz-copy-source-if-match" -> "no"),
        Seq(range("bytes=100-200")))
    do
      assert(refusal(copyPart(world, upload, key, headers*)) == (403, Some("AccessDenied")), s"$key $headers")

  test("a part copied by a backend that never called select is not answered as copied"):
    class Unasked(inner: InMemoryBackend) extends StorageBackend:
      export inner.{uploadPartCopy as _, *}
      override def uploadPartCopy(request: UploadPartCopyRequest)(using ExecutionContext): Future[PartInfo] =
        inner.uploadPartCopy(request.copy(select = _ => Right(None)))
    val world = AclWorld(Unasked(_))
    assert(refusal(copyPart(world, begin(world), "public")) == (403, Some("AccessDenied")))

  test("a part is copied from an object whose tags the requester may not read; its own x-amz-tagging is ignored"):
    val world = AclWorld()
    await(world.backend.putObjectTags(
      PutObjectTagsRequest(Always, "bucket", "public", ObjectTags.stored(Seq("a" -> "1")))))
    val upload = begin(world)
    assert(copyPart(world, upload, "public", "x-amz-tagging" -> "a=%zz")._1.status == 200)
    assert(partsOf(world, upload).size == 1)


  test("a part is copied of the version named, and the answer names it"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    world.put("k", "two")
    val (r, body) = world.request("POST", "/bucket/c", "uploads")
    assert(r.status == 200)
    val upload = TestXml.child(TestXml.parse(body), "UploadId").get
    def part(from: String) =
      world.request("PUT", "/bucket/c", s"partNumber=1&uploadId=$upload", Seq("x-amz-copy-source" -> from))
    val copied = part(s"/bucket/k?versionId=$first")
    assert(copied._1.status == 200 && copied._1.headers.get("x-amz-copy-source-version-id").contains(first))
    assert(TestXml.child(TestXml.parse(copied._2), "ETag").contains("\"f97c5d29941bfb1b2fdab0874906ab82\""))
    val marker = world.remove("k").get
    val refusedMarker = part(s"/bucket/k?versionId=$marker")
    assert(refusedMarker._1.status == 400 && code(refusedMarker._2).contains("InvalidRequest"))
    val current = part("/bucket/k")
    assert(current._1.status == 404 && code(current._2).contains("NoSuchKey") && marked(current) == (None, None))
