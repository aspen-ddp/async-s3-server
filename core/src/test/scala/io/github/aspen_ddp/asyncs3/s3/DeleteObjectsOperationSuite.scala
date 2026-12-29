package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse, StreamAborted}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.funsuite.AnyFunSuite
import org.w3c.dom.Element
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.*

class DeleteObjectsOperationSuite extends AnyFunSuite with ObjectAclTesting:

  private def handler(): S3Handler =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    new S3Handler(S3Config(), provider, backend, clock)

  private def path(key: String): String = "/bkt1/" + SigV4.uriEncode(key.getBytes(UTF_8), encodeSlash = true)

  private def put(h: S3Handler, key: String): Unit =
    val body = "x".getBytes(UTF_8)
    val (r, b) = send(h, signed("PUT", path(key), payload = SigV4.sha256Hex(body), body = ByteStream(body),
      headers = Headers("Content-Length" -> "1")))
    assert(r.status == 200, new String(b, UTF_8))

  private def exists(h: S3Handler, key: String): Boolean = run(h, "HEAD", path(key))._1.status == 200

  /** Posts a DeleteObjects body with its `Content-MD5`, unless `headers` carry a digest or `digest` is false. */
  private def postBytes(h: S3Handler, bytes: Array[Byte], headers: Headers = Headers.empty,
    bucket: String = "bkt1", payload: Option[String] = None, digest: Boolean = true): (HttpResponse, Array[Byte]) =
    val hasDigest = headers.contains("Content-MD5") || headers.entries.exists((n, _) => n.toLowerCase.startsWith("x-amz-checksum-"))
    val withDigest = if digest && !hasDigest then headers.add("Content-MD5", md5Of(bytes)) else headers
    send(h, signed("POST", s"/$bucket", "delete", payload = payload.getOrElse(SigV4.sha256Hex(bytes)),
      body = ByteStream(bytes), headers = withDigest.add("Content-Length", bytes.length.toString)))

  private def crc32Of(xml: String): String =
    val c = java.util.zip.CRC32()
    c.update(xml.getBytes(UTF_8))
    Base64.getEncoder.encodeToString(ByteBuffer.allocate(4).putInt(c.getValue.toInt).array())

  private def md5Of(bytes: Array[Byte]): String =
    Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(bytes))

  private def post(h: S3Handler, xml: String, headers: Headers = Headers.empty,
    bucket: String = "bkt1"): (HttpResponse, Array[Byte]) =
    postBytes(h, xml.getBytes(UTF_8), headers, bucket)

  private def objects(keys: Seq[String]): String =
    keys.map(k => s"<Object><Key>${XmlWriter.escape(k)}</Key></Object>").mkString

  private def doc(keys: String*): String =
    s"""<Delete xmlns="${XmlWriter.S3Namespace}">${objects(keys)}</Delete>"""

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  private def entries(doc: Element, name: String): Vector[Element] =
    val nodes = doc.getChildNodes
    (0 until nodes.getLength).map(nodes.item).collect { case c: Element if c.getLocalName == name => c }.toVector

  private def keysOf(doc: Element, name: String): Vector[String] = entries(doc, name).flatMap(TestXml.child(_, "Key"))

  private def ok(response: (HttpResponse, Array[Byte])): Element =
    val (r, body) = response
    assert(r.status == 200, new String(body, UTF_8))
    TestXml.parse(body)

  test("DeleteObjects deletes the keys and answers Deleted for each, in request order"):
    val h = handler()
    Seq("a", "b", "c").foreach(put(h, _))
    val (r, body) = post(h, doc("c", "nokey", "a"))
    assert(r.status == 200 && r.headers.get("Content-Type").contains("application/xml"))
    val result = TestXml.parse(body)
    assert(result.getLocalName == "DeleteResult" && result.getNamespaceURI == XmlWriter.S3Namespace)
    assert(keysOf(result, "Deleted") == Vector("c", "nokey", "a"))
    assert(entries(result, "Deleted").forall(TestXml.child(_, "VersionId").isEmpty))
    assert(entries(result, "Error").isEmpty)
    assert(!exists(h, "a") && exists(h, "b") && !exists(h, "c"))

  test("quiet mode leaves out Deleted but keeps Error entries"):
    val h = handler()
    put(h, "a")
    val long = "k" * 1025
    val result = ok(post(h, s"<Delete><Quiet> TRUE </Quiet>${objects(Seq("a", long))}</Delete>"))
    assert(entries(result, "Deleted").isEmpty)
    val errors = entries(result, "Error")
    assert(errors.size == 1)
    assert(TestXml.child(errors.head, "Key").contains(long))
    assert(TestXml.child(errors.head, "Code").contains("KeyTooLongError"))
    assert(TestXml.child(errors.head, "Message").exists(_.nonEmpty))
    assert(!exists(h, "a"))
    val again = ok(post(h, s"<Delete><Quiet>yes</Quiet>${objects(Seq("a"))}</Delete>"))
    assert(keysOf(again, "Deleted") == Vector("a"))

  test("VersionId null is the current object and is echoed; any other version is a per-key InvalidArgument"):
    val h = handler()
    put(h, "a"); put(h, "b")
    val result = ok(post(h, "<Delete><Object><Key>a</Key><VersionId>null</VersionId></Object>" +
      "<Object><Key>b</Key><VersionId>v1</VersionId></Object></Delete>"))
    val deleted = entries(result, "Deleted")
    assert(deleted.size == 1)
    assert(TestXml.child(deleted.head, "Key").contains("a") && TestXml.child(deleted.head, "VersionId").contains("null"))
    val errors = entries(result, "Error")
    assert(errors.size == 1)
    assert(TestXml.child(errors.head, "Key").contains("b") && TestXml.child(errors.head, "VersionId").contains("v1"))
    assert(TestXml.child(errors.head, "Code").contains("InvalidArgument"))
    assert(!exists(h, "a") && exists(h, "b"))

  test("keys are taken exactly as sent"):
    val h = handler()
    val key = " a&b<ü "
    put(h, key)
    val result = ok(post(h, doc(key)))
    assert(keysOf(result, "Deleted") == Vector(key))
    assert(!exists(h, key))

  test("malformed requests are MalformedXML and delete nothing"):
    val h = handler()
    put(h, "a")
    val bad = Seq(
      "",
      "not xml",
      "<Remove><Object><Key>a</Key></Object></Remove>",
      "<Delete/>",
      "<Delete><Object/></Delete>",
      "<Delete><Object><Key></Key></Object><Object><Key>a</Key></Object></Delete>",
      "<!DOCTYPE Delete [<!ENTITY x \"a\">]>" + doc("a"),
      doc(("a" +: (1 to 1000).map(i => s"k$i"))*))
    for xml <- bad do
      val (r, body) = post(h, xml)
      assert(r.status == 400, xml.take(80))
      assert(code(body).contains("MalformedXML"), xml.take(80))
      assert(exists(h, "a"))
    val result = ok(post(h, doc(("a" +: (1 to 999).map(i => s"k$i"))*)))
    assert(keysOf(result, "Deleted").size == 1000)
    assert(!exists(h, "a"))

  test("a body with more elements than MaxElements is MalformedXML, keeping parse memory bounded"):
    val h = handler()
    put(h, "a")
    val filler = "<x/>" * DeleteObjectsOperation.MaxElements
    val (r, body) = post(h, s"<Delete><Object><Key>a</Key>$filler</Object></Delete>")
    assert(r.status == 400 && code(body).contains("MalformedXML"))
    assert(exists(h, "a"))

  /** A body that records reads and cancel(), yielding 64 KiB buffers forever. */
  private class Recorded extends ByteStream:
    val reads = AtomicInteger()
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      reads.incrementAndGet()
      if cancelled then Future.failed(StreamAborted("cancelled"))
      else Future.successful(Some(ByteBuffer.wrap(new Array[Byte](64 * 1024))))
    def cancel(): Unit = cancelled = true

  test("a body over 8 MiB is MalformedXML"):
    val h = handler()
    put(h, "a")
    val stream = Recorded()
    val (r1, b1) = send(h, signed("POST", "/bkt1", "delete", body = stream,
      headers = Headers("Content-Length" -> (DeleteObjectsOperation.MaxDeleteBytes + 1).toString,
        "Content-MD5" -> "1B2M2Y8AsgTpgAmY7PhCfg==")))
    assert(r1.status == 400 && code(b1).contains("MalformedXML"))
    assert(stream.cancelled && stream.reads.get == 0)
    assert(exists(h, "a"))
    val head = doc("a").stripSuffix("</Delete>")
    val padding = " " * (DeleteObjectsOperation.MaxDeleteBytes.toInt + 1 - head.length - "</Delete>".length)
    val big = (head + padding + "</Delete>").getBytes(UTF_8)
    assert(big.length == DeleteObjectsOperation.MaxDeleteBytes + 1)
    val (r2, b2) = postBytes(h, big)
    assert(r2.status == 400 && code(b2).contains("MalformedXML"))
    assert(exists(h, "a"))

  private val ModifiedIso = "2026-12-06T08:09:10.000Z"
  private val ModifiedHttp = "Sun, 06 Dec 2026 08:09:10 GMT"

  private def conditionalObject(key: String, conditions: String): String =
    s"<Object><Key>$key</Key>$conditions</Object>"

  test("each object's conditions are judged on their own"):
    val h = handler()
    Seq("a", "b", "c", "d").foreach(put(h, _))
    val etag = run(h, "HEAD", path("a"))._1.headers.get("ETag").get
    val result = ok(post(h, "<Delete>" +
      conditionalObject("a", s"<ETag>${XmlWriter.escape(etag)}</ETag>") +
      conditionalObject("b", "<Size>9</Size>") +
      conditionalObject("c", s"<LastModifiedTime>$ModifiedIso</LastModifiedTime>") +
      conditionalObject("d", s"<LastModifiedTime> $ModifiedHttp </LastModifiedTime>") +
      "</Delete>"))
    assert(keysOf(result, "Deleted") == Vector("a", "c", "d"))
    val errors = entries(result, "Error")
    assert(keysOf(result, "Error") == Vector("b"))
    assert(TestXml.child(errors.head, "Code").contains("PreconditionFailed"))
    assert(!exists(h, "a") && exists(h, "b") && !exists(h, "c") && !exists(h, "d"))

  test("an empty ETag is a condition that is false"):
    val h = handler()
    put(h, "a")
    val result = ok(post(h, s"<Delete>${conditionalObject("a", "<ETag></ETag>")}</Delete>"))
    assert(entries(result, "Error").flatMap(TestXml.child(_, "Code")) == Vector("PreconditionFailed"))
    assert(exists(h, "a"))

  test("a condition that does not parse is MalformedXML and deletes nothing"):
    val h = handler()
    put(h, "a"); put(h, "b")
    for condition <- Seq("<Size>x</Size>", "<Size>-1</Size>", "<LastModifiedTime>x</LastModifiedTime>",
        "<ETag>a</ETag><ETag>b</ETag>", "<ETag>a<b/></ETag>") do
      val (r, body) = post(h, s"<Delete>${objects(Seq("a"))}${conditionalObject("b", condition)}</Delete>")
      assert(r.status == 400 && code(body).contains("MalformedXML"), condition)
      assert(exists(h, "a") && exists(h, "b"), condition)

  test("1000 objects with every condition are within the element limit"):
    val every = "<VersionId>null</VersionId><ETag>x</ETag>" +
      s"<LastModifiedTime>$ModifiedIso</LastModifiedTime><Size>1</Size>"
    val xml = (1 to 1000).map(i => conditionalObject(s"k$i", every)).mkString("<Delete>", "", "</Delete>")
    assert(keysOf(ok(post(handler(), xml)), "Deleted").size == 1000)

  test("a body that fails verification deletes nothing"):
    val h = handler()
    put(h, "a")
    val bytes = doc("a").getBytes(UTF_8)
    val (r1, b1) = postBytes(h, bytes, Headers("Content-MD5" -> "1B2M2Y8AsgTpgAmY7PhCfg=="))
    assert(r1.status == 400 && code(b1).contains("BadDigest"))
    val (r2, b2) = postBytes(h, bytes, Headers("x-amz-checksum-crc32" -> "AAAAAA=="))
    assert(r2.status == 400 && code(b2).contains("BadDigest"))
    val (r3, b3) = postBytes(h, bytes, payload = Some(SigV4.sha256Hex("other".getBytes(UTF_8))))
    assert(r3.status == 400 && code(b3).contains("XAmzContentSHA256Mismatch"))
    assert(exists(h, "a"))
    val md5 = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(bytes))
    val result = ok(postBytes(h, bytes, Headers("Content-MD5" -> md5)))
    assert(keysOf(result, "Deleted") == Vector("a"))
    assert(!exists(h, "a"))

  test("a request with neither Content-MD5 nor a checksum is InvalidRequest and deletes nothing, as on AWS"):
    val h = handler()
    put(h, "a")
    val (r, body) = postBytes(h, doc("a").getBytes(UTF_8), digest = false)
    assert(r.status == 400 && code(body).contains("InvalidRequest"))
    assert(TestXml.child(TestXml.parse(body), "Message")
      .contains("Missing required header for this request: Content-MD5 OR x-amz-checksum-*"))
    assert(exists(h, "a"))
    val crc = ok(postBytes(h, doc("a").getBytes(UTF_8), Headers("x-amz-checksum-crc32" -> crc32Of(doc("a")))))
    assert(keysOf(crc, "Deleted") == Vector("a"))

  test("a missing bucket is NoSuchBucket"):
    val h = handler()
    for xml <- Seq(doc("a"), doc("k" * 1025)) do
      val (r, body) = post(h, xml, bucket = "nobkt")
      assert(r.status == 404 && code(body).contains("NoSuchBucket"))

  test("a missing bucket is NoSuchBucket before the body is looked at"):
    val h = handler()
    for xml <- Seq("garbage", "<Delete/>", "") do
      val (r, body) = post(h, xml, bucket = "nobkt")
      assert(r.status == 404 && code(body).contains("NoSuchBucket"), xml)
    val (r, body) = post(h, doc("a"), Headers("Content-MD5" -> "1B2M2Y8AsgTpgAmY7PhCfg=="), bucket = "nobkt")
    assert(r.status == 404 && code(body).contains("NoSuchBucket"))

  test("a Key or VersionId holding elements, or given twice, is MalformedXML"):
    val h = handler()
    put(h, "a"); put(h, "ac")
    for o <- Seq("<Key>a<b/>c</Key>", "<Key>a</Key><Key>ac</Key>", "<Key>a</Key><VersionId>n<b/>ull</VersionId>",
        "<Key>a</Key><VersionId>null</VersionId><VersionId>null</VersionId>") do
      val (r, body) = post(h, s"<Delete><Object>$o</Object></Delete>")
      assert(r.status == 400 && code(body).contains("MalformedXML"), o)
      assert(exists(h, "a") && exists(h, "ac"))

  /** Forwards to `inner`, rewriting deleteObjects' results with `rewrite`. */
  private final class Rewriting(inner: StorageBackend,
    rewrite: Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])] => Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])])
    (using ExecutionContext) extends StorageBackend:
    def createBucket(r: CreateBucketRequest) = inner.createBucket(r)
    def deleteBucket(r: DeleteBucketRequest) = inner.deleteBucket(r)
    def headBucket(r: HeadBucketRequest) = inner.headBucket(r)
    def listBuckets(r: ListBucketsRequest) = inner.listBuckets(r)
    def putObject(r: PutObjectRequest) = inner.putObject(r)
    def getObject(r: GetObjectRequest) = inner.getObject(r)
    def headObject(r: HeadObjectRequest) = inner.headObject(r)
    def deleteObject(r: DeleteObjectRequest) = inner.deleteObject(r)
    def deleteObjects(r: DeleteObjectsRequest) = inner.deleteObjects(r).map(rewrite)
    def listObjects(r: ListObjectsRequest) = inner.listObjects(r)
    def createMultipartUpload(r: CreateUploadRequest) = inner.createMultipartUpload(r)
    def uploadPart(r: UploadPartRequest) = inner.uploadPart(r)
    def completeMultipartUpload(r: CompleteUploadRequest) = inner.completeMultipartUpload(r)
    def abortMultipartUpload(r: AbortUploadRequest) = inner.abortMultipartUpload(r)
    def listParts(r: ListPartsRequest) = inner.listParts(r)
    def listMultipartUploads(r: ListUploadsRequest) = inner.listMultipartUploads(r)

  test("a backend breaking the deleteObjects contract is InternalError, never misattributed results"):
    import scala.concurrent.ExecutionContext.Implicits.global
    val Failed: Either[S3Error, DeleteResult] = Left(S3Error.AccessDenied())
    val rewrites: Seq[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])] =>
        Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] = Seq(
      _.dropRight(1),
      rs => rs :+ rs.head,
      rs => rs.reverse.zipWithIndex.map { case ((id, _), i) => id -> (if i == 0 then Failed else Right(DeleteResult())) })
    for rewrite <- rewrites do
      val inner = InMemoryBackend(clock)
      Await.result(inner.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
      val h = new S3Handler(S3Config(), provider, Rewriting(inner, rewrite), clock)
      val ((r, body), _) = CapturedErr(post(h, doc("a", "b")))
      assert(r.status == 500 && code(body).contains("InternalError"), new String(body, UTF_8))


  private def mention(key: String, versionId: Option[String]): String =
    s"<Object><Key>$key</Key>${versionId.fold("")(id => s"<VersionId>$id</VersionId>")}</Object>"

  private def deleting(world: VersionedWorld, mentions: String, who: Option[Credentials] = Some(Creds)): Element =
    val xml = s"<Delete>$mentions</Delete>"
    ok(world.request("POST", "/bucket", "delete", Seq("Content-MD5" -> md5Of(xml.getBytes(UTF_8))), xml, who))

  private def fields(element: Element): Seq[Option[String]] =
    Seq("Key", "VersionId", "DeleteMarker", "DeleteMarkerVersionId", "Code").map(TestXml.child(element, _))

  test("DeleteObjects deletes versions by id, and says which markers it made and removed"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    val marked = deleting(world, mention("k", None))
    val Vector(made) = entries(marked, "Deleted"): @unchecked
    val marker = TestXml.child(made, "DeleteMarkerVersionId").get
    assert(fields(made) == Seq(Some("k"), None, Some("true"), Some(marker), None))
    // An empty VersionId is none
    val again = entries(deleting(world, mention("j", Some(""))), "Deleted").head
    assert(TestXml.child(again, "VersionId").isEmpty && TestXml.child(again, "DeleteMarker").contains("true"))
    val result = deleting(world, mention("k", Some(marker)) + mention("k", Some(first)) +
      mention("k", Some(NoVersion)) + mention("k", Some("x")))
    assert(entries(result, "Deleted").map(fields) == Vector(
      Seq(Some("k"), Some(marker), Some("true"), Some(marker), None),
      Seq(Some("k"), Some(first), None, None, None),
      Seq(Some("k"), Some(NoVersion), None, None, None)))
    assert(entries(result, "Error").map(fields) ==
      Vector(Seq(Some("k"), Some("x"), None, None, Some("InvalidArgument"))))

  test("DeleteObjects of a version is the owner's alone"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    world.grant(Permission.Write)
    val mentions = mention("k", Some(first)) + mention("k", Some("null")) + mention("k", None)
    val result = deleting(world, mentions, Some(Other))
    assert(entries(result, "Error").map(TestXml.child(_, "Code")) == Vector.fill(2)(Some("AccessDenied")))
    assert(entries(result, "Deleted").size == 1)
    assert(world.request("GET", "/bucket/k", s"versionId=$first")._1.status == 200)
