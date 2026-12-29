package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.{Await, Future}
import scala.concurrent.duration.*

class CopyOperationSuite extends AnyFunSuite with ObjectAclTesting:

  private val Source = ObjectInfo("k", 3, "abc", Instant.parse("2026-12-06T08:09:10.500Z"), AccountId.hashOf("o"),
    checksum = Some(Checksum(ChecksumAlgorithm.CRC32, "AAAAAA==")))
  private val Result = Source.copy(key = "dst", lastModified = Instant.parse("2026-12-07T01:02:03.004Z"))
  private val Before = "Sun, 06 Dec 2026 08:09:09 GMT"
  private val At = "Sun, 06 Dec 2026 08:09:10 GMT"

  private def stub(source: Either[S3Error, ObjectInfo] = Right(Source), result: ObjectInfo = Result): CopyStubBackend =
    CopyStubBackend(InMemoryBackend(clock), source, result)

  /** A PUT of `/dst-bucket/dst` copying `from`. */
  private def copy(backend: CopyStubBackend, from: String = "/src/k", headers: Seq[(String, String)] = Nil,
    path: String = "/dst-bucket/dst"): (HttpResponse, Array[Byte]) =
    val all = Headers((("x-amz-copy-source" -> from) +: headers)*)
    send(S3Handler(S3Config(), provider, backend, clock), signed("PUT", path, headers = all))

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  /** The request is refused with `status` and `error`, before the backend is called. */
  private def refused(status: Int, error: String, headers: Seq[(String, String)] = Nil, from: String = "/src/k",
    path: String = "/dst-bucket/dst"): Unit =
    val backend = stub()
    val (r, body) = copy(backend, from, headers, path)
    assert(r.status == status && code(body).contains(error), s"$from $headers")
    assert(backend.requests.isEmpty, s"$from $headers")

  /** The backend was called, and answered `status` and `error`. */
  private def failed(status: Int, error: String, headers: Seq[(String, String)] = Nil,
    source: Either[S3Error, ObjectInfo] = Right(Source)): Unit =
    val backend = stub(source)
    val (r, body) = copy(backend, headers = headers)
    assert(r.status == status && code(body).contains(error), headers)
    assert(backend.requests.size == 1)

  test("parseSource reads [/]bucket/key, percent-decoded, with a + kept"):
    for (header, expected) <- Seq(
        "/b/k" -> CopySource("b", "k"),
        "b/k" -> CopySource("b", "k"),
        "b/dir/k/" -> CopySource("b", "dir/k/"),
        "b//k" -> CopySource("b", "/k"),
        "b/a%20b" -> CopySource("b", "a b"),
        "b/a+b" -> CopySource("b", "a+b"),
        "%2Fb%2Fk" -> CopySource("b", "k"),
        "b/a%3Fb?versionId=null" -> CopySource("b", "a?b", Some("null")),
        "b/k?versionId=null" -> CopySource("b", "k", Some("null")),
        "b/k?versionId=0af3" -> CopySource("b", "k", Some("0af3")),
        // The backend judges ids
        "b/k?versionId=" -> CopySource("b", "k", Some("")),
        "b/k?versionId=%78" -> CopySource("b", "k", Some("x")),
        "b/%E2%9C%93" -> CopySource("b", "✓"),
        // Unencoded, as the byte string a header holds: one char per byte.
        "b/" + String("✓".getBytes(UTF_8), ISO_8859_1) -> CopySource("b", "✓"),
        "b/a%2Bb" -> CopySource("b", "a+b"),
        "b/a%25b" -> CopySource("b", "a%b"),
        "b/a%2520b" -> CopySource("b", "a%20b"),
        "b/a b" -> CopySource("b", "a b"),
        "b/a%20b c" -> CopySource("b", "a b c"),
        "b/dir%2Fk/x" -> CopySource("b", "dir/k/x")) do
      assert(CopyOperation.parseSource(header) == Right(expected), header)

  test("parseSource refuses a source without a key, one that does not decode, and another parameter"):
    for header <- Seq("", "/", "b", "/b", "b/", "//k", "b/%zz", "b/%C3", "b/k?versionId=%zz",
        "b/k?other=1", "b/k?", "b/k?versionId=null&x=1") do
      assert(CopyOperation.parseSource(header).left.map(_.code) == Left("InvalidArgument"), header)

  test("parseSource limits the key as a request path's is"):
    assert(CopyOperation.parseSource("b/" + "a" * 1024).isRight)
    assert(CopyOperation.parseSource("b/" + "a" * 1025) == Left(S3Error.KeyTooLongError(1025)))

  test("the backend is asked to copy the parsed source, keeping the source's metadata"):
    val backend = stub()
    val (r, _) = copy(backend, "/src/a%20b")
    assert(r.status == 200)
    val Vector(request) = backend.requests: @unchecked
    assert(request.bucket == "dst-bucket" && request.key == "dst")
    assert(request.source == CopySource("src", "a b"))
    assert(request.owner == Creds.account)
    assert(request.metadata.isEmpty && request.precondition.isEmpty)

  test("the reply is a CopyObjectResult with LastModified, ETag, checksum and type"):
    val (r, body) = copy(stub())
    assert(r.status == 200)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "CopyObjectResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(TestXml.child(doc, "LastModified").contains("2026-12-07T01:02:03.004Z"))
    assert(TestXml.child(doc, "ETag").contains("\"abc\""))
    assert(TestXml.child(doc, "ChecksumCRC32").contains("AAAAAA=="))
    assert(TestXml.child(doc, "ChecksumType").contains("FULL_OBJECT"))

  test("a composite checksum is shown with its parts count; an object without one shows none"):
    val composite = Result.copy(partsCount = Some(3),
      checksum = Some(Checksum(ChecksumAlgorithm.SHA256, "xyz=", ChecksumType.Composite)))
    val doc = TestXml.parse(copy(stub(result = composite))._2)
    assert(TestXml.child(doc, "ChecksumSHA256").contains("xyz=-3"))
    assert(TestXml.child(doc, "ChecksumType").contains("COMPOSITE"))
    val plain = TestXml.parse(copy(stub(result = Result.copy(checksum = None)))._2)
    assert(TestXml.child(plain, "ChecksumType").isEmpty && TestXml.child(plain, "ChecksumCRC32").isEmpty)

  test("directive COPY or none ignores any metadata sent, even malformed"):
    val sent = Seq("Content-Type" -> "text/plain", "x-amz-meta-big" -> "a" * 3000)
    for directive <- Seq(Nil, Seq("x-amz-metadata-directive" -> "COPY")) do
      val backend = stub()
      val (r, _) = copy(backend, headers = directive ++ sent)
      assert(r.status == 200)
      assert(backend.requests.head.metadata.isEmpty)

  test("directive REPLACE passes the request's metadata only"):
    val backend = stub()
    val (r, _) = copy(backend, headers = Seq("x-amz-metadata-directive" -> "REPLACE", "Content-Type" -> "text/plain",
      "x-amz-meta-a" -> "1"))
    assert(r.status == 200)
    assert(backend.requests.head.metadata.contains(
      ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1"))))
    refused(400, "MetadataTooLarge", Seq("x-amz-metadata-directive" -> "REPLACE", "x-amz-meta-big" -> "a" * 3000))

  test("any other metadata directive is InvalidArgument"):
    for v <- Seq("MOVE", "replace", "") do refused(400, "InvalidArgument", Seq("x-amz-metadata-directive" -> v))

  test("onto itself without REPLACE is InvalidRequest; with it, or a versionId, the backend is asked"):
    refused(400, "InvalidRequest", from = "/dst-bucket/dst")
    refused(400, "InvalidRequest", Seq("x-amz-metadata-directive" -> "COPY"), from = "dst-bucket/d%73t")
    // With a versionId it is the backend's: the stub's source gives no access to a version
    assert(code(copy(stub(), "/dst-bucket/dst?versionId=null")._2).contains("AccessDenied"))
    val backend = stub()
    assert(copy(backend, "/dst-bucket/dst", Seq("x-amz-metadata-directive" -> "REPLACE"))._1.status == 200)
    assert(backend.requests.size == 1)

  test("a bad source is refused before the backend is called"):
    for from <- Seq("b", "b/", "b/%zz", "b/k?other=1") do refused(400, "InvalidArgument", from = from)

  test("a missing source bucket or key is the backend's NoSuchBucket or NoSuchKey"):
    failed(404, "NoSuchBucket", source = Left(S3Error.NoSuchBucket("src")))
    failed(404, "NoSuchKey", source = Left(S3Error.NoSuchKey("k")))

  test("a source of 5 GiB is copied; one byte more is InvalidRequest, onto itself included"):
    val most = Source.copy(size = 5L << 30)
    assert(copy(stub(Right(most)))._1.status == 200)
    val over = Right(Source.copy(size = (5L << 30) + 1))
    failed(400, "InvalidRequest", source = over)
    val (r, body) = copy(stub(over), "/dst-bucket/dst", Seq("x-amz-metadata-directive" -> "REPLACE"))
    assert(r.status == 400 && code(body).contains("InvalidRequest"))

  test("a false source condition is 412, never 304"):
    for header <- Seq("x-amz-copy-source-if-match" -> "\"x\"", "x-amz-copy-source-if-none-match" -> "\"abc\"",
        "x-amz-copy-source-if-unmodified-since" -> Before, "x-amz-copy-source-if-modified-since" -> At) do
      failed(412, "PreconditionFailed", Seq(header))

  test("a true source condition copies"):
    assert(copy(stub(), headers = Seq("x-amz-copy-source-if-match" -> "\"abc\""))._1.status == 200)

  test("conditions are judged before the size, and the size before the checksum algorithm"):
    val big = Right(Source.copy(size = (5L << 30) + 1))
    val algorithm = "x-amz-checksum-algorithm" -> "SHA1"
    failed(412, "PreconditionFailed", Seq("x-amz-copy-source-if-match" -> "x", algorithm), big)
    failed(400, "InvalidRequest", Seq(algorithm), big)

  test("x-amz-checksum-algorithm is accepted only as the source's own full-object checksum's"):
    for name <- Seq("CRC32", "crc32") do
      assert(copy(stub(), headers = Seq("x-amz-checksum-algorithm" -> name))._1.status == 200, name)
    for name <- Seq("CRC32C", "SHA256", "CRC99") do
      failed(501, "NotImplemented", Seq("x-amz-checksum-algorithm" -> name))
    val composite = Source.copy(partsCount = Some(2),
      checksum = Some(Checksum(ChecksumAlgorithm.CRC32, "AAAAAA==", ChecksumType.Composite)))
    for source <- Seq(composite, Source.copy(checksum = None)) do
      failed(501, "NotImplemented", Seq("x-amz-checksum-algorithm" -> "CRC32"), Right(source))

  test("If-Match and If-None-Match: * are the precondition on the object replaced, as on PUT"):
    for (header, expected) <- Seq(
        ("If-Match" -> "\"abc\"") -> WritePrecondition.IfMatch("abc"),
        ("If-None-Match" -> "*") -> WritePrecondition.IfNoneMatch) do
      val backend = stub()
      assert(copy(backend, headers = Seq(header))._1.status == 200)
      assert(backend.requests.head.precondition.contains(expected))
    refused(501, "NotImplemented", Seq("If-None-Match" -> "\"abc\""))
    refused(501, "NotImplemented", Seq("If-Unmodified-Since" -> At))
    refused(400, "InvalidRequest", Seq("If-Match" -> "a", "If-None-Match" -> "*"))

  test("what PUT refuses and copy-source encryption are NotImplemented"):
    for header <- Seq(
        "x-amz-server-side-encryption" -> "AES256",
        "x-amz-server-side-encryption-customer-algorithm" -> "AES256",
        "x-amz-object-lock-mode" -> "GOVERNANCE",
        "x-amz-website-redirect-location" -> "/x",
        "x-amz-copy-source-server-side-encryption-customer-algorithm" -> "AES256") do
      refused(501, "NotImplemented", Seq(header))

  test("x-amz-copy-source-range is NotImplemented: the whole object is never copied for a part of it"):
    refused(501, "NotImplemented", Seq("x-amz-copy-source-range" -> "bytes=0-0"))

  test("x-amz-tagging-directive COPY or none ignores any tags sent, even malformed; another is InvalidArgument"):
    for directive <- Seq(Nil, Seq("x-amz-tagging-directive" -> "COPY")); sent <- Seq("a=1", "a=%zz", "aws:a=1") do
      val backend = stub()
      assert(copy(backend, headers = directive :+ ("x-amz-tagging" -> sent))._1.status == 200, sent)
      assert(backend.requests.head.tags.isEmpty, sent)
    for v <- Seq("MOVE", "replace", "") do refused(400, "InvalidArgument", Seq("x-amz-tagging-directive" -> v))

  test("x-amz-tagging-directive REPLACE passes the request's tags, or none"):
    val replace = "x-amz-tagging-directive" -> "REPLACE"
    for (headers, expected) <- Seq(Seq("x-amz-tagging" -> "b=2&a=1") -> Vector("a" -> "1", "b" -> "2"),
        Nil -> Vector.empty) do
      val backend = stub()
      assert(copy(backend, headers = replace +: headers)._1.status == 200)
      assert(backend.requests.head.tags.map(_.entries).contains(expected))
      assert(backend.requests.head.metadata.isEmpty)
    refused(400, "InvalidArgument", Seq(replace, "x-amz-tagging" -> "a=%zz"))
    refused(400, "InvalidTag", Seq(replace, "x-amz-tagging" -> "a=1&a=2"))

  test("onto itself, replacing the tags alone is InvalidRequest"):
    refused(400, "InvalidRequest", Seq("x-amz-tagging-directive" -> "REPLACE", "x-amz-tagging" -> "a=1"),
      from = "/dst-bucket/dst")

  test("a request body is not read"):
    val backend = stub()
    var reads = 0
    val body = new ByteStream:
      def read() = { reads += 1; ByteStream.empty.read() }
      def cancel() = ()
    val request = signed("PUT", "/dst-bucket/dst", body = body,
      headers = Headers("x-amz-copy-source" -> "/src/k", "Content-Length" -> "5"))
    assert(send(S3Handler(S3Config(), provider, backend, clock), request)._1.status == 200)
    assert(reads == 0)

  /** A backend whose buckets `src`, holding `k`, and `dst-bucket`, empty, are `Creds`'s. */
  private def stored(): InMemoryBackend =
    val backend = InMemoryBackend(clock)
    for bucket <- Seq("src", "dst-bucket") do
      Await.result(backend.createBucket(CreateBucketRequest(bucket, Creds.account)), 5.seconds)
    val put = signed("PUT", "/src/k", body = ByteStream("abc".getBytes), headers = Headers("Content-Length" -> "3"))
    assert(send(S3Handler(S3Config(), provider, backend, clock), put)._1.status == 200)
    backend

  private def copyIn(backend: JudgedBackend, from: String, path: String,
    headers: (String, String)*): (HttpResponse, Array[Byte]) =
    send(S3Handler(S3Config(), provider, backend, clock),
      signed("PUT", path, headers = Headers((("x-amz-copy-source" -> from) +: headers)*)))

  test("a missing source key is told only to who may list it"):
    val inner = stored()
    for (name, access, told) <- JudgedBackend.readers(Creds.account, "missing") do
      val backend = JudgedBackend(inner, access)
      assert(copyIn(backend, "/src/k", "/dst-bucket/dst")._1.status == 200, name)
      val (r, body) = copyIn(backend, "/src/missing", "/dst-bucket/dst")
      assert(r.status == (if told then 404 else 403), name)
      assert(code(body).contains(if told then "NoSuchKey" else "AccessDenied"), name)

  test("a copy's If-Match on a missing target stays NoSuchKey"):
    val backend = JudgedBackend(stored(), JudgedBackend.ReadOnly)
    val (r, body) = copyIn(backend, "/src/k", "/dst-bucket/k", "If-Match" -> "*")
    assert(r.status == 404 && code(body).contains("NoSuchKey"))

  private def copyAs(world: AclWorld, key: String, headers: (String, String)*): (HttpResponse, Array[Byte]) =
    world.request("PUT", "/target/dst", headers = ("x-amz-copy-source" -> s"/bucket/$key") +: headers,
      who = Some(Other))

  test("what an object's ACL gives may be copied, and the copy is private"):
    for (key, who, allowed) <- ByAcl if who.isDefined do
      val world = AclWorld()
      assert(copyAs(world, key)._1.status == (if allowed then 200 else 403), key)
      assert(world.info("target", "dst").map(_.acl) == Option.when(allowed)(ObjectAcl()), key)

  test("a private source tells no more than a missing one, until the bucket's ACL lets its keys be listed"):
    val world = AclWorld()
    val etag = world.info("bucket", "private").get.etag
    for
      key <- Seq("private", "missing")
      headers <- Seq(Nil, Seq("x-amz-copy-source-if-none-match" -> etag), Seq("x-amz-copy-source-if-match" -> "no"),
        Seq("x-amz-checksum-algorithm" -> "SHA1"))
    do assert(refusal(copyAs(world, key, headers*)) == (403, Some("AccessDenied")), s"$key $headers")
    world.setBucketAcl(CannedAcl.AuthenticatedRead)
    assert(refusal(copyAs(world, "private")) == (403, Some("AccessDenied")))
    assert(refusal(copyAs(world, "missing")) == (404, Some("NoSuchKey")))
    assert(world.info("target", "dst").isEmpty)

  test("a source that turns private between two attempts is refused at the second"):
    @volatile var shown = Vector.empty[Boolean]
    /** Its first attempt finds that something changed after `selectSource`. */
    class Retrying(inner: InMemoryBackend) extends StorageBackend:
      export inner.{copyObject as _, *}
      override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
        val from = request.source
        val recorded = request.copy(selectSource = info =>
          val judged = request.selectSource(info)
          shown :+= judged.isRight
          judged)
        for
          first <- inner.headObject(HeadObjectRequest(request.authorizeSource, from.bucket, from.key))
          _ <- recorded.selectSource(first).fold(Future.failed, Future.successful)
          _ <- inner.putObjectAcl(PutObjectAclRequest(Authorize.Always, from.bucket, from.key, CannedAcl.Private))
          copied <- inner.copyObject(recorded)
        yield copied
    val world = AclWorld(Retrying(_))
    assert(refusal(copyAs(world, "public")) == (403, Some("AccessDenied")))
    assert(shown == Vector(true, false))
    assert(world.info("target", "dst").isEmpty)

  test("a copy by a backend that never called selectSource is not answered as copied"):
    class Unasked(inner: InMemoryBackend) extends StorageBackend:
      export inner.{copyObject as _, *}
      override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
        inner.copyObject(request.copy(selectSource = _ => Right(())))
    val world = AclWorld(Unasked(_))
    assert(refusal(copyAs(world, "public")) == (403, Some("AccessDenied")))
    // The owner's right does not depend on the info
    val own = world.request("PUT", "/bucket/dst", headers = Seq("x-amz-copy-source" -> "/bucket/private"))
    assert(own._1.status == 200)

  private val ReplaceMetadata = "x-amz-metadata-directive" -> "REPLACE"
  private val ReplaceTags = "x-amz-tagging-directive" -> "REPLACE"

  /** `AclWorld`, its object `public` having the tag `a`. */
  private def tagged(wrap: InMemoryBackend => StorageBackend = identity): AclWorld =
    val world = AclWorld(wrap)
    waitFor(world.backend.putObjectTags(PutObjectTagsRequest(Authorize.Always, "bucket", "public",
      ObjectTags.stored(Seq("a" -> "1")))))
    world

  private def waitFor[T](f: Future[T]): T = Await.result(f, 5.seconds)

  private def tagsAt(world: AclWorld, bucket: String, key: String): Option[Vector[(String, String)]] =
    world.info(bucket, key).map(_.tags.entries)

  test("a copy has the source's tags or the request's, whatever becomes of the metadata"):
    val world = tagged()
    def copied(key: String, headers: (String, String)*): Vector[(String, String)] =
      val all = ("x-amz-copy-source" -> "/bucket/public") +: headers
      val (r, body) = world.request("PUT", s"/bucket/$key", headers = all)
      assert(r.status == 200, String(body, UTF_8))
      tagsAt(world, "bucket", key).get
    val sources = Vector("a" -> "1")
    assert(copied("copy") == sources)
    assert(copied("copy", ReplaceMetadata) == sources)
    assert(copied("copy", ReplaceTags, "x-amz-tagging" -> "b=2") == Vector("b" -> "2"))
    assert(copied("copy", ReplaceTags) == Vector.empty)
    assert(copied("public", ReplaceMetadata) == sources)
    assert(copied("public", ReplaceMetadata, ReplaceTags, "x-amz-tagging" -> "c=3") == Vector("c" -> "3"))

  test("a source's tags are copied only by who may read them, which is judged before the conditions"):
    val world = tagged()
    val denied = (403, Some("AccessDenied"))
    val failing = "x-amz-copy-source-if-match" -> "\"no\""
    def message(answer: (HttpResponse, Array[Byte])) = TestXml.child(TestXml.parse(answer._2), "Message").get
    for headers <- Seq(Nil, Seq(ReplaceMetadata), Seq(failing)) do
      val answer = copyAs(world, "public", headers*)
      assert(refusal(answer) == denied, headers)
      for hint <- Seq("s3:GetObjectTagging", "x-amz-tagging-directive: REPLACE") do
        assert(message(answer).contains(hint), headers)
    // One that may not be read at all has tags too, which the refusal does not tell
    waitFor(world.backend.putObjectTags(PutObjectTagsRequest(Authorize.Always, "bucket", "private",
      ObjectTags.stored(Seq("a" -> "1")))))
    val unread = copyAs(world, "private")
    assert(refusal(unread) == denied && message(unread) == S3Error.AccessDenied().message)
    assert(world.info("target", "dst").isEmpty)
    // Without tags to take there is nothing to refuse
    assert(copyAs(world, "accounts")._1.status == 200)
    assert(copyAs(world, "public", ReplaceTags, failing)._1.status == 412)
    assert(copyAs(world, "public", ReplaceTags, "x-amz-tagging" -> "b=2")._1.status == 200)
    assert(tagsAt(world, "target", "dst").contains(Vector("b" -> "2")))
    val all = Vector(KeyPattern("", prefix = true))
    world.setRules(PublicRules(read = all))
    assert(refusal(copyAs(world, "public")) == denied)
    for rules <- Seq(PublicRules(readTags = all), PublicRules(read = all, readTags = all)) do
      world.setRules(rules)
      assert(copyAs(world, "public")._1.status == 200, rules)
      assert(tagsAt(world, "target", "dst").contains(Vector("a" -> "1")), rules)

  test("a source that gets tags between two attempts is judged for them at the second"):
    class Retrying(inner: InMemoryBackend) extends StorageBackend:
      export inner.{copyObject as _, *}
      override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
        val from = request.source
        for
          first <- inner.headObject(HeadObjectRequest(request.authorizeSource, from.bucket, from.key))
          _ <- request.selectSource(first).fold(Future.failed, Future.successful)
          _ <- inner.putObjectTags(PutObjectTagsRequest(Authorize.Always, from.bucket, from.key,
            ObjectTags.stored(Seq("a" -> "1"))))
          copied <- inner.copyObject(request)
        yield copied
    val world = AclWorld(Retrying(_))
    assert(refusal(copyAs(world, "public")) == (403, Some("AccessDenied")))
    assert(world.info("target", "dst").isEmpty)

  test("a copy that took tags without having them judged is not answered as copied"):
    class Unasked(inner: InMemoryBackend) extends StorageBackend:
      export inner.{copyObject as _, *}
      override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
        inner.copyObject(request.copy(selectSource = _ => Right(())))
    val world = tagged(Unasked(_))
    // The object may be read by a policy, whatever its info
    world.setRules(PublicRules(read = Vector(KeyPattern("", prefix = true))))
    assert(refusal(copyAs(world, "public")) == (403, Some("AccessDenied")))
    assert(copyAs(world, "accounts")._1.status == 200)
    assert(copyAs(world, "public", ReplaceTags)._1.status == 200)

  test("x-amz-expiration is the copy's, not its source's"):
    val soon = Some(ObjectExpiration(Instant.parse("2026-12-08T00:00:00Z"), "soon"))
    val later = Some(ObjectExpiration(Instant.parse("2026-12-09T00:00:00Z"), "later"))
    for (source, made, expected) <- Seq((soon, later,
        Vector("expiry-date=\"Wed, 09 Dec 2026 00:00:00 GMT\", rule-id=\"later\"")), (soon, None, Vector.empty)) do
      val (r, _) = copy(stub(Right(Source.copy(expiration = source)), Result.copy(expiration = made)))
      assert(r.status == 200 && r.headers.getAll("x-amz-expiration") == expected, made)

  test("a copy that is refused has no x-amz-expiration"):
    val expiring = Some(ObjectExpiration(Instant.parse("2026-12-08T00:00:00Z"), "soon"))
    val backend = stub(Right(Source.copy(expiration = expiring)), Result.copy(expiration = expiring))
    val (r, _) = copy(backend, headers = Seq("x-amz-copy-source-if-match" -> "other"))
    assert(r.status == 412 && !r.headers.contains("x-amz-expiration"))


  private def copying(world: VersionedWorld, from: String, to: String = "/bucket/c"): (HttpResponse, Array[Byte]) =
    world.request("PUT", to, headers = Seq("x-amz-copy-source" -> from))

  test("a copy of a version by its id answers both ids, and onto itself it restores"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    val second = world.put("k", "two").get
    val (r, _) = copying(world, s"/bucket/k?versionId=$first")
    assert(r.status == 200 && r.headers.get("x-amz-copy-source-version-id").contains(first))
    val made = r.headers.get("x-amz-version-id").get
    assert(made != first && made != second)
    assert(new String(world.request("GET", "/bucket/c")._2, UTF_8) == "one")
    assert(copying(world, "/bucket/k")._1.headers.get("x-amz-copy-source-version-id").contains(second))
    val onto = copying(world, "/bucket/k", "/bucket/k")
    assert(onto._1.status == 400 && code(onto._2).contains("InvalidRequest"))
    assert(copying(world, s"/bucket/k?versionId=$first", "/bucket/k")._1.status == 200)
    assert(new String(world.request("GET", "/bucket/k")._2, UTF_8) == "one")

  test("when Suspended a copy sends no id of its own, and names a null source"):
    val world = VersionedWorld(Seq(BucketVersioning.Suspended))
    world.put("k", "one")
    val (r, _) = copying(world, "/bucket/k")
    assert(r.status == 200 && !r.headers.contains("x-amz-version-id"))
    assert(r.headers.get("x-amz-copy-source-version-id").contains("null"))

  test("a copy's source that is missing, or a marker"):
    val world = VersionedWorld()
    world.put("k", "one")
    val marker = world.remove("k").get
    for (query, status, error) <- Seq((s"?versionId=$NoVersion", 404, "NoSuchVersion"),
        (s"?versionId=$marker", 400, "InvalidRequest"), ("", 404, "NoSuchKey"),
        ("?versionId=", 400, "InvalidArgument"), ("?versionId=x", 400, "InvalidArgument")) do
      val answer = copying(world, s"/bucket/k$query")
      assert(answer._1.status == status && code(answer._2).contains(error) && marked(answer) == (None, None), query)

  test("a refusal for a source's tags names the right that the source needs"):
    val world = VersionedWorld()
    val first = world.put("k", "one", Seq("x-amz-tagging" -> "a=1", "x-amz-acl" -> "public-read")).get
    Await.result(world.backend.createBucket(CreateBucketRequest("target", Other.account)), 5.seconds)
    for (query, needed) <- Seq((s"?versionId=$first", "s3:GetObjectVersionTagging"), ("", "s3:GetObjectTagging")) do
      val (r, body) = world.request("PUT", "/target/c", headers = Seq("x-amz-copy-source" -> s"/bucket/k$query"),
        who = Some(Other))
      assert(r.status == 403 && TestXml.child(TestXml.parse(body), "Message").exists(_.contains(s"($needed)")), query)
