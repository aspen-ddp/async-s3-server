package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite
import org.w3c.dom.Element
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** Who may do what, asked of every operation through the handler. */
class PermissionsSuite extends AnyFunSuite with HandlerTesting:
  import Permission.{Read, Write}

  private val ExpectedOwner = "x-amz-expected-bucket-owner"
  private val ExpectedSourceOwner = "x-amz-source-expected-bucket-owner"

  /** A request that uses `World.Bucket`, and whether a read and a write grant on it allow that. `allowed` is the status
    * when they do, `expected` the header naming the owner expected of that bucket.
    */
  private final case class Op(name: String, read: Boolean, write: Boolean, method: String, path: String,
    query: String = "", headers: Seq[(String, String)] = Nil, body: String = "", allowed: Int = 200,
    expected: String = ExpectedOwner):

    def allows(rights: Set[Permission]): Boolean = (read && rights(Read)) || (write && rights(Write))

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  private def md5(text: String): Array[Byte] = MessageDigest.getInstance("MD5").digest(text.getBytes(UTF_8))

  private val Until = clock.instant().plusSeconds(3600)

  /** `Creds` owns `bucket` and `Other` owns `others`; each has Object Lock, and holds object `k`, which is locked, and
    * an upload of `up` with one part.
    */
  private class World:
    val backend = InMemoryBackend(clock)
    private val handler = S3Handler(S3Config(), provider, backend, clock)
    private val uploads = Seq("bucket" -> Creds, "others" -> Other).map: (name, owner) =>
      await(backend.createBucket(CreateBucketRequest(name, owner.account, objectLock = true)))
      val lock = Seq("x-amz-object-lock-mode" -> "GOVERNANCE", "x-amz-object-lock-legal-hold" -> "OFF",
        "x-amz-object-lock-retain-until-date" -> Until.toString)
      assert(request(owner, "PUT", s"/$name/k", headers = lock, body = "hello world")._1.status == 200)
      val id = await(backend.createMultipartUpload(CreateUploadRequest(Authorize.Always, name, "up", owner.account)))
        .uploadId
      assert(request(owner, "PUT", s"/$name/up", s"partNumber=1&uploadId=$id", body = "part")._1.status == 200)
      name -> id
    .toMap
    private val rules = CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector("*"))))
    await(backend.putBucketCors(PutBucketCorsRequest(Authorize.Always, "bucket", rules)))
    private val lifecycle = LifecycleConfiguration(Vector(LifecycleRule("old", enabled = true, LifecycleFilter(),
      Some(LifecycleExpiration.Days(1)))))
    await(backend.putBucketLifecycle(PutBucketLifecycleRequest(Authorize.Always, "bucket", lifecycle)))
    // A policy that allows none of the operations below, in a bucket that would take another.
    private val policy = BucketPolicy("{}", PublicRules(read = Vector(KeyPattern("elsewhere/", prefix = true))))
    await(backend.putPublicAccessBlock(PutPublicAccessBlockRequest(Authorize.Always, "bucket", PublicAccessBlock())))
    await(backend.putBucketPolicy(PutBucketPolicyRequest(Authorize.Always, "bucket", policy)))

    def request(creds: Credentials, method: String, path: String, query: String = "",
      headers: Seq[(String, String)] = Nil, body: String = ""): (HttpResponse, Array[Byte]) =
      stream(creds, method, path, query, headers, ByteStream(body.getBytes(UTF_8)), body.length)

    def stream(creds: Credentials, method: String, path: String, query: String, headers: Seq[(String, String)],
      body: ByteStream, length: Int): (HttpResponse, Array[Byte]) =
      send(handler, signed(method, path, query, body = body, creds = creds,
        headers = Headers((headers :+ ("Content-Length" -> length.toString))*)))

    def run(op: Op, creds: Credentials, extra: (String, String)*): (HttpResponse, Array[Byte]) =
      request(creds, op.method, op.path, op.query, op.headers ++ extra, op.body)

    def grant(bucket: String, to: Credentials, rights: Set[Permission]): Unit =
      await(backend.setGrants(bucket, Map(to.account -> rights)))

    /** Everything stored in the buckets that exist. */
    def state: Seq[Any] =
      for
        owner <- Seq(Creds, Other)
        bucket <- await(backend.listBuckets(ListBucketsRequest(owner.account)))
        listed = await(backend.listMultipartUploads(ListUploadsRequest(Authorize.Always, bucket.name)))
        parts = listed.uploads.map: u =>
          await(backend.listParts(ListPartsRequest(Authorize.Always, bucket.name, u.key, u.uploadId)))
        objects = await(backend.listObjects(ListObjectsRequest(Authorize.Always, bucket.name)))
        cors = await(backend.getBucketCors(GetBucketCorsRequest(Authorize.Always, bucket.name)))
        lifecycle = await(backend.getBucketLifecycle(GetBucketLifecycleRequest(Authorize.Always, bucket.name)))
        policy = await(backend.getBucketPolicy(GetBucketPolicyRequest(Authorize.Always, bucket.name)))
        block = await(backend.getPublicAccessBlock(GetPublicAccessBlockRequest(Authorize.Always, bucket.name)))
        ownership = await(backend.getBucketOwnership(GetBucketOwnershipRequest(Authorize.Always, bucket.name)))
        lock = await(
          backend.getObjectLockConfiguration(GetObjectLockConfigurationRequest(Authorize.Always, bucket.name)))
      yield (bucket, objects, parts, cors, lifecycle, policy, block, ownership, lock)

    /** Every operation that names a bucket, but CreateBucket and DeleteObjects. Without `present`, they name an object
      * and an upload that do not exist in it.
      */
    def operations(bucket: String = "bucket", present: Boolean = true): Seq[Op] =
      val k = if present then "k" else "missing"
      val id = if present then uploads("bucket") else "missing"
      val part = s"partNumber=2&uploadId=$id"
      val etag = md5("part").map(b => f"${b & 0xff}%02x").mkString
      val complete = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>" +
        s"<ETag>$etag</ETag></Part></CompleteMultipartUpload>"
      val fromOthers = Seq("x-amz-copy-source" -> "/others/k")
      val fromBucket = Seq("x-amz-copy-source" -> s"/$bucket/$k")
      val cors = "<CORSConfiguration><CORSRule><AllowedMethod>PUT</AllowedMethod>" +
        "<AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>"
      val lifecycle = "<LifecycleConfiguration><Rule><Prefix/><Status>Enabled</Status>" +
        "<Expiration><Days>2</Days></Expiration></Rule></LifecycleConfiguration>"
      val policy = """{"Statement":{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket",""" +
        s""""Resource":"arn:aws:s3:::$bucket"}}"""
      Seq(
        Op("HeadBucket", true, false, "HEAD", s"/$bucket"),
        Op("GetBucketLocation", true, true, "GET", s"/$bucket", "location"),
        Op("GetBucketVersioning", true, true, "GET", s"/$bucket", "versioning"),
        Op("PutBucketVersioning", false, false, "PUT", s"/$bucket", "versioning",
          body = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
        // Its owner is past the check: the bucket is not empty.
        Op("DeleteBucket", false, false, "DELETE", s"/$bucket", allowed = 409),
        Op("GetBucketAcl", false, false, "GET", s"/$bucket", "acl"),
        Op("PutBucketAcl", false, false, "PUT", s"/$bucket", "acl", Seq("x-amz-acl" -> "private")),
        Op("GetObjectAcl", false, false, "GET", s"/$bucket/$k", "acl"),
        Op("PutObjectAcl", false, false, "PUT", s"/$bucket/$k", "acl", Seq("x-amz-acl" -> "private")),
        Op("GetBucketCors", false, false, "GET", s"/$bucket", "cors"),
        Op("PutBucketCors", false, false, "PUT", s"/$bucket", "cors", body = cors),
        Op("DeleteBucketCors", false, false, "DELETE", s"/$bucket", "cors", allowed = 204),
        Op("GetBucketLifecycleConfiguration", false, false, "GET", s"/$bucket", "lifecycle"),
        Op("PutBucketLifecycleConfiguration", false, false, "PUT", s"/$bucket", "lifecycle", body = lifecycle),
        Op("DeleteBucketLifecycle", false, false, "DELETE", s"/$bucket", "lifecycle", allowed = 204),
        Op("GetBucketPolicy", false, false, "GET", s"/$bucket", "policy"),
        Op("PutBucketPolicy", false, false, "PUT", s"/$bucket", "policy", body = policy, allowed = 204),
        Op("DeleteBucketPolicy", false, false, "DELETE", s"/$bucket", "policy", allowed = 204),
        Op("GetBucketPolicyStatus", false, false, "GET", s"/$bucket", "policyStatus"),
        Op("GetPublicAccessBlock", false, false, "GET", s"/$bucket", "publicAccessBlock"),
        Op("PutPublicAccessBlock", false, false, "PUT", s"/$bucket", "publicAccessBlock",
          body = "<PublicAccessBlockConfiguration/>"),
        Op("DeletePublicAccessBlock", false, false, "DELETE", s"/$bucket", "publicAccessBlock", allowed = 204),
        Op("GetBucketOwnershipControls", false, false, "GET", s"/$bucket", "ownershipControls"),
        Op("PutBucketOwnershipControls", false, false, "PUT", s"/$bucket", "ownershipControls",
          body = "<OwnershipControls><Rule><ObjectOwnership>ObjectWriter</ObjectOwnership></Rule></OwnershipControls>"),
        Op("DeleteBucketOwnershipControls", false, false, "DELETE", s"/$bucket", "ownershipControls", allowed = 204),
        Op("GetObjectLockConfiguration", true, true, "GET", s"/$bucket", "object-lock"),
        Op("PutObjectLockConfiguration", false, false, "PUT", s"/$bucket", "object-lock",
          body = "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention>" +
            "<Mode>GOVERNANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>"),
        Op("GetObjectRetention", true, false, "GET", s"/$bucket/$k", "retention"),
        Op("PutObjectRetention", false, true, "PUT", s"/$bucket/$k", "retention",
          body = s"<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>${Until.plusSeconds(1)}</RetainUntilDate>" +
            "</Retention>"),
        Op("GetObjectLegalHold", true, false, "GET", s"/$bucket/$k", "legal-hold"),
        Op("PutObjectLegalHold", false, true, "PUT", s"/$bucket/$k", "legal-hold",
          body = "<LegalHold><Status>ON</Status></LegalHold>"),
        Op("PutObjectLegalHold OFF", false, false, "PUT", s"/$bucket/$k", "legal-hold",
          body = "<LegalHold><Status>OFF</Status></LegalHold>"),
        Op("ListObjects", true, false, "GET", s"/$bucket"),
        Op("ListObjectsV2", true, false, "GET", s"/$bucket", "list-type=2"),
        Op("ListMultipartUploads", true, true, "GET", s"/$bucket", "uploads"),
        Op("ListObjectVersions", true, false, "GET", s"/$bucket", "versions"),
        Op("GetObject", true, false, "GET", s"/$bucket/$k"),
        Op("GetObject of a part", true, false, "GET", s"/$bucket/$k", "partNumber=1"),
        Op("HeadObject", true, false, "HEAD", s"/$bucket/$k"),
        Op("HeadObject of a part", true, false, "HEAD", s"/$bucket/$k", "partNumber=1"),
        Op("GetObjectTagging", true, false, "GET", s"/$bucket/$k", "tagging"),
        Op("GetObjectAttributes", true, false, "GET", s"/$bucket/$k", "attributes",
          Seq("x-amz-object-attributes" -> "ETag,ObjectParts")),
        Op("PutObjectTagging", false, true, "PUT", s"/$bucket/$k", "tagging",
          body = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>"),
        Op("DeleteObjectTagging", false, true, "DELETE", s"/$bucket/$k", "tagging", allowed = 204),
        Op("PutObject", false, true, "PUT", s"/$bucket/$k", body = "changed"),
        Op("DeleteObject", false, true, "DELETE", s"/$bucket/$k", allowed = 204),
        Op("CreateMultipartUpload", false, true, "POST", s"/$bucket/$k", "uploads"),
        Op("UploadPart", false, true, "PUT", s"/$bucket/up", part, body = "changed"),
        Op("CompleteMultipartUpload", false, true, "POST", s"/$bucket/up", s"uploadId=$id", body = complete),
        Op("ListParts", false, true, "GET", s"/$bucket/up", s"uploadId=$id"),
        Op("AbortMultipartUpload", false, true, "DELETE", s"/$bucket/up", s"uploadId=$id", allowed = 204),
        Op("CopyObject into the bucket", false, true, "PUT", s"/$bucket/new", headers = fromOthers),
        Op("CopyObject from the bucket", true, false, "PUT", "/others/new", headers = fromBucket,
          expected = ExpectedSourceOwner),
        Op("UploadPartCopy into the bucket", false, true, "PUT", s"/$bucket/up", part, fromOthers),
        Op("UploadPartCopy from the bucket", true, false, "PUT", "/others/up",
          s"partNumber=2&uploadId=${uploads("others")}", fromBucket, expected = ExpectedSourceOwner))

  /** Runs `check` on every operation, each in a world of its own. */
  private def everyOperation(bucket: String = "bucket", present: Boolean = true)(check: (World, Op) => Unit): Unit =
    for i <- World().operations().indices do
      val world = World()
      check(world, world.operations(bucket, present)(i))

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  private def assertFailed(op: Op, answer: (HttpResponse, Array[Byte]), status: Int, error: String): Unit =
    val (r, body) = answer
    assert(r.status == status, op.name)
    if op.method == "HEAD" then assert(body.isEmpty, op.name)
    else assert(code(body).contains(error), op.name)

  private def assertDenied(op: Op, answer: (HttpResponse, Array[Byte])): Unit =
    assertFailed(op, answer, 403, "AccessDenied")

  test("these tests try every operation"):
    val tried = World().operations().map: op =>
      Router.route(signed(op.method, op.path, op.query, headers = Headers(op.headers*))).map(_.operation)
    // CreateBucket and ListBuckets are every account's; DeleteObjects answers by key, and has tests of its own.
    val others = Set(Operation.CreateBucket, Operation.ListBuckets, Operation.DeleteObjects)
    assert(tried.collect { case Right(o) => o }.toSet == Operation.values.toSet -- others)

  test("a stranger is refused every operation, and changes nothing"):
    everyOperation(): (world, op) =>
      val before = world.state
      assertDenied(op, world.run(op, Other))
      assert(world.state == before, op.name)

  test("a stranger is refused alike where the object or the upload does not exist"):
    everyOperation(present = false)((world, op) => assertDenied(op, world.run(op, Other)))

  test("a missing bucket is NoSuchBucket for everyone"):
    everyOperation(bucket = "absent"): (world, op) =>
      assertFailed(op, world.run(op, Other), 404, "NoSuchBucket")

  test("the owner may do everything"):
    everyOperation(): (world, op) =>
      world.grant("others", Creds, Set(Read, Write))
      assert(world.run(op, Creds)._1.status == op.allowed, op.name)

  for rights <- Seq(Set(Read), Set(Write), Set(Read, Write)) do
    test(s"a grant of ${rights.mkString(" and ")} allows its operations, and no others"):
      everyOperation(): (world, op) =>
        world.grant("bucket", Other, rights)
        val before = world.state
        val answer = world.run(op, Other)
        if op.allows(rights) then assert(answer._1.status == op.allowed, op.name)
        else
          assertDenied(op, answer)
          assert(world.state == before, op.name)

  test("a revoked grant is refused"):
    val world = World()
    world.grant("bucket", Other, Set(Read))
    assert(world.request(Other, "GET", "/bucket/k")._1.status == 200)
    world.grant("bucket", Other, Set.empty)
    assert(world.request(Other, "GET", "/bucket/k")._1.status == 403)

  test("a stranger does not learn whether a condition holds"):
    val world = World()
    val source = "x-amz-copy-source" -> "/bucket/k"
    val requests = Seq(
      ("GET", "/bucket/k", Seq("If-Match" -> "\"no\"")),
      ("GET", "/bucket/k", Seq("If-None-Match" -> "*")),
      ("GET", "/bucket/k", Seq("Range" -> "bytes=100-")),
      ("PUT", "/bucket/k", Seq("If-None-Match" -> "*")),
      ("PUT", "/bucket/missing", Seq("If-Match" -> "*")),
      ("DELETE", "/bucket/k", Seq("If-Match" -> "\"no\"")),
      ("PUT", "/others/new", Seq(source, "x-amz-copy-source-if-match" -> "\"no\"")),
      ("PUT", "/bucket/k", Seq("x-amz-copy-source" -> "/others/k", "If-None-Match" -> "*")))
    for (method, path, headers) <- requests do
      val (r, body) = world.request(Other, method, path, headers = headers)
      assert(r.status == 403 && code(body).contains("AccessDenied"), s"$method $path $headers")

  /** Conditions of a write or a delete of `/bucket/<key>`, each with the status the request has where it is allowed. */
  private val etag = md5("hello world").map(b => f"${b & 0xff}%02x").mkString
  private val readingConditions = Seq(
    ("PUT", "k", Seq("If-Match" -> etag), 200),
    ("PUT", "k", Seq("If-Match" -> "\"no\""), 412),
    ("PUT", "k", Seq("If-Match" -> "*"), 200),
    ("PUT", "missing", Seq("If-Match" -> etag), 404),
    ("PUT", "k", Seq("x-amz-copy-source" -> "/others/k", "If-Match" -> etag), 200),
    ("DELETE", "k", Seq("If-Match" -> etag), 204),
    ("DELETE", "k", Seq("If-Match" -> "\"no\""), 412),
    ("DELETE", "missing", Seq("If-Match" -> etag), 204),
    ("DELETE", "k", Seq("x-amz-if-match-size" -> "11"), 204),
    ("DELETE", "k", Seq("If-Match" -> "*", "x-amz-if-match-size" -> "1"), 412),
    ("DELETE", "k", Seq("x-amz-if-match-last-modified-time" -> "2001-01-01T00:00:00Z"), 412))
  private val otherConditions = Seq(
    ("PUT", "k", Seq("If-None-Match" -> "*"), 412),
    ("PUT", "missing", Seq("If-None-Match" -> "*"), 200),
    ("DELETE", "k", Seq("If-Match" -> "*"), 204))

  test("a condition on an object's ETag, size or date needs the read right too, any other does not"):
    for
      (conditions, reads) <- Seq(readingConditions -> true, otherConditions -> false)
      (method, key, headers, status) <- conditions
      rights <- Seq(Set(Read), Set(Write), Set(Read, Write))
    do
      val world = World()
      world.grant("bucket", Other, rights)
      val before = world.state
      val (r, body) = world.request(Other, method, s"/bucket/$key", headers = headers)
      val clue = s"$method $key $headers, granted $rights"
      if rights(Write) && (rights(Read) || !reads) then assert(r.status == status, clue)
      else
        assert(r.status == 403 && code(body).contains("AccessDenied"), clue)
        assert(world.state == before, clue)

  test("a CompleteMultipartUpload with If-Match needs the read right too, one with If-None-Match does not"):
    for
      (header, status) <- Seq(("If-Match" -> "\"no\"") -> 404, ("If-None-Match" -> "*") -> 200)
      rights <- Seq(Set(Write), Set(Read, Write))
    do
      val world = World()
      world.grant("bucket", Other, rights)
      val complete = world.operations().find(_.name == "CompleteMultipartUpload").get
      val answer = world.run(complete, Other, header)
      if rights(Read) || header._1 == "If-None-Match" then assert(answer._1.status == status, s"$header $rights")
      else assertDenied(complete, answer)

  test("a copy within one bucket needs both rights in it"):
    val copy = Seq("x-amz-copy-source" -> "/bucket/k")
    for (rights, status) <- Seq(Set(Read) -> 403, Set(Write) -> 403, Set(Read, Write) -> 200) do
      val world = World()
      world.grant("bucket", Other, rights)
      assert(world.request(Other, "PUT", "/bucket/new", headers = copy)._1.status == status, rights)

  test("the writer of an object in another's bucket cannot read it without a read grant"):
    val world = World()
    world.grant("bucket", Other, Set(Write))
    assert(world.request(Other, "PUT", "/bucket/theirs", body = "x")._1.status == 200)
    assert(world.request(Other, "GET", "/bucket/theirs")._1.status == 403)
    assert(world.request(Creds, "GET", "/bucket/theirs")._1.status == 200)

  test("a refused PutObject and UploadPart cancel the body, unread"):
    everyOperation(): (world, op) =>
      if Set("PutObject", "UploadPart")(op.name) then
        val body = UnreadBody()
        assertDenied(op, world.stream(Other, op.method, op.path, op.query, op.headers, body, 5))
        assert(body.reads == 0 && body.cancelled, op.name)

  /** Ids that are not the owner's of `bucket`: another account's, and malformed ones. */
  private val WrongIds = Seq(Other.account.toString, Creds.account.toString.toUpperCase, "123456789012", "")

  test("the expected owner is checked on every operation"):
    everyOperation(): (world, op) =>
      world.grant("others", Creds, Set(Read, Write))
      val before = world.state
      for wrong <- WrongIds do assertDenied(op, world.run(op, Creds, op.expected -> wrong))
      // Every value of a repeated header counts.
      val repeated = Seq(op.expected -> Creds.account.toString, op.expected -> Other.account.toString)
      assertDenied(op, world.run(op, Creds, repeated*))
      assert(world.state == before, op.name)
      assert(world.run(op, Creds, op.expected -> Creds.account.toString)._1.status == op.allowed, op.name)

  test("a repeated expected owner that is the owner each time is accepted"):
    val world = World()
    world.grant("others", Creds, Set(Read, Write))
    val id = Creds.account.toString
    for op <- world.operations().filter(o => Set("GetObject", "CopyObject from the bucket")(o.name)) do
      assert(world.run(op, Creds, op.expected -> id, op.expected -> id)._1.status == op.allowed, op.name)

  private def deleteObjects(world: World, creds: Credentials, bucket: String, keys: Seq[String],
    headers: (String, String)*): (HttpResponse, Array[Byte]) =
    val xml = keys.map(k => s"<Object><Key>$k</Key></Object>").mkString("<Delete>", "", "</Delete>")
    val digest = "Content-MD5" -> Base64.getEncoder.encodeToString(md5(xml))
    world.request(creds, "POST", s"/$bucket", "delete", digest +: headers, xml)

  /** The entries `name` of a DeleteObjects answer: each key, and its code if it is an `Error`. */
  private def entries(body: Array[Byte], name: String): Seq[(Option[String], Option[String])] =
    val nodes = TestXml.parse(body).getChildNodes
    (0 until nodes.getLength).map(nodes.item).collect:
      case e: Element if e.getLocalName == name => TestXml.child(e, "Key") -> TestXml.child(e, "Code")

  test("DeleteObjects refuses each key to who may not write, whether it exists or not"):
    for rights <- Seq(Set.empty[Permission], Set(Read)) do
      val world = World()
      world.grant("bucket", Other, rights)
      val before = world.state
      val (r, body) = deleteObjects(world, Other, "bucket", Seq("k", "missing"))
      assert(r.status == 200)
      assert(entries(body, "Error") == Seq("k", "missing").map(k => Some(k) -> Some("AccessDenied")))
      assert(entries(body, "Deleted").isEmpty)
      assert(world.state == before)

  test("DeleteObjects deletes for who may write"):
    val world = World()
    world.grant("bucket", Other, Set(Write))
    val (r, body) = deleteObjects(world, Other, "bucket", Seq("k", "missing"))
    assert(r.status == 200)
    assert(entries(body, "Deleted").flatMap(_._1) == Seq("k", "missing") && entries(body, "Error").isEmpty)
    assert(world.request(Creds, "GET", "/bucket/k")._1.status == 404)

  test("DeleteObjects needs the read right for an object whose condition asks for it, and for no other"):
    val objects = Seq("<Key>k</Key><ETag>no</ETag>", "<Key>k</Key><Size>1</Size>",
      "<Key>k</Key><LastModifiedTime>2001-01-01T00:00:00Z</LastModifiedTime>", "<Key>missing</Key><ETag>no</ETag>",
      "<Key>k</Key><ETag>*</ETag>", "<Key>k</Key>")
    val xml = objects.map(o => s"<Object>$o</Object>").mkString("<Delete>", "", "</Delete>")
    val digest = "Content-MD5" -> Base64.getEncoder.encodeToString(md5(xml))
    val denied = Some("AccessDenied")
    val failed = Some("PreconditionFailed")
    for (rights, errors) <- Seq(
      Set(Write) -> Seq("k" -> denied, "k" -> denied, "k" -> denied, "missing" -> denied),
      Set(Read, Write) -> Seq("k" -> failed, "k" -> failed, "k" -> failed)) do
      val world = World()
      world.grant("bucket", Other, rights)
      val (r, body) = world.request(Other, "POST", "/bucket", "delete", Seq(digest), xml)
      assert(r.status == 200)
      assert(entries(body, "Error") == errors.map((key, error) => Some(key) -> error), rights)
      assert(world.request(Creds, "GET", "/bucket/k")._1.status == 404)

  test("DeleteObjects of a missing bucket, or with a wrong expected owner, fails whole"):
    val world = World()
    val before = world.state
    val (missing, missingBody) = deleteObjects(world, Other, "absent", Seq("k"))
    assert(missing.status == 404 && code(missingBody).contains("NoSuchBucket"))
    for wrong <- WrongIds do
      val (r, body) = deleteObjects(world, Creds, "bucket", Seq("k"), ExpectedOwner -> wrong)
      assert(r.status == 403 && code(body).contains("AccessDenied"), wrong)
    assert(world.state == before)
    val (r, body) = deleteObjects(world, Creds, "bucket", Seq("k"), ExpectedOwner -> Creds.account.toString)
    assert(r.status == 200 && entries(body, "Deleted").size == 1)
