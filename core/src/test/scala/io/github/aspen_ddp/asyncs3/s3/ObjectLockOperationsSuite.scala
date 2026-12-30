package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.{Clock, Duration, Instant, ZoneId, ZoneOffset}
import java.util.Base64
import org.w3c.dom.Element

/** Object Lock through the handler: a bucket's configuration, the retention and the legal hold of versions, the headers
  * of writes, reads and deletes, and what is refused.
  */
class ObjectLockOperationsSuite extends ObjectAclTesting:
  import RetentionMode.{Compliance, Governance}

  private type Answer = (HttpResponse, Array[Byte])

  /** A clock that stands still until it is moved on */
  private final class MovableClock extends Clock:
    @volatile var time: Instant = Instant.parse("2026-12-06T08:09:10Z")
    def getZone: ZoneId = ZoneOffset.UTC
    override def withZone(zone: ZoneId): Clock = this
    def instant(): Instant = time

  private val movable = MovableClock()
  override protected val clock: Clock = movable

  private def in(days: Int): Instant = clock.instant().plus(Duration.ofDays(days))

  private val Mode = "x-amz-object-lock-mode"
  private val Until = "x-amz-object-lock-retain-until-date"
  private val Hold = "x-amz-object-lock-legal-hold"
  private val Bypass = "x-amz-bypass-governance-retention" -> "true"
  private val LockHeaders = Seq(Mode, Until, Hold)

  private def retaining(mode: RetentionMode, until: Instant): Seq[(String, String)] =
    Seq(Mode -> mode.name, Until -> until.toString)

  private def shownDate(at: Instant): String = LockDates.render(at)

  private def retention(mode: String, until: String): String =
    s"<Retention><Mode>$mode</Mode><RetainUntilDate>$until</RetainUntilDate></Retention>"
  private def retention(mode: RetentionMode, until: Instant): String = retention(mode.name, until.toString)

  private def hold(status: String): String = s"<LegalHold><Status>$status</Status></LegalHold>"

  private def configuration(rule: String = ""): String =
    s"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>$rule</ObjectLockConfiguration>"
  private def default(mode: String, period: String): String =
    configuration(s"<Rule><DefaultRetention><Mode>$mode</Mode>$period</DefaultRetention></Rule>")

  /** `Creds` owns `bucket`, which has Object Lock, ACLs that are on and no block, and `plain`, which keeps versions
    * without Object Lock and holds `k`. `Other` has no grant in either.
    */
  private class LockWorld(wrap: InMemoryBackend => StorageBackend = identity) extends BucketWorld(wrap):
    waitFor(backend.createBucket(CreateBucketRequest("bucket", Creds.account, ObjectOwnership.ObjectWriter,
      objectLock = true)))
    block(PublicAccessBlock())
    waitFor(backend.createBucket(CreateBucketRequest("plain", Creds.account)))
    waitFor(backend.putBucketVersioning(
      PutBucketVersioningRequest(Authorize.Always, "plain", BucketVersioning.Enabled)))
    assert(request("PUT", "/plain/k", body = "x")._1.status == 200)

    def grant(permissions: Permission*): Unit =
      for bucket <- Seq("bucket", "plain") do
        waitFor(backend.setGrants(bucket, Map(Other.account -> permissions.toSet)))

    /** PUTs `key` of `bucket` with `headers`, and answers its version id */
    def put(key: String, headers: Seq[(String, String)] = Nil): String =
      val (r, body) = request("PUT", s"/bucket/$key", headers = headers, body = "x")
      assert(r.status == 200, String(body, UTF_8))
      r.headers.get("x-amz-version-id").get

    def lock(key: String, id: Option[String] = None): ObjectLock =
      waitFor(backend.headObject(HeadObjectRequest(Authorize.Always, "bucket", key, id))).lock

    def configured(bucket: String = "bucket"): Option[ObjectLockConfiguration] =
      waitFor(backend.getObjectLockConfiguration(GetObjectLockConfigurationRequest(Authorize.Always, bucket)))

    def configure(rule: DefaultRetention): Unit = waitFor(backend.putObjectLockConfiguration(
      PutObjectLockConfigurationRequest(Authorize.Always, "bucket", ObjectLockConfiguration(Some(rule)))))

  private def assertEmpty(answer: Answer, status: Int): Unit =
    assert(answer._1.status == status && answer._2.isEmpty, String(answer._2, UTF_8))

  private def document(answer: Answer, root: String): Element =
    assert(answer._1.status == 200, String(answer._2, UTF_8))
    assert(answer._1.headers.get("Content-Type").contains("application/xml"))
    val doc = TestXml.parse(answer._2)
    assert(doc.getLocalName == root && doc.getNamespaceURI == XmlWriter.S3Namespace)
    doc

  /** The headers of a version's lock in an answer */
  private def shown(answer: Answer): Seq[(String, String)] =
    LockHeaders.flatMap(name => answer._1.headers.get(name).map(name -> _))

  private val BadArgument = (400, Some("InvalidArgument"))
  private val BadRequest = (400, Some("InvalidRequest"))
  private val Denied = (403, Some("AccessDenied"))

  // The bucket's configuration

  test("CreateBucket with Object Lock makes a bucket that has it, and keeps versions"):
    val world = LockWorld()
    for (name, value) <- Seq("one" -> "true", "two" -> "True") do
      val made = world.request("PUT", s"/$name", headers = Seq("x-amz-bucket-object-lock-enabled" -> value))
      assertEmpty(made, 200)
      assert(world.configured(name).contains(ObjectLockConfiguration()))
      assert(String(world.request("GET", s"/$name", "versioning")._2, UTF_8).contains("<Status>Enabled</Status>"))
    assertEmpty(world.request("PUT", "/three", headers = Seq("x-amz-bucket-object-lock-enabled" -> "false")), 200)

  test("CreateBucket with Object Lock of one's own bucket is refused if that has none, and changes nothing"):
    val world = LockWorld()
    val asking = Seq("x-amz-bucket-object-lock-enabled" -> "true")
    assertEmpty(world.request("PUT", "/plain"), 200)
    assert(refusal(world.request("PUT", "/plain", headers = asking)) == (409, Some("BucketAlreadyOwnedByYou")))
    assert(world.configured("plain").isEmpty)
    // Without the header, or with one that asks for none, as ever
    assertEmpty(world.request("PUT", "/plain"), 200)
    assertEmpty(world.request("PUT", "/plain", headers = Seq("x-amz-bucket-object-lock-enabled" -> "false")), 200)
    // A bucket that has it is what was asked for
    assertEmpty(world.request("PUT", "/locked", headers = asking), 200)
    assertEmpty(world.request("PUT", "/locked", headers = asking), 200)
    assertEmpty(world.request("PUT", "/locked"), 200)
    assert(world.configured("locked").contains(ObjectLockConfiguration()))

  test("CreateBucket with an Object Lock header that says neither true nor false is refused, and makes no bucket"):
    val world = LockWorld()
    val header = "x-amz-bucket-object-lock-enabled"
    val wrong = Seq("yes", "1", "Enabled", "", "true false").map(value => Seq(header -> value)) :+
      Seq(header -> "true", header -> "false")
    for headers <- wrong do
      assert(refusal(world.request("PUT", "/new", headers = headers)) == BadArgument, headers)
      assert(world.request("HEAD", "/new")._1.status == 404, headers)
    for (name, value) <- Seq("upper" -> "FALSE", "spaced" -> " false ") do
      assertEmpty(world.request("PUT", s"/$name", headers = Seq(header -> value)), 200)
      assert(world.configured(name).isEmpty)

  test("a configuration is put, shown, replaced and loses its default, and stays on"):
    val world = LockWorld()
    def got(): Element = document(world.request("GET", "/bucket", "object-lock"), "ObjectLockConfiguration")
    assert(TestXml.child(got(), "ObjectLockEnabled").contains("Enabled"))
    assert(got().getElementsByTagNameNS("*", "Rule").getLength == 0)
    for (body, expected) <- Seq(
        default("GOVERNANCE", "<Days>3</Days>") -> Some(DefaultRetention(Governance, RetentionPeriod.Days(3))),
        default("COMPLIANCE", "<Years>2</Years>") -> Some(DefaultRetention(Compliance, RetentionPeriod.Years(2))),
        configuration() -> None) do
      // The token is ignored
      assertEmpty(world.request("PUT", "/bucket", "object-lock", Seq("x-amz-bucket-object-lock-token" -> "t"), body),
        200)
      assert(world.configured().contains(ObjectLockConfiguration(expected)))
      assert(ObjectLockConfigurationDocument.parse(world.request("GET", "/bucket", "object-lock")._2) ==
        Right(ObjectLockConfiguration(expected)))
    assert(world.request("DELETE", "/bucket", "object-lock")._1.status == 501)
    assert(world.configured().isDefined)

  test("Object Lock is turned on in a bucket whose versioning is Enabled, else InvalidBucketState"):
    val world = LockWorld()
    def turnOn(bucket: String) = world.request("PUT", s"/$bucket", "object-lock", body = configuration())
    assert(refusal(world.request("GET", "/plain", "object-lock")) ==
      (404, Some("ObjectLockConfigurationNotFoundError")))
    assertEmpty(world.request("PUT", "/new"), 200)
    assert(refusal(turnOn("new")) == (409, Some("InvalidBucketState")))
    def version(bucket: String, status: String) = world.request("PUT", s"/$bucket", "versioning",
      body = s"<VersioningConfiguration><Status>$status</Status></VersioningConfiguration>")
    assertEmpty(version("new", "Suspended"), 200)
    assert(refusal(turnOn("new")) == (409, Some("InvalidBucketState")))
    assert(world.configured("new").isEmpty)
    assertEmpty(version("new", "Enabled"), 200)
    assertEmpty(turnOn("new"), 200)
    assert(refusal(version("new", "Suspended")) == (409, Some("InvalidBucketState")))
    assertEmpty(version("new", "Enabled"), 200)

  test("a bad configuration is refused, and changes nothing"):
    val world = LockWorld()
    world.configure(DefaultRetention(Governance, RetentionPeriod.Days(1)))
    val before = world.configured()
    for (body, error) <- Seq(
        "" -> "MalformedXML",
        "<ObjectLockConfiguration/>" -> "MalformedXML",
        default("GOVERNANCE", "") -> "MalformedXML",
        default("GOVERNANCE", "<Days>1</Days><Years>1</Years>") -> "MalformedXML",
        default("governance", "<Days>1</Days>") -> "MalformedXML",
        default("GOVERNANCE", "<Days>0</Days>") -> "InvalidRetentionPeriod",
        default("GOVERNANCE", "<Years>101</Years>") -> "InvalidRetentionPeriod",
        configuration().padTo(65537, ' ') -> "MalformedXML") do
      assert(refusal(world.request("PUT", "/bucket", "object-lock", body = body)) == (400, Some(error)), body.take(200))
    assert(world.configured() == before)

  test("any grantee may see the configuration, and only the owner put it, the body unread"):
    val world = LockWorld()
    assert(refusal(world.request("GET", "/bucket", "object-lock", who = Some(Other))) == Denied)
    for permission <- Permission.values do
      world.grant(permission)
      assert(world.request("GET", "/bucket", "object-lock", who = Some(Other))._1.status == 200)
      val body = UnreadBody()
      assert(refusal(world.stream("PUT", "/bucket", "object-lock", Nil, body, Some(Other))) == Denied)
      assert(body.reads == 0 && body.cancelled)

  // Retention and legal hold

  test("a retention is put, shown and extended, of the current version or the one named"):
    val world = LockWorld()
    val first = world.put("k")
    val second = world.put("k")
    val none = (404, Some("NoSuchObjectLockConfiguration"))
    assert(refusal(world.request("GET", "/bucket/k", "retention")) == none)
    val put = world.request("PUT", "/bucket/k", "retention", body = retention(Governance, in(1)))
    assertEmpty(put, 200)
    assert(put._1.headers.get("x-amz-version-id").contains(second))
    assertEmpty(world.request("PUT", "/bucket/k", s"retention&versionId=$first",
      body = retention(Compliance, in(2))), 200)
    assert(world.lock("k") == ObjectLock(Some(ObjectRetention(Governance, in(1)))))
    assert(world.lock("k", Some(first)) == ObjectLock(Some(ObjectRetention(Compliance, in(2)))))
    val got = world.request("GET", "/bucket/k", s"retention&versionId=$first")
    val doc = document(got, "Retention")
    assert(TestXml.children(doc) == Vector("Mode" -> "COMPLIANCE", "RetainUntilDate" -> shownDate(in(2))))
    assert(got._1.headers.get("x-amz-version-id").contains(first))
    assertEmpty(world.request("PUT", "/bucket/k", "retention", body = retention(Governance, in(5))), 200)
    assert(world.lock("k").retention.contains(ObjectRetention(Governance, in(5))))
    // A hold was never set
    assert(refusal(world.request("GET", "/bucket/k", "legal-hold")) == none)

  test("a retention that has passed is still shown, and any other may follow it"):
    val world = LockWorld()
    val (start, until) = (clock.instant(), in(1))
    world.put("k", retaining(Compliance, until))
    movable.time = until
    try
      assert(shown(world.request("HEAD", "/bucket/k")) == Seq(Mode -> "COMPLIANCE", Until -> shownDate(until)))
      assert(world.request("GET", "/bucket/k", "retention")._1.status == 200)
      assertEmpty(world.request("PUT", "/bucket/k", "retention", body = retention(Governance, until.plusSeconds(1))),
        200)
    finally movable.time = start

  test("a legal hold is put on, lifted and still shown, whatever the retention"):
    val world = LockWorld()
    val id = world.put("k", retaining(Compliance, in(1)))
    for status <- Seq("OFF", "ON", "OFF") do
      val put = world.request("PUT", "/bucket/k", "legal-hold", body = hold(status))
      assertEmpty(put, 200)
      assert(put._1.headers.get("x-amz-version-id").contains(id))
      val doc = document(world.request("GET", "/bucket/k", "legal-hold"), "LegalHold")
      assert(TestXml.children(doc) == Vector("Status" -> status))
    assert(world.lock("k") == ObjectLock(Some(ObjectRetention(Compliance, in(1))), Some(LegalHold.Off)))

  test("a bad retention or legal hold is refused, and changes nothing"):
    val world = LockWorld()
    world.put("k")
    val wrongMd5 = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(Array[Byte](1)))
    for (query, headers, body, error) <- Seq(
        ("retention", Nil, "", "MalformedXML"),
        ("retention", Nil, "<Retention/>", "MalformedXML"),
        ("retention", Nil, retention("governance", in(1).toString), "MalformedXML"),
        ("retention", Nil, retention("GOVERNANCE", "tomorrow"), "MalformedXML"),
        ("retention", Nil, retention(Governance, clock.instant()), "InvalidArgument"),
        ("retention", Nil, retention(Governance, in(-1)), "InvalidArgument"),
        ("retention", Nil, retention(Governance, in(1)).padTo(65537, ' '), "MalformedXML"),
        ("retention", Seq("Content-MD5" -> wrongMd5), retention(Governance, in(1)), "BadDigest"),
        ("retention&versionId=x", Nil, retention(Governance, in(1)), "InvalidArgument"),
        ("legal-hold", Nil, "", "MalformedXML"),
        ("legal-hold", Nil, hold("on"), "MalformedXML"),
        ("legal-hold&versionId=x", Nil, hold("ON"), "InvalidArgument")) do
      assert(refusal(world.request("PUT", "/bucket/k", query, headers, body)) == (400, Some(error)), (query, error))
    assert(world.lock("k") == ObjectLock.None)

  /** A valid PUT and a GET of either subresource */
  private def calls: Seq[(String, String, String)] = Seq(
    ("GET", "retention", ""), ("PUT", "retention", retention(Governance, in(1))),
    ("GET", "legal-hold", ""), ("PUT", "legal-hold", hold("ON")), ("PUT", "legal-hold", hold("OFF")))

  test("retention and legal hold in a bucket without Object Lock are InvalidRequest"):
    val world = LockWorld()
    for (method, query, body) <- calls do
      assert(refusal(world.request(method, "/plain/k", query, body = body)) == BadRequest, (method, query))

  test("a missing key, version or bucket, and a delete marker, answer as for the tags"):
    val world = LockWorld()
    val id = world.put("k")
    val marker = world.request("DELETE", "/bucket/k")._1.headers.get("x-amz-version-id").get
    for (method, query, body) <- calls do
      def ask(path: String, version: String = "") = world.request(method, path, query + version, body = body)
      assert(refusal(ask("/bucket/none")) == (404, Some("NoSuchKey")), (method, query))
      assert(refusal(ask("/none/k")) == (404, Some("NoSuchBucket")), (method, query))
      assert(refusal(ask("/bucket/k", s"&versionId=$NoVersion")) == (404, Some("NoSuchVersion")), (method, query))
      val under = ask("/bucket/k")
      assert(refusal(under) == (404, Some("NoSuchKey")) && marked(under) == (None, None), (method, query))
      assert(refusal(ask("/bucket/k", s"&versionId=$marker")) == (405, Some("MethodNotAllowed")), (method, query))
    assert(world.lock("k", Some(id)) == ObjectLock.None)

  test("a PUT of either checks the bucket and the object before it reads the body"):
    val world = LockWorld()
    world.put("k")
    world.grant(Permission.Read)
    for
      query <- Seq("retention", "legal-hold")
      (path, who, expected) <- Seq(
        ("/bucket/none", Creds, (404, Some("NoSuchKey"))), ("/none/k", Creds, (404, Some("NoSuchBucket"))),
        ("/plain/k", Creds, BadRequest), ("/bucket/k", Other, Denied))
    do
      val body = UnreadBody()
      assert(refusal(world.stream("PUT", path, query, Nil, body, Some(who))) == expected, (query, path))
      assert(body.reads == 0 && body.cancelled, (query, path))

  test("a Read grant sees retention and hold; a Write grant sets them and does not lift, bypass or see them"):
    val world = LockWorld()
    world.put("k", retaining(Governance, in(2)) :+ (Hold -> "OFF"))
    def ask(method: String, query: String, body: String = "", headers: Seq[(String, String)] = Nil) =
      world.request(method, "/bucket/k", query, headers, body, Some(Other))
    for query <- Seq("retention", "legal-hold") do assert(refusal(ask("GET", query)) == Denied, query)
    world.grant(Permission.Read)
    for query <- Seq("retention", "legal-hold") do assert(ask("GET", query)._1.status == 200, query)
    world.grant(Permission.Write)
    for query <- Seq("retention", "legal-hold") do assert(refusal(ask("GET", query)) == Denied, query)
    // Also when no hold is on
    assert(refusal(ask("PUT", "legal-hold", hold("OFF"))) == Denied)
    assertEmpty(ask("PUT", "legal-hold", hold("ON")), 200)
    assert(refusal(ask("PUT", "legal-hold", hold("OFF"))) == Denied)
    assertEmpty(ask("PUT", "retention", retention(Governance, in(3))), 200)
    assert(refusal(ask("PUT", "retention", retention(Governance, in(1)), Seq(Bypass))) == Denied)
    assert(world.lock("k") == ObjectLock(Some(ObjectRetention(Governance, in(3))), Some(LegalHold.On)))

  test("governance is shortened or made compliance only by the owner's bypass, compliance by nothing"):
    val world = LockWorld()
    world.put("k", retaining(Governance, in(3)))
    def put(mode: RetentionMode, until: Instant, headers: (String, String)*) =
      world.request("PUT", "/bucket/k", "retention", headers, retention(mode, until))
    for headers <- Seq(Nil, Seq(Bypass._1 -> "false"), Seq(Bypass._1 -> "yes")) do
      assert(refusal(put(Governance, in(2), headers*)) == Denied, headers)
    assert(refusal(put(Compliance, in(4))) == Denied)
    assertEmpty(put(Governance, in(2), Bypass), 200)
    assertEmpty(put(Compliance, in(1), Bypass), 200)
    assert(refusal(put(Compliance, in(1).minusSeconds(1), Bypass)) == Denied)
    assert(refusal(put(Governance, in(9), Bypass)) == Denied)
    assertEmpty(put(Compliance, in(2)), 200)

  // The headers of writes and reads

  /** The writes that take a lock, each to `/<bucket>/new`: a PUT, a copy and the start of an upload */
  private val Writes: Seq[(String, String, Seq[(String, String)])] = Seq(
    ("PUT", "", Nil), ("PUT", "", Seq("x-amz-copy-source" -> "/bucket/source")), ("POST", "uploads", Nil))

  test("a PUT, a copy and an upload give their object the lock their headers ask for, and a hold alone too"):
    for (headers, expected) <- Seq(
        retaining(Compliance, in(1)) -> ObjectLock(Some(ObjectRetention(Compliance, in(1)))),
        Seq(Hold -> "ON") -> ObjectLock(hold = Some(LegalHold.On)),
        (retaining(Governance, in(1)) :+ (Hold -> "OFF")) ->
          ObjectLock(Some(ObjectRetention(Governance, in(1))), Some(LegalHold.Off)),
        Nil -> ObjectLock.None) do
      val world = LockWorld()
      world.put("source", Seq(Hold -> "ON"))
      for (method, query, extra) <- Writes do
        val (r, body) = world.request(method, "/bucket/new", query, headers ++ extra,
          if method == "PUT" && extra.isEmpty then "x" else "")
        assert(r.status == 200, String(body, UTF_8))
        if query == "uploads" then
          val id = TestXml.child(TestXml.parse(body), "UploadId").get
          val etag = world.request("PUT", "/bucket/new", s"partNumber=1&uploadId=$id", body = "x")._1
            .headers.get("ETag").get
          val complete = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>" +
            s"<ETag>${etag.replace("\"", "")}</ETag></Part></CompleteMultipartUpload>"
          assert(world.request("POST", "/bucket/new", s"uploadId=$id", body = complete)._1.status == 200)
        assert(world.lock("new") == expected, (method, query, extra))

  test("bad lock headers are InvalidArgument, the body unread"):
    val world = LockWorld()
    world.put("source")
    val until = in(1).toString
    for
      headers <- Seq(
        Seq(Mode -> "GOVERNANCE"), Seq(Until -> until), Seq(Mode -> "GOVERNANCE", Until -> in(-1).toString),
        Seq(Mode -> "GOVERNANCE", Until -> clock.instant().toString), Seq(Mode -> "governance", Until -> until),
        Seq(Mode -> "", Until -> until), Seq(Mode -> "GOVERNANCE", Until -> "tomorrow"),
        Seq(Mode -> "GOVERNANCE", Mode -> "COMPLIANCE", Until -> until), Seq(Hold -> "on"), Seq(Hold -> ""),
        Seq(Hold -> "ON", Hold -> "OFF"))
      (method, query, extra) <- Writes
    do
      val body = UnreadBody()
      val sent = (headers ++ extra) :+ ("Content-Length" -> "5")
      assert(refusal(world.stream(method, "/bucket/new", query, sent, body, Some(Creds))) == BadArgument,
        (method, query, extra, headers))
      assert(body.reads == 0 && body.cancelled, headers)
    assert(world.request("HEAD", "/bucket/new")._1.status == 404)

  test("a write that asks for a lock in a bucket without Object Lock is InvalidRequest, the body unread"):
    val world = LockWorld()
    world.put("source")
    for headers <- Seq(retaining(Governance, in(1)), Seq(Hold -> "ON"), Seq(Hold -> "OFF")) do
      for (method, query, extra) <- Writes do
        val body = UnreadBody()
        val sent = (headers ++ extra) :+ ("Content-Length" -> "5")
        assert(refusal(world.stream(method, "/plain/new", query, sent, body, Some(Creds))) == BadRequest,
          (method, query, extra, headers))
        assert(body.reads == 0, headers)
    assert(world.request("HEAD", "/plain/new")._1.status == 404)

  test("a Write grant may lock what it writes, a hold OFF too; without it a write is AccessDenied"):
    val world = LockWorld()
    val headers = retaining(Compliance, in(1)) :+ (Hold -> "OFF")
    def put() = world.request("PUT", "/bucket/k", "", headers, "x", Some(Other))
    // Before it is told that the bucket has no Object Lock
    assert(refusal(world.request("PUT", "/plain/k", "", headers, "x", Some(Other))) == Denied)
    world.grant(Permission.Read)
    assert(refusal(put()) == Denied)
    world.grant(Permission.Write)
    assert(put()._1.status == 200)
    assert(world.lock("k") == ObjectLock(Some(ObjectRetention(Compliance, in(1))), Some(LegalHold.Off)))

  test("GET and HEAD show the lock to the owner and a Read grant, and not to a reader by ACL or policy"):
    val world = LockWorld()
    world.put("k", retaining(Governance, in(1)) ++ Seq(Hold -> "ON", "x-amz-acl" -> "public-read"))
    world.put("free", Seq("x-amz-acl" -> "public-read"))
    val expected = Seq(Mode -> "GOVERNANCE", Until -> shownDate(in(1)), Hold -> "ON")
    def seen(who: Option[Credentials]): Unit =
      for (method, query) <- Seq("GET" -> "", "HEAD" -> "", "GET" -> "partNumber=1", "HEAD" -> "partNumber=1") do
        assert(shown(world.request(method, "/bucket/k", query, who = who)) == expected, (method, query))
    def unseen(who: Option[Credentials]): Unit =
      for method <- Seq("GET", "HEAD") do
        val answer = world.request(method, "/bucket/k", who = who)
        assert(answer._1.status == 200 && shown(answer).isEmpty, method)
    seen(Some(Creds))
    assert(shown(world.request("HEAD", "/bucket/free")).isEmpty)
    unseen(None)
    unseen(Some(Other))
    // Write lets nobody read, so it is the ACL that does
    world.grant(Permission.Write)
    unseen(Some(Other))
    world.grant(Permission.Read)
    seen(Some(Other))
    world.setRules(PublicRules(read = Vector(KeyPattern("", prefix = true))))
    unseen(None)

  test("a retention and a hold are each shown without the other"):
    val world = LockWorld()
    world.put("retained", retaining(Compliance, in(1)))
    world.put("held", Seq(Hold -> "OFF"))
    assert(shown(world.request("GET", "/bucket/retained")) == Seq(Mode -> "COMPLIANCE", Until -> shownDate(in(1))))
    assert(shown(world.request("GET", "/bucket/held")) == Seq(Hold -> "OFF"))

  // Deletes

  private def remove(world: LockWorld, key: String, id: String, headers: (String, String)*): (Int, Option[String]) =
    refusal(world.request("DELETE", s"/bucket/$key", s"versionId=$id", headers))

  private val Removed = (204, None)

  test("a DELETE of a locked version is AccessDenied, but for the owner's bypass of governance"):
    val world = LockWorld()
    val governed = world.put("k", retaining(Governance, in(1)))
    val complied = world.put("k", retaining(Compliance, in(1)))
    val held = world.put("k", Seq(Hold -> "ON"))
    val both = world.put("k", retaining(Governance, in(1)) :+ (Hold -> "ON"))
    for id <- Seq(governed, complied, held, both) do assert(remove(world, "k", id) == Denied)
    for id <- Seq(complied, held, both) do assert(remove(world, "k", id, Bypass) == Denied)
    assert(remove(world, "k", governed, Bypass) == Removed)
    // Versions are the owner's alone to destroy
    world.grant(Permission.values*)
    val again = world.put("k", retaining(Governance, in(1)))
    val byOther = world.request("DELETE", "/bucket/k", s"versionId=$again", Seq(Bypass), who = Some(Other))
    assert(refusal(byOther) == Denied)
    assert(world.request("HEAD", "/bucket/k", s"versionId=$again")._1.status == 200)

  test("a plain DELETE puts its marker over a locked version, from a Write grantee who sends the bypass too"):
    val world = LockWorld()
    val id = world.put("k", retaining(Compliance, in(1)) :+ (Hold -> "ON"))
    world.grant(Permission.Write)
    val deleted = world.request("DELETE", "/bucket/k", headers = Seq(Bypass), who = Some(Other))
    assertEmpty(deleted, 204)
    val (Some("true"), Some(marker)) = marked(deleted): @unchecked
    assert(remove(world, "k", marker) == Removed)
    assert(world.lock("k") == ObjectLock(Some(ObjectRetention(Compliance, in(1))), Some(LegalHold.On)))
    assert(world.request("HEAD", "/bucket/k")._1.headers.get("x-amz-version-id").contains(id))

  test("a false condition of a DELETE is 412 before the lock is judged, and a true one AccessDenied"):
    val world = LockWorld()
    val id = world.put("k", Seq(Hold -> "ON"))
    assert(remove(world, "k", id, "If-Match" -> "\"no\"") == (412, Some("PreconditionFailed")))
    assert(remove(world, "k", id, "If-Match" -> "*") == Denied)

  test("DeleteObjects answers AccessDenied for each locked version, and deletes the others"):
    val world = LockWorld()
    val governed = world.put("a", retaining(Governance, in(1)))
    val held = world.put("b", Seq(Hold -> "ON"))
    val free = world.put("c")
    val mentions = Seq("a" -> governed, "b" -> held, "c" -> free)
    val xml = mentions.map((k, id) => s"<Object><Key>$k</Key><VersionId>$id</VersionId></Object>")
      .mkString("<Delete>", "", "</Delete>")
    val md5 = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(xml.getBytes(UTF_8)))
    /** The keys deleted, and those refused with their errors */
    def delete(headers: (String, String)*): (Seq[String], Seq[(String, String)]) =
      val (r, body) = world.request("POST", "/bucket", "delete", headers :+ ("Content-MD5" -> md5), xml)
      assert(r.status == 200)
      def entries(name: String) =
        val nodes = TestXml.parse(body).getElementsByTagNameNS("*", name)
        (0 until nodes.getLength).map(nodes.item(_).asInstanceOf[Element])
      (entries("Deleted").map(TestXml.child(_, "Key").get),
        entries("Error").map(e => TestXml.child(e, "Key").get -> TestXml.child(e, "Code").get))
    assert(delete() == (Seq("c"), Seq("a" -> "AccessDenied", "b" -> "AccessDenied")))
    assert(delete(Bypass) == (Seq("a", "c"), Seq("b" -> "AccessDenied")))

  // A backend without Object Lock

  /** It has the trait's defaults. */
  private class WithoutLocks(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getObjectLockConfiguration as _, putObjectLockConfiguration as _, putObjectRetention as _,
      putObjectLegalHold as _, *}

  test("a backend without the calls has no configuration, after its check, and takes nothing"):
    val world = LockWorld(WithoutLocks(_))
    world.put("k")
    assert(refusal(world.request("GET", "/bucket", "object-lock")) ==
      (404, Some("ObjectLockConfigurationNotFoundError")))
    assert(refusal(world.request("GET", "/bucket", "object-lock", who = Some(Other))) == Denied)
    assert(refusal(world.request("GET", "/none", "object-lock")) == (404, Some("NoSuchBucket")))
    val unserved = (501, Some("NotImplemented"))
    assert(refusal(world.request("PUT", "/bucket", "object-lock", body = configuration())) == unserved)
    assert(refusal(world.request("PUT", "/bucket/k", "retention", body = retention(Governance, in(1)))) == unserved)
    assert(refusal(world.request("PUT", "/bucket/k", "legal-hold", body = hold("ON"))) == unserved)
