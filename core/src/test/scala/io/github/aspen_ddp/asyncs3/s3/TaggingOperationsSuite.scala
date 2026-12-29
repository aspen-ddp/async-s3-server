package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.{Clock, Instant, ZoneId, ZoneOffset}
import java.util.Base64
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Await
import scala.concurrent.duration.*

/** GetObjectTagging, PutObjectTagging and DeleteObjectTagging. */
class TaggingOperationsSuite extends ObjectAclTesting:

  private type Answer = (HttpResponse, Array[Byte])

  private def document(tags: (String, String)*): String =
    tags.map((k, v) => s"<Tag><Key>$k</Key><Value>$v</Value></Tag>")
      .mkString("<Tagging><TagSet>", "", "</TagSet></Tagging>")

  /** The tags of a GetObjectTagging's answer, in its order. */
  private def shown(answer: Answer): Vector[(String, String)] =
    assert(answer._1.status == 200, String(answer._2, UTF_8))
    assert(answer._1.headers.get("Content-Type").contains("application/xml"))
    val doc = TestXml.parse(answer._2)
    assert(doc.getLocalName == "Tagging" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(TestXml.children(doc).map(_._1) == Vector("TagSet"))
    def texts(name: String) =
      val nodes = doc.getElementsByTagNameNS("*", name)
      (0 until nodes.getLength).map(nodes.item(_).getTextContent).toVector
    texts("Key").zip(texts("Value"))

  private def assertEmpty(answer: Answer, status: Int): Unit =
    assert(answer._1.status == status && answer._2.isEmpty, String(answer._2, UTF_8))

  private def get(world: BucketWorld, key: String = "k", who: Option[Credentials] = Some(Creds)): Answer =
    world.request("GET", s"/bucket/$key", "tagging", who = who)

  private def put(world: BucketWorld, tags: (String, String)*): Answer =
    world.request("PUT", "/bucket/k", "tagging", body = document(tags*))

  private def delete(world: BucketWorld): Answer = world.request("DELETE", "/bucket/k", "tagging")

  /** `AclWorld` with a private object `k`. */
  private def worldOfK(): AclWorld =
    val world = AclWorld()
    assert(world.request("PUT", "/bucket/k", body = "at k")._1.status == 200)
    world

  test("tags are put, shown sorted, replaced and removed"):
    val world = worldOfK()
    assert(shown(get(world)).isEmpty)
    assertEmpty(put(world, "b" -> "2", "é" -> " x ", "a" -> ""), 200)
    assert(shown(get(world)) == Vector("a" -> "", "b" -> "2", "é" -> " x "))
    assertEmpty(put(world, "c" -> "3"), 200)
    assert(shown(get(world)) == Vector("c" -> "3"))
    assertEmpty(put(world), 200)
    assert(shown(get(world)).isEmpty)
    put(world, "d" -> "4")
    for _ <- 1 to 2 do
      assertEmpty(delete(world), 204)
      assert(shown(get(world)).isEmpty)

  test("a change of the tags leaves everything else of the object"):
    val ticks = AtomicLong()
    val moving = new Clock:
      def getZone: ZoneId = ZoneOffset.UTC
      override def withZone(zone: ZoneId): Clock = this
      def instant(): Instant = clock.instant().plusSeconds(ticks.incrementAndGet())
    val backend = InMemoryBackend(moving)
    val handler = S3Handler(S3Config(), provider, backend, clock)
    def ask(method: String, query: String, body: String, headers: (String, String)*): Unit =
      val (r, answer) = send(handler, signed(method, "/bucket/k", query, body = ByteStream(body.getBytes(UTF_8)),
        headers = Headers((headers :+ ("Content-Length" -> body.length.toString))*)))
      assert(r.status / 100 == 2, String(answer, UTF_8))
    def stored(): (ObjectInfo, String) =
      val data = Await.result(backend.getObject(GetObjectRequest(Authorize.Always, "bucket", "k")), 5.seconds)
      (data.info, String(Await.result(ByteStream.readAll(data.body, 100), 5.seconds), UTF_8))
    Await.result(backend.createBucket(CreateBucketRequest("bucket", Creds.account, ObjectOwnership.ObjectWriter)),
      5.seconds)
    ask("PUT", "", "at k", "Content-Type" -> "text/plain", "x-amz-meta-a" -> "1",
      "x-amz-acl" -> "bucket-owner-full-control")
    val (info, text) = stored()
    ask("PUT", "tagging", document("a" -> "1"))
    assert(stored() == (info.copy(tags = ObjectTags.stored(Seq("a" -> "1"))), text))
    ask("DELETE", "tagging", "")
    assert(stored() == (info, text))

  test("each call on a missing key or bucket is its error, and creates nothing"):
    val world = worldOfK()
    for
      (path, error) <- Seq("/bucket/none" -> "NoSuchKey", "/none/k" -> "NoSuchBucket")
      (method, body) <- Seq("GET" -> "", "PUT" -> document("a" -> "1"), "DELETE" -> "")
    do
      assert(refusal(world.request(method, path, "tagging", body = body)) == (404, Some(error)), s"$method $path")
    assert(world.info("bucket", "none").isEmpty)

  test("no call deletes or writes the object, whatever else it carries; other methods are NotImplemented"):
    val world = worldOfK()
    val before = world.info("bucket", "k")
    val copy = Seq("x-amz-copy-source" -> "/bucket/public")
    assertEmpty(world.request("PUT", "/bucket/k", "tagging", copy, document()), 200)
    assertEmpty(world.request("PUT", "/bucket/k", "tagging&partNumber=1&uploadId=u", body = document()), 200)
    assertEmpty(world.request("DELETE", "/bucket/k", "tagging&uploadId=u"), 204)
    assert(world.request("HEAD", "/bucket/k", "tagging")._1.status == 501)
    assert(refusal(world.request("POST", "/bucket/k", "tagging")) == (501, Some("NotImplemented")))
    assert(world.info("bucket", "k") == before)

  test("a bad request is refused, and changes nothing"):
    val world = worldOfK()
    put(world, "kept" -> "1")
    val good = document("a" -> "1")
    val wrongMd5 = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest("other".getBytes(UTF_8)))
    def padded(size: Int) = document("a" -> "1").padTo(size, ' ')
    for (query, headers, body, error) <- Seq(
        ("tagging", Nil, "", "MalformedXML"),
        ("tagging", Nil, "<Tagging/>", "MalformedXML"),
        ("tagging", Nil, padded(65537), "MalformedXML"),
        ("tagging", Nil, document("a" -> "1", "a" -> "2"), "InvalidTag"),
        ("tagging", Seq("Content-MD5" -> wrongMd5), good, "BadDigest"),
        ("tagging&versionId=x", Nil, good, "InvalidArgument")) do
      assert(refusal(world.request("PUT", "/bucket/k", query, headers, body)) == (400, Some(error)), error)
    for method <- Seq("GET", "DELETE") do
      assert(refusal(world.request(method, "/bucket/k", "tagging&versionId=x")) == (400, Some("InvalidArgument")))
    assert(shown(get(world)) == Vector("kept" -> "1"))
    assertEmpty(world.request("PUT", "/bucket/k", "tagging&versionId=null", body = padded(65536)), 200)
    assert(shown(get(world)) == Vector("a" -> "1"))

  test("a body over the limit whose length is not told is MalformedXML"):
    val world = worldOfK()
    val body = ByteStream(document("a" -> "1").padTo(65537, ' ').getBytes(UTF_8))
    assert(refusal(world.stream("PUT", "/bucket/k", "tagging", Nil, body, Some(Creds))) == (400, Some("MalformedXML")))
    assert(shown(get(world)).isEmpty)

  test("condition headers are ignored"):
    val world = worldOfK()
    val conditions = Seq("If-Match" -> "\"no\"", "If-Unmodified-Since" -> "Sun, 06 Dec 2020 08:09:10 GMT")
    assertEmpty(world.request("PUT", "/bucket/k", "tagging", conditions, document("a" -> "1")), 200)
    assert(world.request("GET", "/bucket/k", "tagging", conditions)._1.status == 200)
    assertEmpty(world.request("DELETE", "/bucket/k", "tagging", conditions), 204)

  test("without the right a caller is refused, whether the key exists or not, the body unread"):
    val world = worldOfK()
    put(world, "a" -> "1")
    for who <- Seq(Some(Other), None); key <- Seq("k", "public", "none") do
      for method <- Seq("GET", "PUT", "DELETE") do
        val body = UnreadBody()
        val answer = world.stream(method, s"/bucket/$key", "tagging", Seq("Content-Length" -> "5"), body, who)
        assert(refusal(answer) == (403, Some("AccessDenied")), s"$method $key by $who")
        assert(body.reads == 0 && body.cancelled, s"$method $key by $who")
    assert(shown(get(world)) == Vector("a" -> "1"))

  test("a write grant alone sets and removes tags and does not read them, a read grant the reverse"):
    val world = worldOfK()
    val denied = (403, Some("AccessDenied"))
    val missing = (404, Some("NoSuchKey"))
    def ask(method: String, key: String) =
      world.request(method, s"/bucket/$key", "tagging", body = if method == "PUT" then document("a" -> "1") else "",
        who = Some(Other))
    world.grant(Permission.Write)
    assertEmpty(ask("PUT", "k"), 200)
    assertEmpty(ask("DELETE", "k"), 204)
    for method <- Seq("PUT", "DELETE") do assert(refusal(ask(method, "none")) == missing, method)
    for key <- Seq("k", "none") do assert(refusal(ask("GET", key)) == denied, key)
    put(world, "b" -> "2")
    world.grant(Permission.Read)
    assert(shown(ask("GET", "k")) == Vector("b" -> "2"))
    assert(refusal(ask("GET", "none")) == missing)
    for method <- Seq("PUT", "DELETE"); key <- Seq("k", "none") do
      assert(refusal(ask(method, key)) == denied, s"$method $key")
    assert(shown(get(world)) == Vector("b" -> "2"))

  test("a right lost once the object was read changes nothing"):
    /** Takes every grant on `bucket` back once an object's info has been read. */
    class Revoking(inner: InMemoryBackend) extends StorageBackend:
      export inner.{headObject as _, *}
      def headObject(request: HeadObjectRequest) =
        for
          info <- inner.headObject(request)
          _ <- inner.setGrants("bucket", Map.empty)
        yield info
      // An export leaves a method that has a default as it is.
      override def putObjectTags(request: PutObjectTagsRequest) = inner.putObjectTags(request)
    val world = AclWorld(Revoking(_))
    assertEmpty(world.request("PUT", "/bucket/private", "tagging", body = document("a" -> "1")), 200)
    world.grant(Permission.Write)
    val answer = world.request("PUT", "/bucket/private", "tagging", body = document("b" -> "2"), who = Some(Other))
    assert(refusal(answer) == (403, Some("AccessDenied")))
    assert(world.info("bucket", "private").map(_.tags) == Some(ObjectTags.stored(Seq("a" -> "1"))))

  test("a policy gives reading tags, to anyone; a missing key is hidden from who may not list it"):
    val world = worldOfK()
    put(world, "a" -> "1")
    val readers = Seq(Some(Other), None)
    val tags = PublicRules(readTags = Vector(KeyPattern("", prefix = true)))
    for who <- readers do
      // `public` is read by its ACL, which gives no more than that.
      for key <- Seq("k", "public") do assert(get(world, key, who)._1.status == 403, s"$key by $who")
    world.setRules(tags)
    for who <- readers do
      assert(shown(get(world, "k", who)) == Vector("a" -> "1"), who)
      assert(refusal(get(world, "none", who)) == (403, Some("AccessDenied")), who)
      for method <- Seq("PUT", "DELETE") do
        assert(world.request(method, "/bucket/k", "tagging", body = document(), who = who)._1.status == 403, who)
      // It gives nothing else of the object.
      assert(world.request("GET", "/bucket/k", who = who)._1.status == 403, who)
    world.setRules(tags.copy(listAll = true))
    for who <- readers do assert(refusal(get(world, "none", who)) == (404, Some("NoSuchKey")), who)
    assert(shown(get(world)) == Vector("a" -> "1"))


  test("the tags of a version are changed and read by its id, and every call answers the id"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    val second = world.put("k", "two").get
    for (query, id) <- Seq((s"tagging&versionId=$first", first), ("tagging", second)) do
      val put = world.request("PUT", "/bucket/k", query, body = document("v" -> id))
      assert(put._1.status == 200 && put._1.headers.get("x-amz-version-id").contains(id), query)
      val got = world.request("GET", "/bucket/k", query)
      assert(shown(got) == Vector("v" -> id) && got._1.headers.get("x-amz-version-id").contains(id), query)
    val deleted = world.request("DELETE", "/bucket/k", s"tagging&versionId=$first")
    assert(deleted._1.status == 204 && deleted._1.headers.get("x-amz-version-id").contains(first))
    assert(shown(world.request("GET", "/bucket/k", "tagging")) == Vector("v" -> second))
    val never = VersionedWorld(Nil)
    never.put("k", "one")
    assert(!never.request("PUT", "/bucket/k", "tagging", body = document())._1.headers.contains("x-amz-version-id"))
    assert(!never.request("GET", "/bucket/k", "tagging")._1.headers.contains("x-amz-version-id"))

  test("the tags of a missing version and of a marker"):
    val world = VersionedWorld()
    world.put("k", "one")
    val marker = world.remove("k").get
    for method <- Seq("GET", "PUT", "DELETE") do
      for (query, status, error) <- Seq((s"tagging&versionId=$NoVersion", 404, "NoSuchVersion"),
          (s"tagging&versionId=$marker", 405, "MethodNotAllowed"), ("tagging", 404, "NoSuchKey"),
          ("tagging&versionId=", 400, "InvalidArgument")) do
        val answer = world.request(method, "/bucket/k", query, body = if method == "PUT" then document() else "")
        assert(refusal(answer) == (status, Some(error)) && marked(answer) == (None, None), s"$method $query")

  test("a Write grant changes a version's tags and is told of no missing version and of no marker"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    val marker = world.remove("k").get
    world.grant(Permission.Write)
    for (method, status) <- Seq("PUT" -> 200, "DELETE" -> 204) do
      def call(query: String) =
        world.request(method, "/bucket/k", query, body = if method == "PUT" then document() else "", who = Some(Other))
      assert(call(s"tagging&versionId=$first")._1.status == status, method)
      for id <- Seq(NoVersion, marker) do
        val answer = call(s"tagging&versionId=$id")
        assert(refusal(answer) == (403, Some("AccessDenied")) && marked(answer) == (None, None), s"$method $id")
      val current = call("tagging")
      assert(refusal(current) == (404, Some("NoSuchKey")) && marked(current) == (None, None), method)
