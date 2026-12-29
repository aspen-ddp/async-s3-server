package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.SigV4
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketVersioning, CreateBucketRequest, InMemoryBackend,
  KeyPattern, ListedVersion, ListObjectVersionsRequest, ListObjectVersionsResult, ObjectOwnership, Permission,
  PublicRules, PutBucketVersioningRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import org.w3c.dom.Element
import scala.concurrent.{Await, Future}
import scala.concurrent.duration.*

class ListOperationsSuite extends AnyFunSuite with ObjectAclTesting:

  private val XEtag = "\"9dd4e461268c8034f5c8564e155c67a6\""

  private def handler(): S3Handler =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    new S3Handler(S3Config(), provider, backend, clock)

  /** PUTs `x` at `/bkt1/<rawKey>` (the key as it appears in the path, percent-encoded). */
  private def put(h: S3Handler, rawKey: String, headers: Headers = Headers.empty): Unit =
    val body = "x".getBytes(UTF_8)
    val (r, b) = send(h, signed("PUT", s"/bkt1/$rawKey", payload = SigV4.sha256Hex(body), body = ByteStream(body),
      headers = headers.add("Content-Length", "1")))
    assert(r.status == 200, new String(b, UTF_8))

  private def raw(h: S3Handler, query: String, bucket: String = "bkt1"): (Int, Array[Byte]) =
    val (r, body) = run(h, "GET", s"/$bucket", query)
    (r.status, body)

  private def list(h: S3Handler, query: String = "", bucket: String = "bkt1"): (Int, Element) =
    val (status, body) = raw(h, query, bucket)
    (status, TestXml.parse(body))

  private def elements(e: Element, name: String): Vector[Element] =
    val nodes = e.getChildNodes
    (0 until nodes.getLength).map(nodes.item).collect { case c: Element if c.getLocalName == name => c }.toVector

  private def keysOf(doc: Element): Vector[String] = elements(doc, "Contents").flatMap(TestXml.child(_, "Key"))

  private def prefixesOf(doc: Element): Vector[String] =
    elements(doc, "CommonPrefixes").flatMap(TestXml.child(_, "Prefix"))

  private def field(doc: Element, name: String): Option[String] = TestXml.child(doc, name)

  test("ListObjects V1 answers ListBucketResult with Contents and the request echoed"):
    val h = handler()
    put(h, "bar"); put(h, "baz")
    val (r, body) = run(h, "GET", "/bkt1")
    assert(r.status == 200 && r.headers.get("Content-Type").contains("application/xml"))
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "ListBucketResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(field(doc, "Name").contains("bkt1") && field(doc, "Prefix").contains("") && field(doc, "Marker").contains(""))
    assert(field(doc, "MaxKeys").contains("1000") && field(doc, "IsTruncated").contains("false"))
    assert(Seq("Delimiter", "NextMarker", "EncodingType", "KeyCount").forall(field(doc, _).isEmpty))
    assert(keysOf(doc) == Vector("bar", "baz"))
    val c = elements(doc, "Contents").head
    assert(TestXml.child(c, "LastModified").contains("2026-12-06T08:09:10.000Z"))
    assert(TestXml.child(c, "ETag").contains(XEtag) && TestXml.child(c, "Size").contains("1"))
    assert(TestXml.child(c, "StorageClass").contains("STANDARD"))
    assert(TestXml.child(c, "ChecksumAlgorithm").contains("CRC64NVME")) // S3's default checksum
    val owner = elements(c, "Owner").head
    assert(TestXml.child(owner, "ID").contains(Creds.account.toString))
    assert(TestXml.child(owner, "DisplayName").contains(Creds.account.toString))

  test("V1 pages with delimiter, prefix, marker and NextMarker"):
    val h = handler()
    Seq("asdf", "boo/bar", "boo/baz/xyzzy", "cquux/thud", "cquux/bla").foreach(put(h, _))
    val (_, p1) = list(h, "delimiter=/&max-keys=1")
    assert(keysOf(p1) == Vector("asdf") && field(p1, "IsTruncated").contains("true"))
    assert(field(p1, "NextMarker").contains("asdf") && field(p1, "Delimiter").contains("/"))
    val (_, p2) = list(h, "delimiter=/&max-keys=1&marker=asdf")
    assert(prefixesOf(p2) == Vector("boo/") && field(p2, "NextMarker").contains("boo/"))
    assert(field(p2, "Marker").contains("asdf"))
    val (_, p3) = list(h, "delimiter=/&max-keys=1&marker=boo/")
    assert(prefixesOf(p3) == Vector("cquux/") && field(p3, "IsTruncated").contains("false"))
    assert(field(p3, "NextMarker").isEmpty)
    val (_, p4) = list(h, "max-keys=2&prefix=boo/")
    assert(keysOf(p4) == Vector("boo/bar", "boo/baz/xyzzy") && field(p4, "Prefix").contains("boo/"))
    val (_, p5) = list(h, "max-keys=2")
    assert(keysOf(p5) == Vector("asdf", "boo/bar") && field(p5, "NextMarker").contains("boo/bar"))

  test("V2 pages with continuation tokens and counts keys and prefixes"):
    val h = handler()
    Seq("asdf", "boo/bar", "boo/baz/xyzzy", "cquux/thud", "cquux/bla").foreach(put(h, _))
    val (_, whole) = list(h, "list-type=2&delimiter=/")
    assert(field(whole, "KeyCount").contains("3"))
    val (_, p1) = list(h, "list-type=2&delimiter=/&max-keys=1")
    assert(keysOf(p1) == Vector("asdf") && field(p1, "KeyCount").contains("1"))
    assert(field(p1, "ContinuationToken").isEmpty && field(p1, "Marker").isEmpty)
    assert(elements(elements(p1, "Contents").head, "Owner").isEmpty)
    var token = field(p1, "NextContinuationToken")
    assert(token.isDefined)
    var keys = keysOf(p1)
    var prefixes = prefixesOf(p1)
    while token.isDefined do
      val (_, p) = list(h, s"list-type=2&delimiter=/&max-keys=1&continuation-token=${token.get}")
      assert(field(p, "ContinuationToken") == token)
      keys ++= keysOf(p); prefixes ++= prefixesOf(p)
      token = field(p, "NextContinuationToken")
      assert(token.isDefined == field(p, "IsTruncated").contains("true"))
    assert(keys == keysOf(whole) && prefixes == prefixesOf(whole) && prefixes == Vector("boo/", "cquux/"))
    val (_, owned) = list(h, "list-type=2&fetch-owner=true")
    val ownedBy = elements(elements(owned, "Contents").head, "Owner").head
    assert(TestXml.child(ownedBy, "ID").contains(Creds.account.toString))

  test("V2 start-after is echoed, and a continuation token replaces it"):
    val h = handler()
    Seq("bar", "baz", "foo", "quxx").foreach(put(h, _))
    val (_, p1) = list(h, "list-type=2&start-after=bar&max-keys=1")
    assert(keysOf(p1) == Vector("baz") && field(p1, "StartAfter").contains("bar"))
    val t = field(p1, "NextContinuationToken").get
    val (_, p2) = list(h, s"list-type=2&start-after=bar&continuation-token=$t")
    assert(keysOf(p2) == Vector("foo", "quxx") && field(p2, "StartAfter").contains("bar"))
    assert(field(p2, "ContinuationToken").contains(t) && field(p2, "IsTruncated").contains("false"))
    val (_, p3) = list(h, "list-type=2&continuation-token=")
    assert(keysOf(p3) == Vector("bar", "baz", "foo", "quxx") && field(p3, "ContinuationToken").contains(""))

  test("bad listing parameters are 400 InvalidArgument"):
    val h = handler()
    val cases = Seq(
      "max-keys=blah" -> "max-keys", "max-keys=-1" -> "max-keys", "max-keys=99999999999" -> "max-keys",
      "encoding-type=foo" -> "encoding-type", "list-type=2&max-keys=x" -> "max-keys",
      "list-type=2&continuation-token=!!!" -> "continuation-token",
      "list-type=2&continuation-token=_w" -> "continuation-token")
    for (query, argument) <- cases do
      val (status, doc) = list(h, query)
      assert(status == 400 && field(doc, "Code").contains("InvalidArgument"), query)
      assert(field(doc, "ArgumentName").contains(argument), query)

  test("allow-unordered=true with a delimiter is InvalidArgument, as rgw answers; without one it lists as usual"):
    val h = handler()
    put(h, "a/1"); put(h, "b")
    for query <- Seq("allow-unordered=true&delimiter=/", "allow-unordered=TRUE&delimiter=/",
        "list-type=2&allow-unordered=true&delimiter=/") do
      val (status, doc) = list(h, query)
      assert(status == 400 && field(doc, "Code").contains("InvalidArgument"), query)
      assert(field(doc, "ArgumentName").contains("allow-unordered"), query)
    for query <- Seq("allow-unordered=true", "allow-unordered=true&delimiter=", "allow-unordered=false&delimiter=/",
        "allow-unordered=yes&delimiter=/", "list-type=2&allow-unordered=true") do
      val (status, doc) = list(h, query)
      assert(status == 200, query)
      assert(keysOf(doc).nonEmpty, query)

  test("max-keys over 1000 is clamped, 0 lists nothing, empty is the default"):
    val h = handler()
    put(h, "a")
    assert(field(list(h, "max-keys=5000")._2, "MaxKeys").contains("1000"))
    val (_, zero) = list(h, "max-keys=0")
    assert(keysOf(zero).isEmpty && field(zero, "IsTruncated").contains("false") && field(zero, "MaxKeys").contains("0"))
    val (_, empty) = list(h, "max-keys=")
    assert(field(empty, "MaxKeys").contains("1000") && keysOf(empty) == Vector("a"))

  test("encoding-type=url percent-encodes keys, prefixes (V2's own too, not V1's), delimiter and markers"):
    val h = handler()
    Seq("foo%2B1/bar", "foo/bar/xyzzy", "quux%20ab/thud", "asdf%2Bb", "%C3%A9").foreach(put(h, _))
    for v2 <- Seq("", "list-type=2&") do
      val (_, doc) = list(h, s"${v2}delimiter=/&encoding-type=url")
      assert(field(doc, "EncodingType").contains("url"))
      assert(keysOf(doc) == Vector("asdf%2Bb", "%C3%A9"))
      assert(prefixesOf(doc) == Vector("foo%2B1/", "foo/", "quux%20ab/"))
    val (_, v1) = list(h, "prefix=a%20b&marker=x%2By&delimiter=%2B&encoding-type=url")
    // V1's own Prefix is sent as given, as rgw does and botocore expects (it decodes Prefix only in V2).
    assert(field(v1, "Prefix").contains("a b") && field(v1, "Marker").contains("x%2By"))
    val (_, v2p) = list(h, "list-type=2&prefix=a%20b&encoding-type=url")
    assert(field(v2p, "Prefix").contains("a%20b"))
    assert(field(v1, "Delimiter").contains("%2B"))
    val (_, v1n) = list(h, "max-keys=1&encoding-type=url")
    assert(field(v1n, "NextMarker").contains("asdf%2Bb"))
    val (_, v2) = list(h, "list-type=2&start-after=%C3%A9&encoding-type=URL")
    assert(field(v2, "StartAfter").contains("%C3%A9") && field(v2, "EncodingType").contains("url"))

  test("a key with a control character is a character reference, or %XX with encoding-type=url"):
    val h = handler()
    put(h, "a%01b"); put(h, "c")
    val (_, body) = raw(h, "list-type=2&max-keys=1")
    val text = new String(body, UTF_8)
    assert(text.contains("<Key>a&#x1;b</Key>"))
    val token = "<NextContinuationToken>([^<]*)</NextContinuationToken>".r.findFirstMatchIn(text).get.group(1)
    val (_, next) = list(h, s"list-type=2&continuation-token=$token")
    assert(keysOf(next) == Vector("c"))
    val (_, encoded) = list(h, "list-type=2&encoding-type=url")
    assert(keysOf(encoded) == Vector("a%01b", "c"))

  test("objects list their ChecksumAlgorithm and ChecksumType: the one sent, or S3's default CRC64NVME"):
    val h = handler()
    val d = ChecksumAlgorithm.CRC32.newDigest()
    d.update(ByteBuffer.wrap("x".getBytes(UTF_8)))
    put(h, "k", Headers("x-amz-checksum-crc32" -> ChecksumAlgorithm.CRC32.encode(d.result())))
    put(h, "plain")
    val (_, doc) = list(h, "list-type=2")
    val Vector(k, plain) = elements(doc, "Contents")
    assert(TestXml.child(k, "ChecksumAlgorithm").contains("CRC32") && TestXml.child(k, "ChecksumType").contains("FULL_OBJECT"))
    assert(TestXml.child(plain, "ChecksumAlgorithm").contains("CRC64NVME"))
    assert(TestXml.child(plain, "ChecksumType").contains("FULL_OBJECT"))

  test("listing a missing bucket is 404 NoSuchBucket; an empty delimiter is no delimiter"):
    val h = handler()
    for q <- Seq("", "list-type=2") do
      val (status, doc) = list(h, q, bucket = "nobucket")
      assert(status == 404 && field(doc, "Code").contains("NoSuchBucket"))
    put(h, "a/b")
    val (_, doc) = list(h, "delimiter=")
    assert(field(doc, "Delimiter").isEmpty && keysOf(doc) == Vector("a/b") && prefixesOf(doc).isEmpty)

  test("a listing is judged by the prefix sent: none is not the empty one, and HeadBucket has none"):
    val inner = InMemoryBackend(clock)
    Await.result(inner.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    /** The statuses of both listings with `query`. */
    def listings(rules: PublicRules, query: String): Seq[Int] =
      val h = S3Handler(S3Config(), provider, JudgedBackend(inner, JudgedBackend.public(rules)), clock)
      Seq(raw(h, query)._1, raw(h, s"list-type=2&$query")._1)
    def headBucket(rules: PublicRules): Int =
      val h = S3Handler(S3Config(), provider, JudgedBackend(inner, JudgedBackend.public(rules)), clock)
      run(h, "HEAD", "/bkt1")._1.status
    val any = PublicRules(listPrefixes = Vector(KeyPattern("", prefix = true)))
    val photos = PublicRules(listPrefixes = Vector(KeyPattern("photos/", prefix = true)))
    val all = PublicRules(listAll = true)
    for (rules, query, status) <- Seq(
        (any, "", 403), (any, "prefix=", 200), (any, "prefix", 200), (any, "prefix=a%20b", 200),
        (photos, "", 403), (photos, "prefix=", 403), (photos, "prefix=photo", 403),
        (photos, "prefix=photos%2F2026", 200),
        (all, "", 200), (all, "prefix=x", 200)) do
      assert(listings(rules, query) == Seq(status, status), (rules, query))
    assert(headBucket(any) == 403 && headBucket(photos) == 403 && headBucket(all) == 200)

  /** `inner`, but that its delete markers are `Other`'s, so that the owner shown of a marker tells what made it */
  private class MarkersOfOther(inner: InMemoryBackend) extends StorageBackend:
    export inner.*

    override def listObjectVersions(request: ListObjectVersionsRequest): Future[ListObjectVersionsResult] =
      inner.listObjectVersions(request).map: r =>
        r.copy(versions = r.versions.map:
          case marker: ListedVersion.Marker => marker.copy(owner = Other.account)
          case version => version)

  test("every listing shows each owner by the bucket's Object Ownership as it is now"):
    val world = AclWorld(MarkersOfOther(_))
    world.grant(Permission.Write)
    for (key, headers) <- Seq("full" -> FullControl, "plain" -> Nil) do
      assert(world.request("PUT", s"/bucket/$key", headers = headers, who = Some(Other))._1.status == 200)
    Await.result(world.backend.putBucketVersioning(
      PutBucketVersioningRequest(Authorize.Always, "bucket", BucketVersioning.Enabled)), 5.seconds)
    assert(world.request("DELETE", "/bucket/zz")._1.status == 204)
    val queries = Seq("" -> "Contents", "list-type=2&fetch-owner=true" -> "Contents", "versions" -> "Version")
    for (ownership, full, plain) <- ShownOwners; (query, element) <- queries do
      world.own(ownership)
      val (r, body) = world.request("GET", "/bucket", query)
      assert(r.status == 200)
      def owners(name: String) = elements(TestXml.parse(body), name).map: e =>
        val owner = elements(e, "Owner").head
        assert(TestXml.child(owner, "DisplayName") == TestXml.child(owner, "ID"))
        TestXml.child(e, "Key").get -> TestXml.child(owner, "ID").get
      val shown = owners(element)
      val expected = Map("full" -> full, "plain" -> plain).withDefaultValue(Creds.account)
      assert(shown.map(_._1) == Vector("accounts", "full", "plain", "private", "public"))
      assert(shown.forall((key, owner) => owner == expected(key).toString), (ownership, query))
      if query == "versions" then
        // The marker has no ACL that could give it to the bucket's owner: as what its writer wrote plainly
        val ofMarker = if ownership.contains(ObjectOwnership.BucketOwnerEnforced) then Creds else Other
        assert(owners("DeleteMarker") == Vector("zz" -> ofMarker.account.toString), ownership)

  private val Me = Creds.account.toString

  /** `bkt1` with versioning on: `a` written twice, deleted and written again, and `b` written once */
  private def versioned(): (InMemoryBackend, S3Handler) =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("bkt1", Creds.account)), 5.seconds)
    Await.result(backend.putBucketVersioning(
      PutBucketVersioningRequest(Authorize.Always, "bkt1", BucketVersioning.Enabled)), 5.seconds)
    val h = new S3Handler(S3Config(), provider, backend, clock)
    put(h, "a"); put(h, "a")
    assert(run(h, "DELETE", "/bkt1/a")._1.status == 204)
    put(h, "a"); put(h, "b")
    (backend, h)

  private def versionsOf(h: S3Handler, query: String = "", bucket: String = "bkt1"): Element =
    val (status, doc) = list(h, if query.isEmpty then "versions" else s"versions&$query", bucket)
    assert(status == 200)
    assert(doc.getLocalName == "ListVersionsResult" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    doc

  /** The `Version` and `DeleteMarker` elements, in the document's order */
  private def listed(doc: Element): Vector[Element] =
    val nodes = doc.getChildNodes
    (0 until nodes.getLength).map(nodes.item).collect {
      case c: Element if c.getLocalName == "Version" || c.getLocalName == "DeleteMarker" => c
    }.toVector

  private def child(e: Element, name: String): String = TestXml.child(e, name).getOrElse(fail(s"no $name"))

  test("ListObjectVersions answers versions and delete markers in one order, by key and then newest first"):
    val (_, h) = versioned()
    val doc = versionsOf(h)
    assert(field(doc, "Name").contains("bkt1") && field(doc, "Prefix").contains(""))
    assert(field(doc, "KeyMarker").contains("") && field(doc, "VersionIdMarker").contains(""))
    assert(field(doc, "MaxKeys").contains("1000") && field(doc, "IsTruncated").contains("false"))
    assert(Seq("Delimiter", "EncodingType", "NextKeyMarker", "NextVersionIdMarker").forall(field(doc, _).isEmpty))
    val all = listed(doc)
    assert(all.map(_.getLocalName) == Vector("Version", "DeleteMarker", "Version", "Version", "Version"))
    assert(all.map(child(_, "Key")) == Vector("a", "a", "a", "a", "b"))
    assert(all.map(child(_, "IsLatest")) == Vector("true", "false", "false", "false", "true"))
    val ids = all.map(child(_, "VersionId"))
    assert(ids.distinct.size == 5 && ids.forall(_.matches("[0-9a-f]{32}")))
    for e <- all do
      assert(child(e, "LastModified") == "2026-12-06T08:09:10.000Z")
      val owner = elements(e, "Owner").head
      assert(child(owner, "ID") == Me && child(owner, "DisplayName") == Me)
    for e <- all if e.getLocalName == "Version" do
      assert(child(e, "ETag") == XEtag && child(e, "Size") == "1" && child(e, "StorageClass") == "STANDARD")
    val marker = all(1)
    assert(Seq("ETag", "Size", "StorageClass").forall(TestXml.child(marker, _).isEmpty))

  test("ListObjectVersions pages with key-marker and version-id-marker, and names the next ones when truncated"):
    val (_, h) = versioned()
    val ids = listed(versionsOf(h)).map(child(_, "VersionId"))
    val first = versionsOf(h, "max-keys=2")
    assert(listed(first).map(child(_, "VersionId")) == ids.take(2))
    assert(field(first, "IsTruncated").contains("true") && field(first, "MaxKeys").contains("2"))
    assert(field(first, "NextKeyMarker").contains("a") && field(first, "NextVersionIdMarker").contains(ids(1)))
    val rest = versionsOf(h, s"key-marker=a&version-id-marker=${ids(1)}")
    assert(field(rest, "KeyMarker").contains("a") && field(rest, "VersionIdMarker").contains(ids(1)))
    assert(listed(rest).map(child(_, "VersionId")) == ids.drop(2) && field(rest, "IsTruncated").contains("false"))
    assert(field(rest, "NextKeyMarker").isEmpty && field(rest, "NextVersionIdMarker").isEmpty)
    // Without a version id, after every version of the key; an empty one is none
    for query <- Seq("key-marker=a", "key-marker=a&version-id-marker=") do
      val after = versionsOf(h, query)
      assert(listed(after).map(child(_, "Key")) == Vector("b") && field(after, "VersionIdMarker").contains(""))

  test("ListObjectVersions ending a page on a common prefix names no version id"):
    val (_, h) = versioned()
    put(h, "d/1"); put(h, "d/2")
    val page = versionsOf(h, "delimiter=/&key-marker=b&max-keys=1")
    assert(prefixesOf(page) == Vector("d/") && listed(page).isEmpty && field(page, "Delimiter").contains("/"))
    assert(field(page, "IsTruncated").contains("false"))
    put(h, "e")
    val cut = versionsOf(h, "delimiter=/&key-marker=b&max-keys=1")
    assert(field(cut, "NextKeyMarker").contains("d/") && field(cut, "NextVersionIdMarker").isEmpty)
    assert(listed(versionsOf(h, "delimiter=/&key-marker=d/")).map(child(_, "Key")) == Vector("e"))

  test("ListObjectVersions refuses a version-id-marker without a key-marker, or one that is no id"):
    val (_, h) = versioned()
    for query <- Seq("version-id-marker=null", "key-marker=&version-id-marker=null",
        "key-marker=a&version-id-marker=x", "max-keys=x", "encoding-type=other") do
      val (status, doc) = list(h, s"versions&$query")
      assert(status == 400 && field(doc, "Code").contains("InvalidArgument"), query)

  test("ListObjectVersions with encoding-type=url encodes keys, prefixes, the delimiter and the key markers"):
    val (_, h) = versioned()
    put(h, "c%20d/x%2By"); put(h, "c%20e%2B"); put(h, "c%20f")
    val doc = versionsOf(h, "encoding-type=url&prefix=c%20&delimiter=/&key-marker=c%20&max-keys=2")
    assert(field(doc, "EncodingType").contains("url") && field(doc, "Prefix").contains("c%20"))
    assert(field(doc, "KeyMarker").contains("c%20") && field(doc, "NextKeyMarker").contains("c%20e%2B"))
    assert(prefixesOf(doc) == Vector("c%20d/") && listed(doc).map(child(_, "Key")) == Vector("c%20e%2B"))
    assert(field(doc, "Delimiter").contains("/"))

  test("ListObjectVersions with max-keys=0 is empty and not truncated"):
    val (_, h) = versioned()
    val doc = versionsOf(h, "max-keys=0")
    assert(listed(doc).isEmpty && field(doc, "IsTruncated").contains("false"))
    assert(field(doc, "NextKeyMarker").isEmpty)

  test("ListObjectVersions of a bucket whose versioning was never set lists the null versions"):
    val h = handler()
    put(h, "k")
    val only = listed(versionsOf(h))
    assert(only.map(child(_, "VersionId")) == Vector("null") && child(only.head, "IsLatest") == "true")

  test("ListObjectVersions is for the owner and a Read grant"):
    val (backend, h) = versioned()
    def asOther = send(h, signed("GET", "/bkt1", "versions", creds = Other))
    def refused(answer: (HttpResponse, Array[Byte])) =
      assert(answer._1.status == 403 && field(TestXml.parse(answer._2), "Code").contains("AccessDenied"))
    def grant(permissions: Permission*) =
      Await.result(backend.setGrants("bkt1", Map(Other.account -> permissions.toSet)), 5.seconds)
    refused(asOther)
    grant(Permission.Write)
    refused(asOther)
    grant(Permission.Read)
    assert(asOther._1.status == 200)
    refused(send(h, HttpRequest("GET", "/bkt1", "versions", Headers.empty, ByteStream.empty)))
    assert(list(h, "versions", "absent")._1 == 404)
