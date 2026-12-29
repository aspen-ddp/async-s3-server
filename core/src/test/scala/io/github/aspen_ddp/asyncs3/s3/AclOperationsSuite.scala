package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite
import org.w3c.dom.Element
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** The ACL calls and headers: a bucket and an object, once the bucket's ACLs are on, may be public to read. */
class AclOperationsSuite extends AnyFunSuite with ObjectAclTesting:

  private val Xsi = "http://www.w3.org/2001/XMLSchema-instance"

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** `Creds` owns `bucket`, holding `k`; `Other` may read and write it, and wrote `theirs`. */
  private class World extends BucketWorld():
    await(backend.createBucket(CreateBucketRequest("bucket", Creds.account)))
    await(backend.setGrants("bucket", Map(Other.account -> Set(Permission.Read, Permission.Write))))
    assert(request("PUT", "/bucket/k", body = "hello")._1.status == 200)
    assert(request("PUT", "/bucket/theirs", body = "hello", who = Some(Other))._1.status == 200)

    /** A request whose body says it has `length` bytes. */
    def declaring(method: String, path: String, query: String, headers: Seq[(String, String)], body: ByteStream,
      length: Int, creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
      stream(method, path, query, headers :+ ("Content-Length" -> length.toString), body, Some(creds))

    def getAcl(path: String): Array[Byte] =
      val (r, body) = request("GET", path, "acl")
      assert(r.status == 200)
      body

    def putAcl(path: String, headers: Seq[(String, String)] = Nil, body: String = ""):
        (HttpResponse, Array[Byte]) =
      request("PUT", path, "acl", headers, body)

    def exists(path: String): Boolean = request("HEAD", path)._1.status == 200

  private val Targets = Seq("/bucket", "/bucket/k")

  private val AllUsers = "http://acs.amazonaws.com/groups/global/AllUsers"
  private val Authenticated = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers"

  /** A world whose bucket has ACLs on and no block. */
  private def aclWorld(): World =
    val world = World()
    await(world.backend.putBucketOwnership(
      PutBucketOwnershipRequest(Authorize.Always, "bucket", ObjectOwnership.ObjectWriter)))
    world.block(PublicAccessBlock())
    world

  /** The ACL of a bucket or, if it names one, of an object. */
  private def aclOf(world: World, path: String = "/bucket"): CannedAcl = path.split("/", 3).drop(1) match
    case Array(bucket, key) =>
      await(world.backend.headObject(HeadObjectRequest(Authorize.Always, bucket, key))).acl.canned
    case _ => bucketAclOf(world)

  private def bucketAclOf(world: World): CannedAcl =
    var seen = CannedAcl.Private
    val look: Authorize = access =>
      seen = access.acl
      Right(())
    await(world.backend.headBucket(HeadBucketRequest(look, "bucket")))
    seen

  private def groupGrant(uri: String, permission: String = "READ", xsi: String = "xsi"): String =
    s"""<Grant><Grantee xmlns:$xsi="$Xsi" $xsi:type="Group"><URI>$uri</URI></Grantee>""" +
      s"<Permission>$permission</Permission></Grant>"

  /** The grants of an answer: the grantee's type and its `URI` or `ID`, and the permission. */
  private def grants(body: Array[Byte]): Seq[(String, String, String)] =
    elements(TestXml.parse(body), "Grant").map: g =>
      val grantee = only(g, "Grantee")
      val who = TestXml.child(grantee, "URI").orElse(TestXml.child(grantee, "ID")).get
      (grantee.getAttributeNS(Xsi, "type"), who, TestXml.child(g, "Permission").get)

  /** What GetBucketAcl answers for each ACL served. */
  private def answered(acl: CannedAcl): Seq[(String, String, String)] =
    val group = acl match
      case CannedAcl.Private => None
      case CannedAcl.PublicRead => Some(("Group", AllUsers, "READ"))
      case CannedAcl.AuthenticatedRead => Some(("Group", Authenticated, "READ"))
    group.toSeq :+ (("CanonicalUser", owner, "FULL_CONTROL"))

  private val Served = Seq("private" -> CannedAcl.Private, "public-read" -> CannedAcl.PublicRead,
    "authenticated-read" -> CannedAcl.AuthenticatedRead)

  test("PUT ?acl sets each served ACL by header and by body, and GET answers the group's grant first"):
    val world = aclWorld()
    for path <- Targets; (name, acl) <- Served do
      val clue = s"$path $name"
      assertOk(world.putAcl(path, Seq("x-amz-acl" -> name)), clue)
      assert(aclOf(world, path) == acl, clue)
      val answer = world.getAcl(path)
      assert(grants(answer) == answered(acl), clue)
      assertOk(world.putAcl(path, Seq("x-amz-acl" -> "private")), clue)
      assertOk(world.putAcl(path, body = String(answer, UTF_8)), clue)
      assert(aclOf(world, path) == acl, clue)
      assert(String(world.getAcl(path), UTF_8) == String(answer, UTF_8), clue)

  test("bodies without Owner, with another prefix for xsi, and indented are taken"):
    val world = aclWorld()
    val noOwner = "<AccessControlPolicy><AccessControlList>" + grant(owner) + groupGrant(AllUsers) +
      "</AccessControlList></AccessControlPolicy>"
    val otherPrefix = policy(owner, groupGrant(Authenticated, xsi = "i"), grant(owner))
    val indented = policy(owner, grant(owner), groupGrant(AllUsers)).replace("><", ">\n  <")
    for path <- Targets; (body, acl) <- Seq(noOwner -> CannedAcl.PublicRead,
        otherPrefix -> CannedAcl.AuthenticatedRead, indented -> CannedAcl.PublicRead) do
      assertOk(world.putAcl(path, body = body), s"$path $body")
      assert(aclOf(world, path) == acl, s"$path $body")

  test("a body that asks for anything else is NotImplemented, naming it"):
    val world = aclWorld()
    val logs = "http://acs.amazonaws.com/groups/s3/LogDelivery"
    val email = s"""<Grant><Grantee xmlns:xsi="$Xsi" xsi:type="AmazonCustomerByEmail">""" +
      "<EmailAddress>someone@example.com</EmailAddress></Grantee><Permission>READ</Permission></Grant>"
    val bodies = Seq(
      policy(owner, grant(owner), groupGrant(AllUsers), groupGrant(Authenticated)) ->
        "an ACL with more than one grant to a group",
      policy(owner, grant(owner), groupGrant(AllUsers), groupGrant(AllUsers)) ->
        "an ACL with more than one grant to a group",
      policy(owner, grant(owner), grant(stranger, "READ")) -> s"a grant of READ to $stranger",
      policy(owner, grant(owner), groupGrant(AllUsers, "WRITE")) -> s"a grant of WRITE to $AllUsers",
      policy(owner, grant(owner), groupGrant(Authenticated, "FULL_CONTROL")) ->
        s"a grant of FULL_CONTROL to $Authenticated",
      policy(owner, grant(owner), groupGrant(logs)) -> s"a grant of READ to $logs",
      policy(owner, grant(owner), email) -> "a grant of READ to someone@example.com",
      policy(owner, groupGrant(AllUsers)) -> "an ACL without just one grant of FULL_CONTROL to the owner",
      policy(stranger, grant(owner)) -> s"the Owner $stranger")
    for path <- Targets; (body, what) <- bodies do
      val answer = world.putAcl(path, body = body)
      assertError(answer, 501, "NotImplemented", s"$path $what")
      assert(message(answer) == s"$what is not implemented", path)
      assert(aclOf(world, path) == CannedAcl.Private, s"$path $what")

  test("what a body names is not echoed at length"):
    val world = aclWorld()
    val long = "x" * 5000
    val bodies = Seq(
      policy(owner, grant(owner), grant(long, "READ")) -> s"a grant of READ to ${long.take(100)}...",
      policy(owner, grant(owner), grant(stranger, long)) -> s"a grant of ${long.take(100)}... to $stranger",
      policy(owner, grant(owner), groupGrant(long)) -> s"a grant of READ to ${long.take(100)}...",
      policy(long, grant(owner)) -> s"the Owner ${long.take(100)}...")
    for path <- Targets; (body, what) <- bodies do
      val answer = world.putAcl(path, body = body)
      assertError(answer, 501, "NotImplemented", s"$path $what")
      assert(message(answer) == s"$what is not implemented", path)

  test("a header and a body together stay InvalidRequest with ACLs on"):
    val world = aclWorld()
    for path <- Targets do
      for (name, _) <- Served do
        assertError(world.putAcl(path, Seq("x-amz-acl" -> name), policy(owner, grant(owner))), 400,
          "InvalidRequest", s"$path $name")
      assert(aclOf(world, path) == CannedAcl.Private, path)

  /** PUT ?acl of `path` by `headers`, which must be refused with nothing of the body read. */
  private def refusedUnread(world: World, headers: Seq[(String, String)], status: Int, code: String,
    creds: Credentials = Creds, path: String = "/bucket"): String =
    val body = UnreadBody()
    val answer = world.declaring("PUT", path, "acl", headers, body, 5, creds)
    assertError(answer, status, code, s"$path $headers")
    assert(body.reads == 0 && body.cancelled, headers)
    String(answer._2, UTF_8)

  test("a value that is no canned ACL, or two, is InvalidArgument before the bucket is looked at"):
    for headers <- Seq(Seq("x-amz-acl" -> "nonsense"),
        Seq("x-amz-acl" -> "private", "x-amz-acl" -> "public-read")) do
      for path <- Targets do
        refusedUnread(World(), headers, 400, "InvalidArgument", path = path)
        refusedUnread(World(), headers, 400, "InvalidArgument", Other, path)
      for path <- Seq("/absent", "/absent/k") do
        refusedUnread(World(), headers, 400, "InvalidArgument", path = path)

  test("who lacks the rights is AccessDenied whatever is asked for"):
    for
      acl <- Seq("private", "public-read", "aws-exec-read")
      world <- Seq(World(), aclWorld())
      path <- Targets :+ "/bucket/theirs" :+ "/bucket/missing"
    do refusedUnread(world, Seq("x-amz-acl" -> acl), 403, "AccessDenied", Other, path)

  private val PublicHeaders = Seq("public-read", "public-read-write", "authenticated-read").map(v =>
    Seq("x-amz-acl" -> v)) :+ Seq("x-amz-acl" -> "public-read", "x-amz-grant-read" -> "id=someone")

  private def unservedHeaders(path: String) =
    // An object takes bucket-owner-full-control
    val values = Seq("aws-exec-read", "bucket-owner-read", "log-delivery-write") ++
      Option.when(path == "/bucket")("bucket-owner-full-control")
    values.map(v => Seq("x-amz-acl" -> v)) :+ Seq("x-amz-grant-read" -> "id=someone")

  test("with ACLs off a body asking for more than private is AccessControlListNotSupported"):
    val world = World()
    for path <- Targets do
      for body <- Seq(policy(owner, grant(owner), groupGrant(AllUsers)),
          policy(owner, grant(owner), grant(stranger, "READ"))) do
        assertError(world.putAcl(path, body = body), 400, "AccessControlListNotSupported", s"$path $body")
      for headers <- PublicHeaders ++ unservedHeaders(path) do
        refusedUnread(world, headers, 400, "AccessControlListNotSupported", path = path)

  test("BlockPublicAcls refuses public ACLs, by header unread and by body, and leaves private"):
    val world = aclWorld()
    world.block(PublicAccessBlock(blockPublicAcls = true))
    for path <- Targets do
      for headers <- PublicHeaders do
        val refused = refusedUnread(world, headers, 403, "AccessDenied", path = path)
        assert(refused.contains("BlockPublicAcls"), s"$path $headers")
      for body <- Seq(policy(owner, grant(owner), groupGrant(AllUsers)),
          policy(owner, grant(owner), groupGrant(Authenticated)),
          policy(owner, grant(owner), groupGrant(AllUsers, "WRITE"))) do
        assertError(world.putAcl(path, body = body), 403, "AccessDenied", s"$path $body")
      assertOk(world.putAcl(path, Seq("x-amz-acl" -> "private")), path)
      assert(aclOf(world, path) == CannedAcl.Private, path)

  test("what is valid but not served is NotImplemented, naming it, unread"):
    val world = aclWorld()
    for path <- Targets; headers <- unservedHeaders(path) do
      val refused = refusedUnread(world, headers, 501, "NotImplemented", path = path)
      assert(refused.contains(headers.head._1), s"$path $headers")

  test("while ACLs are off or ignored, GET answers the owner alone, or what is set"):
    val world = aclWorld()
    for path <- Targets do
      assertOk(world.putAcl(path, Seq("x-amz-acl" -> "public-read")))
    world.block(PublicAccessBlock(ignorePublicAcls = true))
    for path <- Targets do
      assert(grants(world.getAcl(path)) == answered(CannedAcl.PublicRead), path)
      assert(grants(World().getAcl(path)) == answered(CannedAcl.Private), path)
    assertOk(world.putAcl("/bucket", Seq("x-amz-acl" -> "private")))
    world.own(Some(ObjectOwnership.BucketOwnerEnforced))
    assert(grants(world.getAcl("/bucket/k")) == answered(CannedAcl.Private))
    world.own(None)
    assert(grants(world.getAcl("/bucket/k")) == answered(CannedAcl.PublicRead))

  test("private put on an object while ACLs are off stays once they are on"):
    val world = aclWorld()
    for body <- Seq(None, Some(policy(owner, grant(owner)))) do
      world.own(None)
      assertOk(world.putAcl("/bucket/k", Seq("x-amz-acl" -> "public-read")))
      world.own(Some(ObjectOwnership.BucketOwnerEnforced))
      assertOk(body.fold(world.putAcl("/bucket/k", Seq("x-amz-acl" -> "private")))(b =>
        world.putAcl("/bucket/k", body = b)))
      world.own(None)
      assert(aclOf(world, "/bucket/k") == CannedAcl.Private)
      assert(world.request("GET", "/bucket/k", who = Some(Other))._1.status == 200) // by its grant
      await(world.backend.setGrants("bucket", Map.empty))
      assert(world.request("GET", "/bucket/k", who = Some(Other))._1.status == 403)
      await(world.backend.setGrants("bucket", Map(Other.account -> Set(Permission.Read))))

  test("PUT ?acl of an object changes its ACL alone, and no other object's"):
    val world = aclWorld()
    val key = "a b+\u00e9?"
    def infoOf(key: String) = await(world.backend.headObject(HeadObjectRequest(Authorize.Always, "bucket", key)))
    val sent = Seq("Content-Type" -> "text/plain", "x-amz-meta-colour" -> "blue")
    assertOk(world.request("PUT", "/bucket/a%20b%2B%C3%A9%3F", headers = sent, body = "hello"))
    assertOk(world.request("PUT", "/bucket/a+b+%C3%A9", headers = sent, body = "hello"))
    val before = infoOf(key)
    assertOk(world.putAcl("/bucket/a%20b%2B%C3%A9%3F", Seq("x-amz-acl" -> "public-read")))
    assert(infoOf(key) == before.copy(acl = ObjectAcl(CannedAcl.PublicRead)))
    assert(world.request("GET", "/bucket/a%20b%2B%C3%A9%3F")._2.sameElements("hello".getBytes(UTF_8)))
    for other <- Seq("k", "a+b+\u00e9") do assert(infoOf(other).acl == ObjectAcl(), other)

  test("PUT ?acl keeps whether an object was written with bucket-owner-full-control, whatever it asks for"):
    val world = aclWorld()
    def stored(key: String) = await(world.backend.headObject(HeadObjectRequest(Authorize.Always, "bucket", key))).acl
    assertOk(world.request("PUT", "/bucket/full", headers = FullControl, body = "x", who = Some(Other)))
    for (key, full) <- Seq("full" -> true, "theirs" -> false) do
      assertOk(world.putAcl(s"/bucket/$key", Seq("x-amz-acl" -> "public-read")))
      assert(stored(key) == ObjectAcl(CannedAcl.PublicRead, full), key)
      assertOk(world.putAcl(s"/bucket/$key", FullControl))
      assert(stored(key) == ObjectAcl(CannedAcl.Private, full), key)

  test("an object's ACL shows, and takes, the owner that the Object Ownership makes it"):
    val world = aclWorld()
    assertOk(world.request("PUT", "/bucket/full", headers = FullControl, body = "x", who = Some(Other)))
    for (ownership, full, plain) <- ShownOwners; (key, shown) <- Seq("full" -> full, "theirs" -> plain) do
      val clue = s"$ownership $key"
      world.own(ownership)
      val answer = world.getAcl(s"/bucket/$key")
      assertPrivate(answer, shown.toString)
      assertOk(world.putAcl(s"/bucket/$key", body = String(answer, UTF_8)), clue)
      val another = Seq(Creds, Other).map(_.account).find(_ != shown).get.toString
      val refused = world.putAcl(s"/bucket/$key", body = policy(another, grant(another)))
      if ownership.contains(ObjectOwnership.BucketOwnerEnforced) then
        assertError(refused, 400, "AccessControlListNotSupported", clue)
      else
        assertError(refused, 501, "NotImplemented", clue)

  test("each write's ACL is what GET ?acl answers; a copy and an overwrite take none over"):
    for (method, path, query, headers, isObject, _) <- Writes if isObject && query.isEmpty; (name, acl) <- Served do
      val world = aclWorld()
      assertOk(world.putAcl("/bucket/k", Seq("x-amz-acl" -> "authenticated-read")))
      val clue = s"$headers $name"
      assertOk(world.request(method, path, query, headers :+ ("x-amz-acl" -> name)), clue)
      assert(grants(world.getAcl(path)) == answered(acl), clue)
      assertOk(world.request(method, path, query, headers), clue)
      assert(grants(world.getAcl(path)) == answered(CannedAcl.Private), clue)
      val ontoItself = Seq("x-amz-copy-source" -> "/bucket/k", "x-amz-metadata-directive" -> "REPLACE")
      assertOk(world.request("PUT", "/bucket/k", headers = ontoItself), clue)
      assert(grants(world.getAcl("/bucket/k")) == answered(CannedAcl.Private), clue)

  test("a copy that asks for a public ACL needs more than a write grant, and may be public"):
    val world = aclWorld()
    val copy = Seq("x-amz-copy-source" -> "/bucket/k", "x-amz-acl" -> "public-read")
    assertError(world.request("PUT", "/bucket/new", headers = copy, who = Some(Other)), 403, "AccessDenied")
    assert(!world.exists("/bucket/new"))
    assertOk(world.request("PUT", "/bucket/new", headers = copy))
    assert(aclOf(world, "/bucket/new") == CannedAcl.PublicRead)

  test("a write's ACL is refused as PUT ?acl's is, by the block and as not served"):
    val world = aclWorld()
    for (method, path, query, headers, isObject, _) <- Writes if isObject do
      def refused(acl: Seq[(String, String)], status: Int, code: String): String =
        val body = UnreadBody()
        val answer = world.declaring(method, path, query, headers ++ acl, body, 5)
        assertError(answer, status, code, s"$method $path $headers $acl")
        assert(body.reads == 0 && body.cancelled && !world.exists("/bucket/new"), acl)
        message(answer)
      world.block(PublicAccessBlock())
      for acl <- unservedHeaders(path) do assert(refused(acl, 501, "NotImplemented").contains(acl.head._1), acl)
      world.block(PublicAccessBlock(blockPublicAcls = true))
      for acl <- PublicHeaders do assert(refused(acl, 403, "AccessDenied").contains("BlockPublicAcls"), acl)

  test("a public bucket with a public object refuses another account's DeleteObjects and Complete"):
    val world = AclWorld()
    world.setBucketAcl(CannedAcl.PublicRead)
    val (_, begun) = world.request("POST", "/bucket/public", "uploads")
    val id = TestXml.child(TestXml.parse(begun), "UploadId").get
    val (part, _) = world.request("PUT", "/bucket/public", s"partNumber=1&uploadId=$id", body = "new")
    val complete = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>" +
      s"<ETag>${part.headers.get("ETag").get}</ETag></Part></CompleteMultipartUpload>"
    val delete = "<Delete><Object><Key>public</Key></Object></Delete>"
    val md5 = Seq("Content-MD5" ->
      Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(delete.getBytes(UTF_8))))
    for who <- Seq(Some(Other), None) do
      assert(refusal(world.request("POST", "/bucket/public", s"uploadId=$id", body = complete, who = who)) ==
        (403, Some("AccessDenied")), who)
      val (r, body) = world.request("POST", "/bucket", "delete", md5, delete, who)
      if who.isDefined then
        assert(r.status == 200)
        val errors = elements(TestXml.parse(body), "Error")
        assert(errors.map(TestXml.child(_, "Code").get) == Seq("AccessDenied"))
        assert(elements(TestXml.parse(body), "Deleted").isEmpty)
      else
        assert(r.status == 403)
    assert(world.info("bucket", "public").get.size == "at public".length)
    assertOk(world.request("POST", "/bucket/public", s"uploadId=$id", body = complete))

  test("a backend that keeps no objects' ACLs answers NotImplemented"):
    class WithoutAcls(inner: InMemoryBackend) extends StorageBackend:
      export inner.{putObjectAcl as _, *}
    val world = World()
    val handler = S3Handler(S3Config(), provider, WithoutAcls(world.backend), clock)
    val request = signed("PUT", "/bucket/k", "acl", headers = Headers("x-amz-acl" -> "private"))
    assertError(send(handler, request), 501, "NotImplemented")

  private def assertError(answer: (HttpResponse, Array[Byte]), status: Int, code: String, clue: String = ""): Unit =
    assert(answer._1.status == status, clue)
    assert(TestXml.child(TestXml.parse(answer._2), "Code").contains(code), clue)

  private def message(answer: (HttpResponse, Array[Byte])): String =
    TestXml.child(TestXml.parse(answer._2), "Message").get

  private def assertOk(answer: (HttpResponse, Array[Byte]), clue: String = ""): Unit =
    assert(answer._1.status == 200, s"$clue ${String(answer._2, UTF_8)}")

  private def elements(e: Element, name: String): Seq[Element] =
    val nodes = e.getElementsByTagNameNS(XmlWriter.S3Namespace, name)
    (0 until nodes.getLength).map(nodes.item(_).asInstanceOf[Element])

  private def only(e: Element, name: String): Element =
    val found = elements(e, name)
    assert(found.size == 1, name)
    found.head

  private def assertPrivate(body: Array[Byte], owner: String): Unit =
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "AccessControlPolicy")
    assert(doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(TestXml.children(only(doc, "Owner")) == Vector("ID" -> owner, "DisplayName" -> owner))
    val grant = only(only(doc, "AccessControlList"), "Grant")
    val grantee = only(grant, "Grantee")
    assert(grantee.getAttributeNS(Xsi, "type") == "CanonicalUser")
    assert(TestXml.children(grantee) == Vector("ID" -> owner, "DisplayName" -> owner))
    assert(TestXml.child(grant, "Permission").contains("FULL_CONTROL"))

  private def grant(id: String, permission: String = "FULL_CONTROL"): String =
    s"""<Grant><Grantee xmlns:xsi="$Xsi" xsi:type="CanonicalUser"><ID>$id</ID></Grantee>""" +
      s"<Permission>$permission</Permission></Grant>"

  private def policy(owner: String, grants: String*): String =
    s"<AccessControlPolicy><Owner><ID>$owner</ID></Owner>" +
      s"<AccessControlList>${grants.mkString}</AccessControlList></AccessControlPolicy>"

  private val owner = Creds.account.toString
  private val stranger = Other.account.toString

  test("an ACL is the owner and one grant of FULL_CONTROL to it"):
    val world = World()
    for path <- Targets do assertPrivate(world.getAcl(path), owner)

  test("private, and the GET's own answer, are accepted and change nothing"):
    val world = World()
    for path <- Targets :+ "/bucket/theirs" do
      val before = String(world.getAcl(path), UTF_8)
      assertOk(world.putAcl(path, Seq("x-amz-acl" -> "private")), path)
      assertOk(world.putAcl(path, Seq("x-amz-acl" -> "private", "x-amz-acl" -> "private")), path)
      assertOk(world.putAcl(path, body = before), path)
      assert(String(world.getAcl(path), UTF_8) == before, path)

  test("the body's prefixes, order and display names do not matter"):
    val body = s"""<a:AccessControlPolicy xmlns:a="${XmlWriter.S3Namespace}" xmlns:i="$Xsi">""" +
      "<a:AccessControlList><a:Grant><a:Permission>FULL_CONTROL</a:Permission>" +
      s"""<a:Grantee i:type="CanonicalUser"><a:DisplayName>someone</a:DisplayName><a:ID>$owner</a:ID></a:Grantee>""" +
      "</a:Grant></a:AccessControlList></a:AccessControlPolicy>"
    val world = World()
    for path <- Targets do assertOk(world.putAcl(path, body = body), path)

  test("bucket-owner-full-control is accepted for an object, not for a bucket"):
    val world = World()
    val header = Seq("x-amz-acl" -> "bucket-owner-full-control")
    assertOk(world.putAcl("/bucket/k", header))
    assertError(world.putAcl("/bucket", header), 400, "AccessControlListNotSupported")

  /** Headers that ask for something other than private, and the error each is refused with. */
  private val BadHeaders: Seq[(Seq[(String, String)], String)] =
    val unsupported = Seq("public-read", "public-read-write", "aws-exec-read", "authenticated-read",
      "bucket-owner-read", "log-delivery-write").map(v => Seq("x-amz-acl" -> v) -> "AccessControlListNotSupported")
    val grants = Seq("read", "write", "read-acp", "write-acp", "full-control").map: g =>
      Seq(s"x-amz-grant-$g" -> s"id=$stranger") -> "AccessControlListNotSupported"
    unsupported ++ grants ++ Seq(
      Seq("X-Amz-Grant-Read" -> s"id=$owner") -> "AccessControlListNotSupported",
      Seq("x-amz-acl" -> "private", "x-amz-grant-read" -> s"id=$owner") -> "AccessControlListNotSupported",
      Seq("x-amz-acl" -> "private", "x-amz-acl" -> "public-read") -> "InvalidArgument",
      Seq("x-amz-acl" -> "nonsense") -> "InvalidArgument",
      Seq("x-amz-acl" -> "PRIVATE") -> "InvalidArgument",
      Seq("x-amz-acl" -> "  ") -> "InvalidArgument",
      Seq("x-amz-acl" -> "private", "x-amz-acl" -> "nonsense") -> "InvalidArgument")

  test("PUT ?acl refuses any header that asks for more than private"):
    val world = World()
    for path <- Targets; (headers, code) <- BadHeaders do
      assertError(world.putAcl(path, headers), 400, code, s"$path $headers")

  test("PUT ?acl refuses a body that says anything but what GET answers"):
    val world = World()
    val group = s"""<Grantee xmlns:xsi="$Xsi" xsi:type="Group">""" +
      "<URI>http://acs.amazonaws.com/groups/global/AllUsers</URI></Grantee>"
    val bodies = Seq(
      "a second grant" -> policy(owner, grant(owner), grant(stranger, "READ")),
      "the same grant twice" -> policy(owner, grant(owner), grant(owner)),
      "another permission" -> policy(owner, grant(owner, "READ")),
      "another grantee" -> policy(owner, grant(stranger)),
      "another owner" -> policy(stranger, grant(owner)),
      "no grant" -> policy(owner),
      "a group" -> policy(owner, s"<Grant>$group<Permission>FULL_CONTROL</Permission></Grant>"),
      "a group beside the owner in one grant" ->
        policy(owner, grant(owner).replace("<Permission>", s"$group<Permission>")))
    for path <- Targets; (name, body) <- bodies do
      assertError(world.putAcl(path, body = body), 400, "AccessControlListNotSupported", s"$path $name")

  test("PUT ?acl refuses the owner's id in a grantee that also names a group or an email address"):
    val world = World()
    val others = Seq("<URI>http://acs.amazonaws.com/groups/global/AllUsers</URI>",
      "<EmailAddress>someone@example.com</EmailAddress>")
    for path <- Targets; other <- others do
      val body = policy(owner, grant(owner).replace("</ID>", s"</ID>$other"))
      assertError(world.putAcl(path, body = body), 400, "AccessControlListNotSupported", s"$path $other")

  test("PUT ?acl refuses the owner's id in a grantee of another type than CanonicalUser, not one of no type"):
    val world = World()
    val typed = """xsi:type="CanonicalUser""""
    for path <- Targets do
      for other <- Seq("Group", "AmazonCustomerByEmail", "canonicaluser", "") do
        val body = policy(owner, grant(owner).replace(typed, s"""xsi:type="$other""""))
        assertError(world.putAcl(path, body = body), 400, "AccessControlListNotSupported", s"$path '$other'")
      assertOk(world.putAcl(path, body = policy(owner, grant(owner).replace(typed, ""))), path)
      // The value is a qualified name, whose namespace is ignored as those of elements are
      val prefixed = grant(owner).replace(typed, s"""xmlns:s3="${XmlWriter.S3Namespace}" xsi:type="s3:CanonicalUser"""")
      assertOk(world.putAcl(path, body = policy(owner, prefixed)), path)

  test("an element where no ACL has one is MalformedACLError"):
    val world = World()
    val public = grant(stranger, "READ")
    val good = policy(owner, grant(owner))
    val bodies = Seq(
      "a grant outside the list" -> good.replace("</AccessControlPolicy>", s"$public</AccessControlPolicy>"),
      "a grant under another element of the root" ->
        good.replace("</AccessControlPolicy>", s"<Extra>$public</Extra></AccessControlPolicy>"),
      "a grant under another element of the list" -> policy(owner, grant(owner), s"<Extra>$public</Extra>"),
      "a grant inside a grant" -> policy(owner, grant(owner).replace("</Grant>", s"$public</Grant>")),
      "another element in a grant" -> policy(owner, grant(owner).replace("</Grant>", "<Extra/></Grant>")))
    for path <- Targets; (name, body) <- bodies do
      assertError(world.putAcl(path, body = body), 400, "MalformedACLError", s"$path $name")

  test("a body without an Owner is judged by its grant"):
    val world = World()
    val body = s"<AccessControlPolicy><AccessControlList>${grant(owner)}</AccessControlList></AccessControlPolicy>"
    for path <- Targets do assertOk(world.putAcl(path, body = body), path)

  test("neither header nor body, or a body that is no ACL, is MalformedACLError"):
    val world = World()
    val twice = s"<AccessControlList>${grant(owner)}</AccessControlList>"
    val bodies = Seq("", "nonsense", "<AccessControlPolicy>", "<Other/>",
      s"<Other><AccessControlList>${grant(owner)}</AccessControlList></Other>",
      s"<AccessControlPolicy><Owner><ID>$owner</ID></Owner></AccessControlPolicy>",
      s"<AccessControlPolicy>$twice$twice</AccessControlPolicy>",
      // xsi is not declared.
      policy(owner, grant(owner)).replace(s""" xmlns:xsi="$Xsi"""", ""),
      policy(owner, grant(owner)) + " " * (64 * 1024))
    for path <- Targets; body <- bodies do
      assertError(world.putAcl(path, body = body), 400, "MalformedACLError", s"$path ${body.take(200)}")

  test("a header and a body together are InvalidRequest"):
    val world = World()
    for path <- Targets do
      val answer = world.putAcl(path, Seq("x-amz-acl" -> "private"), policy(owner, grant(owner)))
      assertError(answer, 400, "InvalidRequest", path)

  test("the body's digest is verified"):
    val world = World()
    val wrong = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest("x".getBytes(UTF_8)))
    for path <- Targets do
      val answer = world.putAcl(path, Seq("Content-MD5" -> wrong), policy(owner, grant(owner)))
      assertError(answer, 400, "BadDigest", path)

  test("a body declared too long is refused unread"):
    val world = World()
    for path <- Targets do
      val body = UnreadBody()
      assertError(world.declaring("PUT", path, "acl", Nil, body, (64 << 10) + 1), 400, "MalformedACLError", path)
      assert(body.reads == 0 && body.cancelled, path)

  test("all four are the owner's alone, the object's writer included"):
    val world = World()
    for path <- Targets :+ "/bucket/theirs" :+ "/bucket/missing" do
      assertError(world.request("GET", path, "acl", who = Some(Other)), 403, "AccessDenied", path)
      val body = UnreadBody()
      val put = world.declaring("PUT", path, "acl", Nil, body, 5, Other)
      assertError(put, 403, "AccessDenied", path)
      assert(body.reads == 0 && body.cancelled, path)

  test("a missing bucket is NoSuchBucket, and a missing key NoSuchKey"):
    val world = World()
    for (path, code) <- Seq("/absent" -> "NoSuchBucket", "/absent/k" -> "NoSuchBucket",
        "/bucket/missing" -> "NoSuchKey") do
      assertError(world.request("GET", path, "acl"), 404, code, path)
      assertError(world.putAcl(path, Seq("x-amz-acl" -> "private")), 404, code, path)
    // PUT ?acl on a missing bucket creates none.
    assert(!world.exists("/absent"))

  test("an object's ACL calls take no version but null"):
    val world = World()
    for method <- Seq("GET", "PUT") do
      val headers = Seq("x-amz-acl" -> "private")
      assertOk(world.request(method, "/bucket/k", "acl&versionId=null", headers), method)
      assertError(world.request(method, "/bucket/k", "acl&versionId=1", headers), 400, "InvalidArgument", method)

  /** CreateBucket, PutObject, CopyObject and CreateMultipartUpload: the request, its query and headers, whether it
    * makes an object, and what it makes.
    */
  private val Writes = Seq(
    ("PUT", "/new", "", Nil, false, "/new"),
    ("PUT", "/bucket/new", "", Nil, true, "/bucket/new"),
    ("PUT", "/bucket/new", "", Seq("x-amz-copy-source" -> "/bucket/k"), true, "/bucket/new"),
    ("POST", "/bucket/new", "uploads", Nil, true, "/bucket/new"))

  test("a write accepts private, and an object's also bucket-owner-full-control"):
    for (method, path, query, headers, isObject, _) <- Writes do
      val values = Seq("private") ++ Option.when(isObject)("bucket-owner-full-control")
      for value <- values do
        val answer = World().request(method, path, query, headers :+ ("x-amz-acl" -> value))
        assertOk(answer, s"$method $path $headers $value")

  test("a write refuses any other ACL header, unread, and makes nothing"):
    val world = World()
    val uploads = () => await(world.backend.listMultipartUploads(ListUploadsRequest(Authorize.Always, "bucket")))
    for (method, path, query, headers, isObject, made) <- Writes do
      // CreateBucket's bucket would have ACLs off.
      val bad =
        if isObject then BadHeaders
        else (BadHeaders :+ (Seq("x-amz-acl" -> "bucket-owner-full-control") -> "AccessControlListNotSupported")).map:
          (headers, code) =>
            headers -> (if code == "InvalidArgument" then code else "InvalidBucketAclWithObjectOwnership")
      for (acl, code) <- bad do
        val clue = s"$method $path $headers $acl"
        val body = UnreadBody()
        assertError(world.declaring(method, path, query, headers ++ acl, body, 5), 400, code, clue)
        assert(body.reads == 0 && body.cancelled, clue)
        assert(!world.exists(made), clue)
        assert(uploads().uploads.isEmpty, clue)


  test("the ACL of a version is changed and read by its id, and every call answers the id"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    world.put("k", "two")
    val put = world.request("PUT", "/bucket/k", s"acl&versionId=$first", Seq("x-amz-acl" -> "public-read"))
    assert(put._1.status == 200 && put._1.headers.get("x-amz-version-id").contains(first))
    val got = world.request("GET", "/bucket/k", s"acl&versionId=$first")
    assert(got._1.status == 200 && got._1.headers.get("x-amz-version-id").contains(first))
    assert(new String(got._2, UTF_8).contains("AllUsers"))
    assert(!new String(world.request("GET", "/bucket/k", "acl")._2, UTF_8).contains("AllUsers"))
    assert(world.request("GET", "/bucket/k", s"versionId=$first", who = None)._1.status == 200)
    assert(world.request("GET", "/bucket/k", who = None)._1.status == 403)

  test("the ACL of a missing version and of a marker; a grant of Read and Write gets neither"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    val marker = world.remove("k").get
    for method <- Seq("GET", "PUT") do
      val headers = if method == "PUT" then Seq("x-amz-acl" -> "private") else Nil
      for (query, status, error) <- Seq((s"acl&versionId=$NoVersion", 404, "NoSuchVersion"),
          (s"acl&versionId=$marker", 405, "MethodNotAllowed"), ("acl", 404, "NoSuchKey")) do
        val answer = world.request(method, "/bucket/k", query, headers)
        assert(refusal(answer) == (status, Some(error)) && marked(answer) == (None, None), s"$method $query")
      world.grant(Permission.Read, Permission.Write)
      assert(refusal(world.request(method, "/bucket/k", s"acl&versionId=$first", headers, who = Some(Other))) ==
        (403, Some("AccessDenied")), method)
