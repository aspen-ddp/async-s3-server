package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import scala.concurrent.Future
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8

/** GetBucketPolicy, PutBucketPolicy, DeleteBucketPolicy and GetBucketPolicyStatus: the bucket owner's alone. */
class PolicyOperationsSuite extends PublicAccessTesting:

  /** A policy that lets everyone read `keys`, as people write it. */
  private def reading(keys: String, bucket: String = "bucket"): String =
    s"""{
       |  "Version": "2012-10-17",
       |  "Statement": [
       |    {
       |      "Sid": "Lecture publique, été",
       |      "Effect": "Allow",
       |      "Principal": "*",
       |      "Action": "s3:GetObject",
       |      "Resource": "arn:aws:s3:::$bucket/$keys"
       |    }
       |  ]
       |}
       |""".stripMargin

  private val First = reading("*")
  private val Second = reading("photos/*")

  /** Each call with a body it would take. */
  private val Calls = Seq(("GET", "policy", ""), ("PUT", "policy", Second), ("DELETE", "policy", ""),
    ("GET", "policyStatus", ""))

  /** A world whose bucket is not blocked. */
  private def unblocked(): World =
    val world = World()
    world.setBlock(PublicAccessBlock())
    world

  private def assertNoPolicy(world: World): Unit =
    val answer = world.request("GET", "policy")
    assertError(answer, 404, "NoSuchBucketPolicy")
    assert(TestXml.child(TestXml.parse(answer._2), "BucketName").contains("bucket"))

  private def assertPolicy(world: World, text: String): Unit =
    val (r, body) = world.request("GET", "policy")
    assert(r.status == 200)
    assert(r.headers.get("Content-Type").contains("application/json"))
    assert(r.contentLength.contains(body.length.toLong))
    assert(body.sameElements(text.getBytes(UTF_8)))

  test("a policy is put, got and deleted"):
    val world = World()
    assertNoPolicy(world)
    val blocked = world.request("PUT", "policy", First)
    assertError(blocked, 403, "AccessDenied")
    assert(message(blocked).contains("BlockPublicPolicy"))
    assertNoPolicy(world)
    assertEmpty(world.request("DELETE", "publicAccessBlock"), 204)
    assertEmpty(world.request("PUT", "policy", First), 204)
    assertPolicy(world, First)
    assertEmpty(world.request("PUT", "policy", Second), 204)
    assertPolicy(world, Second)
    assertEmpty(world.request("DELETE", "policy"), 204)
    assertEmpty(world.request("DELETE", "policy"), 204)
    assertNoPolicy(world)

  test("a policy that is put is in force"):
    val world = unblocked()
    assertEmpty(world.request("PUT", "policy", Second), 204)
    var rules = PublicRules.None
    await(world.backend.headBucket(HeadBucketRequest(access => { rules = access.publicRules; Right(()) }, "bucket")))
    assert(rules == PublicRules(read = Vector(KeyPattern("photos/", prefix = true))))

  test("a refused document leaves the policy"):
    val world = unblocked()
    assertEmpty(world.request("PUT", "policy", First), 204)
    for (body, headers, status, code) <- Seq(
        ("{}", Nil, 400, "MalformedPolicy"),
        (reading("*", bucket = "other"), Nil, 400, "MalformedPolicy"),
        (Second.replace("Allow", "Deny"), Nil, 501, "NotImplemented"),
        (Second, WrongMd5, 400, "BadDigest")) do
      assertError(world.request("PUT", "policy", body, headers = headers), status, code, body)
      assertPolicy(world, First)

  test("a body of 20480 bytes is taken, one more is MalformedPolicy, declared or not"):
    for declared <- Seq(true, false) do
      val world = unblocked()
      def put(size: Int): Answer =
        val bytes = First.getBytes(UTF_8).padTo(size, ' '.toByte)
        world.stream("PUT", "policy", ByteStream(bytes), Option.when(declared)(bytes.length.toLong))
      assertError(put(20481), 400, "MalformedPolicy", s"declared=$declared")
      assert(world.policy.isEmpty)
      assertEmpty(put(20480), 204)
      assert(world.policy.exists(_.getBytes(UTF_8).length == 20480))

  test("a body declared too long is refused unread"):
    val body = UnreadBody()
    assertError(unblocked().stream("PUT", "policy", body, Some(20481)), 400, "MalformedPolicy")
    assert(body.reads == 0 && body.cancelled)

  private def assertStatus(world: World, public: Boolean): Unit =
    val (r, body) = world.request("GET", "policyStatus")
    assert(r.status == 200)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    val root = TestXml.parse(body)
    assert(root.getLocalName == "PolicyStatus")
    assert(TestXml.children(root) == Vector("IsPublic" -> public.toString))

  test("the status"):
    val world = unblocked()
    assertStatus(world, public = false)
    assertEmpty(world.request("PUT", "policy", First), 204)
    assertStatus(world, public = true)
    world.setBlock(PublicAccessBlock(restrictPublicBuckets = true))
    assertStatus(world, public = true)
    assertEmpty(world.request("DELETE", "policy"), 204)
    assertStatus(world, public = false)

  test("the status is also that of a public bucket ACL, blocked or not, while ACLs are on"):
    for acl <- Seq(CannedAcl.PublicRead, CannedAcl.AuthenticatedRead) do
      val world = unblocked()
      def own(o: ObjectOwnership): Unit =
        await(world.backend.putBucketOwnership(PutBucketOwnershipRequest(Authorize.Always, "bucket", o)))
      def put(a: CannedAcl): Unit =
        await(world.backend.putBucketAcl(PutBucketAclRequest(Authorize.Always, "bucket", a)))
      own(ObjectOwnership.ObjectWriter)
      assertStatus(world, public = false)
      put(acl)
      assertStatus(world, public = true)
      world.setBlock(PublicAccessBlock.All)
      assertStatus(world, public = true)
      put(CannedAcl.Private)
      assertStatus(world, public = false)

  test("the status is false for a public ACL while ACLs are off"):
    // No backend takes ownership BucketOwnerEnforced over a public ACL, so the access is made so here.
    val world = new World:
      override protected def served = EnforcedOverPublicAcl(backend)
    assertStatus(world, public = false)

  /** A backend whose access has ACLs off and a public ACL. */
  private class EnforcedOverPublicAcl(inner: InMemoryBackend) extends StorageBackend:
    export inner.{headBucket as _, *}
    def headBucket(request: HeadBucketRequest): Future[BucketInfo] =
      inner.headBucket(request.copy(authorize = access =>
        request.authorize(access.copy(acl = CannedAcl.PublicRead))))

  test("the status is that of the rules, whatever became of the text"):
    val world = new World:
      override protected def served =
        JudgedBackend(backend, BucketAccess(Creds.account, publicRules = PublicRules(location = true)))
    assertError(world.request("GET", "policy"), 404, "NoSuchBucketPolicy")
    assertStatus(world, public = true)

  test("a grant allows none of the calls, also where the policy is public"):
    val world = unblocked()
    assertEmpty(world.request("PUT", "policy", First), 204)
    for (method, query, body) <- Calls do
      assertError(world.request(method, query, body, creds = Other), 403, "AccessDenied", s"$method $query")
      assert(world.policy.contains(First), s"$method $query")

  test("the expected owner counts"):
    val world = unblocked()
    assertEmpty(world.request("PUT", "policy", First), 204)
    for (method, query, body) <- Calls do
      assertError(world.request(method, query, body, headers = WrongOwner), 403, "AccessDenied", s"$method $query")
      assert(world.policy.contains(First), s"$method $query")
    assert(world.request("GET", "policy", headers = RightOwner)._1.status == 200)

  test("a missing bucket is NoSuchBucket"):
    val world = World()
    for (method, query, body) <- Calls do
      assertError(world.request(method, query, body, path = "/absent"), 404, "NoSuchBucket", s"$method $query")

  test("a refused PUT reads no body"):
    for (path, creds, status, code) <- Seq(("/bucket", Other, 403, "AccessDenied"),
        ("/absent", Creds, 404, "NoSuchBucket")) do
      val body = UnreadBody()
      assertError(unblocked().stream("PUT", "policy", body, Some(5), path, creds = creds), status, code)
      assert(body.reads == 0 && body.cancelled, path)

  /** A backend that keeps no policies: it has the trait's defaults. */
  private class WithoutPolicies(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getBucketPolicy as _, putBucketPolicy as _, deleteBucketPolicy as _, *}

  test("a backend without policies has none, after its check, and takes none"):
    val world = new World:
      override protected def served = WithoutPolicies(backend)
    assertNoPolicy(world)
    assertStatus(world, public = false)
    assertError(world.request("GET", "policy", creds = Other), 403, "AccessDenied")
    assertError(world.request("GET", "policy", path = "/absent"), 404, "NoSuchBucket")
    assertError(world.request("PUT", "policy", First), 501, "NotImplemented")
    assertError(world.request("DELETE", "policy"), 501, "NotImplemented")
