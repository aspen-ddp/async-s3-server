package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Anonymous
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8

/** GetPublicAccessBlock, PutPublicAccessBlock and DeletePublicAccessBlock: the bucket owner's alone. */
class PublicAccessBlockOperationsSuite extends PublicAccessTesting:

  private val Query = "publicAccessBlock"

  private def document(block: PublicAccessBlock): String = String(PublicAccessBlockDocument.render(block), UTF_8)

  private val First = PublicAccessBlock(blockPublicAcls = true, restrictPublicBuckets = true)
  private val Second = PublicAccessBlock(ignorePublicAcls = true, blockPublicPolicy = true)

  /** Each call with a body it would take. */
  private val Calls = Seq("GET" -> "", "PUT" -> document(Second), "DELETE" -> "")

  private def assertNoBlock(world: World): Unit =
    val answer = world.request("GET", Query)
    assertError(answer, 404, "NoSuchPublicAccessBlockConfiguration")
    assert(TestXml.child(TestXml.parse(answer._2), "BucketName").contains("bucket"))

  private def assertBlock(world: World, block: PublicAccessBlock): Unit =
    val (r, body) = world.request("GET", Query)
    assert(r.status == 200)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    assert(PublicAccessBlockDocument.parse(body) == Right(block))

  test("the block is put, got and deleted"):
    val world = World()
    assertBlock(world, PublicAccessBlock(true, true, true, true))
    assertEmpty(world.request("PUT", Query, document(First)), 200)
    assertBlock(world, First)
    assertEmpty(world.request("PUT", Query, document(Second)), 200)
    assertBlock(world, Second)
    assertEmpty(world.request("DELETE", Query), 204)
    assertEmpty(world.request("DELETE", Query), 204)
    assertNoBlock(world)
    assertEmpty(world.request("PUT", Query, document(First)), 200)
    assertBlock(world, First)

  test("a body that is refused changes nothing"):
    val world = World()
    assertEmpty(world.request("PUT", Query, document(First)), 200)
    assertError(world.request("PUT", Query, "<Other/>"), 400, "MalformedXML")
    assertError(world.request("PUT", Query), 400, "MalformedXML")
    assertError(world.request("PUT", Query, document(Second), headers = WrongMd5), 400, "BadDigest")
    assertBlock(world, First)

  test("a body of 65536 bytes is taken, one more is MalformedXML, declared or not"):
    for declared <- Seq(true, false) do
      val world = World()
      def put(size: Int): Answer =
        val bytes = document(First).padTo(size, ' ').getBytes(UTF_8)
        world.stream("PUT", Query, ByteStream(bytes), Option.when(declared)(bytes.length.toLong))
      assertError(put(65537), 400, "MalformedXML", s"declared=$declared")
      assert(world.block.contains(PublicAccessBlock.All))
      assertEmpty(put(65536), 200)
      assert(world.block.contains(First))

  test("a body declared too long is refused unread"):
    val body = UnreadBody()
    assertError(World().stream("PUT", Query, body, Some(65537)), 400, "MalformedXML")
    assert(body.reads == 0 && body.cancelled)

  test("a grant allows none of the calls, also where the policy is public"):
    val world = World()
    world.setBlock(PublicAccessBlock())
    val rules = PublicRules(read = Vector(KeyPattern("", prefix = true)), listAll = true, location = true)
    await(world.backend.putBucketPolicy(PutBucketPolicyRequest(Authorize.Always, "bucket", BucketPolicy("{}", rules))))
    val list = Authorization.authorize(Anonymous, S3Action.ListBucket, "bucket", None)
    await(world.backend.headBucket(HeadBucketRequest(list, "bucket")))
    for (method, body) <- Calls do
      assertError(world.request(method, Query, body, creds = Other), 403, "AccessDenied", method)
      assert(world.block.contains(PublicAccessBlock()), method)

  test("the expected owner counts"):
    val world = World()
    for (method, body) <- Calls do
      assertError(world.request(method, Query, body, headers = WrongOwner), 403, "AccessDenied", method)
      assert(world.block.contains(PublicAccessBlock.All), method)
    assert(world.request("GET", Query, headers = RightOwner)._1.status == 200)

  test("a missing bucket is NoSuchBucket"):
    val world = World()
    for (method, body) <- Calls do
      assertError(world.request(method, Query, body, path = "/absent"), 404, "NoSuchBucket", method)

  test("a refused PUT reads no body"):
    for (path, creds, status, code) <- Seq(("/bucket", Other, 403, "AccessDenied"),
        ("/absent", Creds, 404, "NoSuchBucket")) do
      val body = UnreadBody()
      assertError(World().stream("PUT", Query, body, Some(5), path, creds = creds), status, code)
      assert(body.reads == 0 && body.cancelled, path)

  /** A backend that keeps no block: it has the trait's defaults. */
  private class WithoutBlocks(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getPublicAccessBlock as _, putPublicAccessBlock as _, deletePublicAccessBlock as _, *}

  test("a backend without blocks has none, after its check, and takes none"):
    val world = new World:
      override protected def served = WithoutBlocks(backend)
    assertNoBlock(world)
    assertError(world.request("GET", Query, creds = Other), 403, "AccessDenied")
    assertError(world.request("GET", Query, path = "/absent"), 404, "NoSuchBucket")
    assertError(world.request("PUT", Query, document(First)), 501, "NotImplemented")
    assertError(world.request("DELETE", Query), 501, "NotImplemented")
