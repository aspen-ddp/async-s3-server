package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, HttpRequest, Headers}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8

/** GetBucketOwnershipControls, PutBucketOwnershipControls and DeleteBucketOwnershipControls: the bucket owner's
  * alone.
  */
class OwnershipOperationsSuite extends PublicAccessTesting:

  private val Query = "ownershipControls"

  private def document(o: ObjectOwnership): String = String(OwnershipDocument.render(o), UTF_8)

  /** Each call with a body it would take. */
  private val Calls = Seq("GET" -> "", "PUT" -> document(ObjectOwnership.ObjectWriter), "DELETE" -> "")

  private def ownership(world: World): Option[ObjectOwnership] =
    await(world.backend.getBucketOwnership(GetBucketOwnershipRequest(Authorize.Always, "bucket")))

  private def assertOwnership(world: World, expected: ObjectOwnership): Unit =
    val (r, body) = world.request("GET", Query)
    assert(r.status == 200)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    assert(OwnershipDocument.parse(body) == Right(expected))

  private def assertNone(world: World): Unit =
    val answer = world.request("GET", Query)
    assertError(answer, 404, "OwnershipControlsNotFoundError")
    assert(TestXml.child(TestXml.parse(answer._2), "BucketName").contains("bucket"))

  test("a new bucket's ownership is BucketOwnerEnforced, and it is put and deleted"):
    val world = World()
    assertOwnership(world, ObjectOwnership.BucketOwnerEnforced)
    for o <- ObjectOwnership.values do
      assertEmpty(world.request("PUT", Query, document(o)), 200)
      assertOwnership(world, o)
    assertEmpty(world.request("DELETE", Query), 204)
    assertEmpty(world.request("DELETE", Query), 204)
    assertNone(world)

  test("a body that is refused changes nothing"):
    val world = World()
    val writer = document(ObjectOwnership.ObjectWriter)
    assertError(world.request("PUT", Query, "<Other/>"), 400, "MalformedXML")
    assertError(world.request("PUT", Query), 400, "MalformedXML")
    assertError(world.request("PUT", Query, writer, headers = WrongMd5), 400, "BadDigest")
    val long = UnreadBody()
    assertError(world.stream("PUT", Query, long, Some(65537)), 400, "MalformedXML")
    assert(long.reads == 0 && long.cancelled)
    assertOwnership(world, ObjectOwnership.BucketOwnerEnforced)

  test("BucketOwnerEnforced is refused while the bucket's ACL is not private"):
    val world = World()
    world.setBlock(PublicAccessBlock())
    assertEmpty(world.request("PUT", Query, document(ObjectOwnership.ObjectWriter)), 200)
    await(world.backend.putBucketAcl(PutBucketAclRequest(Authorize.Always, "bucket", CannedAcl.PublicRead)))
    assertError(world.request("PUT", Query, document(ObjectOwnership.BucketOwnerEnforced)), 400,
      "InvalidBucketAclWithObjectOwnership")
    assertOwnership(world, ObjectOwnership.ObjectWriter)

  test("another account and unsigned are AccessDenied, the body unread, and nothing changes"):
    val world = World()
    for (method, body) <- Calls do
      assertError(world.request(method, Query, body, creds = Other), 403, "AccessDenied", method)
      assert(ownership(world).contains(ObjectOwnership.BucketOwnerEnforced), method)
    val unread = UnreadBody()
    assertError(world.stream("PUT", Query, unread, Some(5), creds = Other), 403, "AccessDenied")
    assert(unread.reads == 0 && unread.cancelled)
    val handler = S3Handler(S3Config(), provider, world.backend, clock)
    for (method, _) <- Calls do
      val body = UnreadBody()
      val answer = send(handler, HttpRequest(method, "/bucket", Query, Headers("Content-Length" -> "5"), body))
      assertError(answer, 403, "AccessDenied", method)
      assert(body.reads == 0 && body.cancelled, method)
    assert(ownership(world).contains(ObjectOwnership.BucketOwnerEnforced))

  test("the expected owner counts, and a missing bucket is NoSuchBucket"):
    val world = World()
    for (method, body) <- Calls do
      assertError(world.request(method, Query, body, headers = WrongOwner), 403, "AccessDenied", method)
      assertError(world.request(method, Query, body, path = "/absent"), 404, "NoSuchBucket", method)
    assert(world.request("GET", Query, headers = RightOwner)._1.status == 200)

  /** A backend that keeps no ownership setting: it has the trait's defaults. */
  private class WithoutOwnership(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getBucketOwnership as _, putBucketOwnership as _, deleteBucketOwnership as _, putBucketAcl as _, *}

  test("a backend without the setting has none, after its check, and takes none"):
    val world = new World:
      override protected def served = WithoutOwnership(backend)
    assertNone(world)
    assertError(world.request("GET", Query, creds = Other), 403, "AccessDenied")
    assertError(world.request("GET", Query, path = "/absent"), 404, "NoSuchBucket")
    assertError(world.request("PUT", Query, document(ObjectOwnership.ObjectWriter)), 501, "NotImplemented")
    assertError(world.request("DELETE", Query), 501, "NotImplemented")
    assertError(world.request("PUT", "acl", headers = Seq("x-amz-acl" -> "private")), 501, "NotImplemented")
