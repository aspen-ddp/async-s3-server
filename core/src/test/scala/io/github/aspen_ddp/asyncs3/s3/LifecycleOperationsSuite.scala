package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** GetBucketLifecycleConfiguration, PutBucketLifecycleConfiguration and DeleteBucketLifecycle: the bucket
  * owner's alone.
  */
class LifecycleOperationsSuite extends AnyFunSuite with HandlerTesting:

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** `Creds` owns `bucket`; `Other` may read and write it. */
  private class World:
    val backend = InMemoryBackend(clock)
    private val handler = S3Handler(S3Config(), provider, backend, clock)
    await(backend.createBucket(CreateBucketRequest("bucket", Creds.account)))
    await(backend.setGrants("bucket", Map(Other.account -> Set(Permission.Read, Permission.Write))))

    def stream(method: String, path: String, headers: Seq[(String, String)], body: ByteStream,
      length: Option[Long], creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
      send(handler, signed(method, path, "lifecycle", body = body, creds = creds,
        headers = Headers((headers ++ length.map(n => "Content-Length" -> n.toString))*)))

    def request(method: String, path: String = "/bucket", headers: Seq[(String, String)] = Nil, body: String = "",
      creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
      val bytes = body.getBytes(UTF_8)
      stream(method, path, headers, ByteStream(bytes), Some(bytes.length.toLong), creds)

    def put(rules: LifecycleConfiguration, headers: Seq[(String, String)] = Nil): (HttpResponse, Array[Byte]) =
      request("PUT", headers = headers, body = document(rules))

    def rules: Option[LifecycleConfiguration] =
      await(backend.getBucketLifecycle(GetBucketLifecycleRequest(Authorize.Always, "bucket")))

  private val First = LifecycleConfiguration(Vector(
    LifecycleRule("logs", enabled = true, LifecycleFilter(prefix = Some("logs/")), Some(LifecycleExpiration.Days(7))),
    LifecycleRule("uploads", enabled = false, LifecycleFilter(), abortUploadsAfterDays = Some(2))))
  private val Second = LifecycleConfiguration(Vector(
    LifecycleRule("old form", enabled = true, LifecycleFilter(prefix = Some("tmp/"), inRule = true),
      Some(LifecycleExpiration.Days(1)))))

  private def document(rules: LifecycleConfiguration): String = String(LifecycleDocument.render(rules), UTF_8)

  private def assertError(answer: (HttpResponse, Array[Byte]), status: Int, code: String, clue: String = ""): Unit =
    assert(answer._1.status == status, clue)
    assert(TestXml.child(TestXml.parse(answer._2), "Code").contains(code), clue)

  private def assertEmpty(answer: (HttpResponse, Array[Byte]), status: Int): Unit =
    assert(answer._1.status == status, String(answer._2, UTF_8))
    assert(answer._2.isEmpty)

  private def assertNoRules(answer: (HttpResponse, Array[Byte])): Unit =
    assertError(answer, 404, "NoSuchLifecycleConfiguration")
    val error = TestXml.parse(answer._2)
    assert(TestXml.child(error, "Message").contains("The lifecycle configuration does not exist"))
    assert(TestXml.child(error, "BucketName").contains("bucket"))

  test("rules are put, got and deleted"):
    val world = World()
    def got(): String =
      val (r, body) = world.request("GET")
      assert(r.status == 200)
      assert(r.headers.get("Content-Type").contains("application/xml"))
      String(body, UTF_8)
    assertNoRules(world.request("GET"))
    assertEmpty(world.put(First), 200)
    assert(got() == document(First))
    assertEmpty(world.put(Second), 200)
    assert(got() == document(Second))
    assertEmpty(world.request("DELETE"), 204)
    assertNoRules(world.request("GET"))
    assertEmpty(world.request("DELETE"), 204)

  test("rules without an id get different ones of 32 hex characters, which stay"):
    val world = World()
    val rule = "<Rule><Prefix/><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule>"
    assertEmpty(world.request("PUT", body = s"<LifecycleConfiguration>$rule$rule</LifecycleConfiguration>"), 200)
    val ids = world.rules.get.rules.map(_.id)
    assert(ids.distinct.size == 2 && ids.forall(_.matches("[0-9a-f]{32}")), ids)
    assert(String(world.request("GET")._2, UTF_8) == document(world.rules.get))

  test("a grant allows none of the three"):
    val world = World()
    assertEmpty(world.put(First), 200)
    for (method, body) <- Seq("GET" -> "", "PUT" -> document(Second), "DELETE" -> "") do
      assertError(world.request(method, body = body, creds = Other), 403, "AccessDenied", method)
      assert(world.rules.contains(First), method)

  test("the expected owner counts"):
    val world = World()
    assertEmpty(world.put(First), 200)
    val wrong = Seq("x-amz-expected-bucket-owner" -> Other.account.toString)
    for (method, body) <- Seq("GET" -> "", "PUT" -> document(Second), "DELETE" -> "") do
      assertError(world.request(method, headers = wrong, body = body), 403, "AccessDenied", method)
      assert(world.rules.contains(First), method)

  test("a missing bucket is NoSuchBucket"):
    val world = World()
    for (method, body) <- Seq("GET" -> "", "PUT" -> document(First), "DELETE" -> "") do
      assertError(world.request(method, "/absent", body = body), 404, "NoSuchBucket", method)

  test("x-amz-transition-default-minimum-object-size changes nothing"):
    val world = World()
    for value <- Seq("varies_by_storage_class", "all_storage_classes_128K", "nonsense") do
      assertEmpty(world.put(First, Seq("x-amz-transition-default-minimum-object-size" -> value)), 200)
      assert(world.rules.contains(First), value)

  test("a body of 512 KiB is taken, one more byte is MalformedXML, declared or not"):
    for declared <- Seq(true, false) do
      val world = World()
      def put(size: Int): (HttpResponse, Array[Byte]) =
        val bytes = document(First).padTo(size, ' ').getBytes(UTF_8)
        world.stream("PUT", "/bucket", Nil, ByteStream(bytes), Option.when(declared)(bytes.length.toLong))
      assertError(put(512 * 1024 + 1), 400, "MalformedXML", s"declared=$declared")
      assert(world.rules.isEmpty)
      assertEmpty(put(512 * 1024), 200)
      assert(world.rules.contains(First))

  test("a refused PUT reads no body"):
    for (path, creds, length, status, code) <- Seq(("/bucket", Other, 5, 403, "AccessDenied"),
        ("/absent", Creds, 5, 404, "NoSuchBucket"), ("/bucket", Creds, 512 * 1024 + 1, 400, "MalformedXML")) do
      val body = UnreadBody()
      assertError(World().stream("PUT", path, Nil, body, Some(length), creds), status, code)
      assert(body.reads == 0 && body.cancelled, path)

  test("a body that is refused changes nothing"):
    val world = World()
    assertEmpty(world.put(First), 200)
    assertError(world.request("PUT", body = "<LifecycleConfiguration/>"), 400, "MalformedXML")
    val wrong = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest("x".getBytes(UTF_8)))
    assertError(world.put(Second, Seq("Content-MD5" -> wrong)), 400, "BadDigest")
    assert(world.rules.contains(First))

  /** A backend that keeps no lifecycle rules: it has the trait's defaults. */
  private class WithoutLifecycle(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getBucketLifecycle as _, putBucketLifecycle as _, deleteBucketLifecycle as _, *}

  test("a backend without lifecycle rules has none, after its check, and takes none"):
    val inner = InMemoryBackend(clock)
    await(inner.createBucket(CreateBucketRequest("bucket", Creds.account)))
    val handler = S3Handler(S3Config(), provider, WithoutLifecycle(inner), clock)
    def request(method: String, path: String = "/bucket", creds: Credentials = Creds, body: String = "") =
      send(handler, signed(method, path, "lifecycle", body = ByteStream(body.getBytes(UTF_8)), creds = creds,
        headers = Headers("Content-Length" -> body.length.toString)))
    assertNoRules(request("GET"))
    assertError(request("GET", creds = Other), 403, "AccessDenied")
    assertError(request("GET", "/absent"), 404, "NoSuchBucket")
    assertError(request("PUT", body = document(First)), 501, "NotImplemented")
    assertError(request("DELETE"), 501, "NotImplemented")
