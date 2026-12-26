package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** GetBucketCors, PutBucketCors and DeleteBucketCors: the bucket owner's alone. */
class CorsOperationsSuite extends AnyFunSuite with HandlerTesting:

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** `Creds` owns `bucket`; `Other` may read and write it. */
  private class World:
    val backend = InMemoryBackend(clock)
    private val handler = S3Handler(S3Config(), provider, backend, clock)
    await(backend.createBucket(CreateBucketRequest("bucket", Creds.account)))
    await(backend.setGrants("bucket", Map(Other.account -> Set(Permission.Read, Permission.Write))))

    def stream(method: String, path: String, headers: Seq[(String, String)], body: ByteStream,
      length: Option[Long], creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
      send(handler, signed(method, path, "cors", body = body, creds = creds,
        headers = Headers((headers ++ length.map(n => "Content-Length" -> n.toString))*)))

    def request(method: String, path: String = "/bucket", headers: Seq[(String, String)] = Nil, body: String = "",
      creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
      val bytes = body.getBytes(UTF_8)
      stream(method, path, headers, ByteStream(bytes), Some(bytes.length.toLong), creds)

    def put(rules: CorsConfiguration): (HttpResponse, Array[Byte]) =
      request("PUT", body = document(rules))

    def rules: Option[CorsConfiguration] =
      await(backend.getBucketCors(GetBucketCorsRequest(Authorize.Always, "bucket")))

  /** A body of which nothing may be read. */
  private class UnreadBody extends ByteStream:
    @volatile var reads = 0
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      reads += 1
      Future.successful(None)
    def cancel(): Unit = cancelled = true

  private val First = CorsConfiguration(Vector(
    CorsRule(Vector("PUT", "GET"), Vector("https://a.example", "https://b.example"), Vector("x-amz-*", "Content-Type"),
      Vector("ETag"), Some(3000), Some("uploads")),
    CorsRule(Vector("HEAD"), Vector("*"))))
  private val Second = CorsConfiguration(Vector(CorsRule(Vector("DELETE"), Vector("https://c.example"))))

  private def document(rules: CorsConfiguration): String = String(CorsDocument.render(rules), UTF_8)

  private def assertError(answer: (HttpResponse, Array[Byte]), status: Int, code: String, clue: String = ""): Unit =
    assert(answer._1.status == status, clue)
    assert(TestXml.child(TestXml.parse(answer._2), "Code").contains(code), clue)

  private def assertEmpty(answer: (HttpResponse, Array[Byte]), status: Int): Unit =
    assert(answer._1.status == status, String(answer._2, UTF_8))
    assert(answer._2.isEmpty)

  private def assertNoRules(answer: (HttpResponse, Array[Byte])): Unit =
    assertError(answer, 404, "NoSuchCORSConfiguration")
    val error = TestXml.parse(answer._2)
    assert(TestXml.child(error, "Message").contains("The CORS configuration does not exist"))
    assert(TestXml.child(error, "BucketName").contains("bucket"))

  test("rules are put, got and deleted"):
    val world = World()
    def got(): CorsConfiguration =
      val (r, body) = world.request("GET")
      assert(r.status == 200)
      assert(r.headers.get("Content-Type").contains("application/xml"))
      CorsDocument.parse(body).toOption.get
    assertNoRules(world.request("GET"))
    assertEmpty(world.put(First), 200)
    assert(got() == First)
    assertEmpty(world.put(Second), 200)
    assert(got() == Second)
    assertEmpty(world.request("DELETE"), 204)
    assertNoRules(world.request("GET"))
    assertEmpty(world.request("DELETE"), 204)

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
    val right = Seq("x-amz-expected-bucket-owner" -> Creds.account.toString)
    assert(world.request("GET", headers = right)._1.status == 200)

  test("a missing bucket is NoSuchBucket"):
    val world = World()
    for (method, body) <- Seq("GET" -> "", "PUT" -> document(First), "DELETE" -> "") do
      assertError(world.request(method, "/absent", body = body), 404, "NoSuchBucket", method)

  test("a body of 65536 bytes is taken, one more is MalformedXML, declared or not"):
    for declared <- Seq(true, false) do
      val world = World()
      def put(size: Int): (HttpResponse, Array[Byte]) =
        val bytes = document(First).padTo(size, ' ').getBytes(UTF_8)
        world.stream("PUT", "/bucket", Nil, ByteStream(bytes), Option.when(declared)(bytes.length.toLong))
      assertError(put(65537), 400, "MalformedXML", s"declared=$declared")
      assert(world.rules.isEmpty)
      assertEmpty(put(65536), 200)
      assert(world.rules.contains(First))

  test("a body declared too long is refused unread"):
    val body = UnreadBody()
    assertError(World().stream("PUT", "/bucket", Nil, body, Some(65537)), 400, "MalformedXML")
    assert(body.reads == 0 && body.cancelled)

  test("a refused PUT reads no body"):
    for (path, creds, status, code) <- Seq(("/bucket", Other, 403, "AccessDenied"),
        ("/absent", Creds, 404, "NoSuchBucket")) do
      val body = UnreadBody()
      assertError(World().stream("PUT", path, Nil, body, Some(5), creds), status, code)
      assert(body.reads == 0 && body.cancelled, path)

  test("a body that is refused changes nothing"):
    val world = World()
    assertEmpty(world.put(First), 200)
    assertError(world.request("PUT", body = "<CORSConfiguration/>"), 400, "MalformedXML")
    assert(world.rules.contains(First))

  test("a bad Content-MD5 changes nothing"):
    val world = World()
    assertEmpty(world.put(First), 200)
    val wrong = Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest("x".getBytes(UTF_8)))
    val answer = world.request("PUT", headers = Seq("Content-MD5" -> wrong), body = document(Second))
    assertError(answer, 400, "BadDigest")
    assert(world.rules.contains(First))

  /** A backend that keeps no CORS rules: it has the trait's defaults. */
  private class WithoutCors(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getBucketCors as _, putBucketCors as _, deleteBucketCors as _, *}

  test("a backend without CORS has no rules, after its check, and takes none"):
    val inner = InMemoryBackend(clock)
    await(inner.createBucket(CreateBucketRequest("bucket", Creds.account)))
    val handler = S3Handler(S3Config(), provider, WithoutCors(inner), clock)
    def request(method: String, path: String = "/bucket", creds: Credentials = Creds, body: String = "") =
      send(handler, signed(method, path, "cors", body = ByteStream(body.getBytes(UTF_8)), creds = creds,
        headers = Headers("Content-Length" -> body.length.toString)))
    assertNoRules(request("GET"))
    assertError(request("GET", creds = Other), 403, "AccessDenied")
    assertError(request("GET", "/absent"), 404, "NoSuchBucket")
    assertError(request("PUT", body = document(First)), 501, "NotImplemented")
    assertError(request("DELETE"), 501, "NotImplemented")
