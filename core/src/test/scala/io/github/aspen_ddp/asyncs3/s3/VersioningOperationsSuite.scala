package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** GetBucketVersioning and PutBucketVersioning. */
class VersioningOperationsSuite extends AnyFunSuite with HandlerTesting:

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** `Creds` owns `bucket`; `Other` may read and write it. */
  private class World:
    val backend = InMemoryBackend(clock)
    private val handler = S3Handler(S3Config(), provider, backend, clock)
    await(backend.createBucket(CreateBucketRequest("bucket", Creds.account)))
    await(backend.setGrants("bucket", Map(Other.account -> Set(Permission.Read, Permission.Write))))

    def stream(method: String, path: String, body: ByteStream, length: Option[Long],
      creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
      send(handler, signed(method, path, "versioning", body = body, creds = creds,
        headers = Headers(length.toSeq.map(n => "Content-Length" -> n.toString)*)))

    def request(method: String, path: String = "/bucket", body: String = "",
      creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
      val bytes = body.getBytes(UTF_8)
      stream(method, path, ByteStream(bytes), Some(bytes.length.toLong), creds)

    def versioning: Option[BucketVersioning] =
      await(backend.getBucketVersioning(GetBucketVersioningRequest(Authorize.Always, "bucket")))

    /** The `Status` that GET shows, `None` for an empty document. */
    def got(creds: Credentials = Creds): Option[String] =
      val (r, body) = request("GET", creds = creds)
      assert(r.status == 200)
      assert(r.headers.get("Content-Type").contains("application/xml"))
      val doc = TestXml.parse(body)
      assert(doc.getLocalName == "VersioningConfiguration" && doc.getNamespaceURI == XmlWriter.S3Namespace)
      val status = TestXml.child(doc, "Status")
      assert(doc.getChildNodes.getLength == status.size)
      status

  private def document(content: String): String = s"<VersioningConfiguration>$content</VersioningConfiguration>"
  private def status(value: String): String = s"<Status>$value</Status>"

  private def assertError(answer: (HttpResponse, Array[Byte]), status: Int, code: String, clue: String = ""): Unit =
    assert(answer._1.status == status, clue)
    assert(TestXml.child(TestXml.parse(answer._2), "Code").contains(code), clue)

  private def assertOk(answer: (HttpResponse, Array[Byte])): Unit =
    assert(answer._1.status == 200, String(answer._2, UTF_8))
    assert(answer._2.isEmpty)

  test("a new bucket has an empty VersioningConfiguration, and what is put is shown"):
    val world = World()
    assert(world.got().isEmpty && world.versioning.isEmpty)
    for value <- Seq(BucketVersioning.Enabled, BucketVersioning.Suspended, BucketVersioning.Enabled) do
      assertOk(world.request("PUT", body = document(status(value.toString))))
      assert(world.got().contains(value.toString))
      assert(world.versioning.contains(value))

  test("a document without a Status is IllegalVersioningConfigurationException"):
    val world = World()
    for body <- Seq(document(""), "<VersioningConfiguration/>", document("<MfaDelete>Disabled</MfaDelete>")) do
      assertError(world.request("PUT", body = body), 400, "IllegalVersioningConfigurationException", body)
    assert(world.versioning.isEmpty)

  test("anything else in the document is MalformedXML"):
    val world = World()
    val enabled = status("Enabled")
    for body <- Seq(document(status("enabled")), document(status("")), document(status(" Enabled ")),
        document(enabled + "<Other/>"), document(enabled + enabled), document(enabled + "text"),
        document("<Status><Enabled/></Status>"), document(enabled + "<MfaDelete>disabled</MfaDelete>"),
        document("""<Status x="1">Enabled</Status>"""), s"<Versioning>$enabled</Versioning>", "", "not XML") do
      assertError(world.request("PUT", body = body), 400, "MalformedXML", body)
    assert(world.versioning.isEmpty)

  test("MfaDelete Disabled is taken, and Enabled is NotImplemented"):
    val world = World()
    def put(mfa: String) =
      world.request("PUT", body = document(status("Enabled") + s"<MfaDelete>$mfa</MfaDelete>"))
    assertError(put("Enabled"), 501, "NotImplemented")
    assert(world.versioning.isEmpty)
    assertOk(put("Disabled"))
    assert(world.versioning.contains(BucketVersioning.Enabled))

  test("a caller with every grant may get the setting and not put it, its body unread"):
    val world = World()
    assertOk(world.request("PUT", body = document(status("Suspended"))))
    assert(world.got(Other).contains("Suspended"))
    val body = UnreadBody()
    assertError(world.stream("PUT", "/bucket", body, Some(5), Other), 403, "AccessDenied")
    assert(body.reads == 0 && body.cancelled)
    assert(world.versioning.contains(BucketVersioning.Suspended))

  test("a missing bucket is NoSuchBucket, its body unread"):
    val world = World()
    assertError(world.request("GET", "/absent"), 404, "NoSuchBucket")
    val body = UnreadBody()
    assertError(world.stream("PUT", "/absent", body, Some(5)), 404, "NoSuchBucket")
    assert(body.reads == 0 && body.cancelled)

  test("a body over 64 KiB is MalformedXML"):
    val world = World()
    val bytes = document(status("Enabled")).padTo(65536, ' ')
    assertError(world.request("PUT", body = bytes + " "), 400, "MalformedXML")
    assert(world.versioning.isEmpty)
    assertOk(world.request("PUT", body = bytes))

  /** A backend that keeps no versioning: it has the trait's defaults. */
  private class WithoutVersioning(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getBucketVersioning as _, putBucketVersioning as _, *}

  test("a backend without versioning has none, after its check, and takes none"):
    val inner = InMemoryBackend(clock)
    await(inner.createBucket(CreateBucketRequest("bucket", Creds.account)))
    val handler = S3Handler(S3Config(), provider, WithoutVersioning(inner), clock)
    def request(method: String, path: String = "/bucket", creds: Credentials = Creds, body: String = "") =
      send(handler, signed(method, path, "versioning", body = ByteStream(body.getBytes(UTF_8)), creds = creds,
        headers = Headers("Content-Length" -> body.length.toString)))
    val (r, got) = request("GET")
    assert(r.status == 200 && TestXml.parse(got).getChildNodes.getLength == 0)
    assertError(request("GET", creds = Other), 403, "AccessDenied")
    assertError(request("GET", "/absent"), 404, "NoSuchBucket")
    assertError(request("PUT", body = document(status("Enabled"))), 501, "NotImplemented")
