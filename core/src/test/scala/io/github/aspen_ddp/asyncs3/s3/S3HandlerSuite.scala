package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{CredentialProvider, Credentials, SigV4, TestSigner}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.io.{ByteArrayOutputStream, PrintStream}
import java.time.{Clock, Instant, ZoneOffset}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

class S3HandlerSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10Z"), ZoneOffset.UTC)

  private val Creds = Credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
  private val provider = CredentialProvider.static(Creds)

  /** A request signed with `Creds`. A path that cannot be decoded is signed as `/` and then put back. */
  private def signed(method: String, path: String, query: String = "", region: String = "us-east-1",
    at: Instant = clock.instant(), payload: String = SigV4.UnsignedPayload,
    body: ByteStream = ByteStream.empty): HttpRequest =
    val canSign = SigV4.canonicalUri(path).isDefined
    val r = HttpRequest(method, if canSign then path else "/", query, Headers.empty, body)
    TestSigner.sign(r, Creds, region, at, payload).copy(rawPath = path)

  private def send(handler: S3Handler, request: HttpRequest): (HttpResponse, Array[Byte]) =
    val r = Await.result(handler.handle(request), 5.seconds)
    (r, Await.result(ByteStream.readAll(r.body, 1 << 20), 5.seconds))

  private def run(handler: S3Handler, method: String, path: String, query: String = "",
    region: String = "us-east-1"): (HttpResponse, Array[Byte]) =
    send(handler, signed(method, path, query, region))

  private val default = new S3Handler(S3Config(), provider, clock)

  /** Runs `f` with System.err captured, so expected stack traces do not clutter the test output. */
  private def quietly[T](f: => T): T =
    val saved = System.err
    System.setErr(new PrintStream(new ByteArrayOutputStream()))
    try f
    finally System.setErr(saved)

  private class Failing(failure: => Future[HttpResponse]) extends S3Handler(S3Config(), provider, clock):
    override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] = failure

  test("GetBucketLocation in us-east-1 is an empty constraint"):
    val (r, body) = run(default, "GET", "/b", "location")
    assert(r.status == 200)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    assert(r.contentLength.contains(body.length.toLong))
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "LocationConstraint")
    assert(doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(doc.getTextContent == "")

  test("GetBucketLocation in another region names it"):
    val (_, body) = run(new S3Handler(S3Config("eu-west-3"), provider, clock), "GET", "/b", "location", region = "eu-west-3")
    assert(TestXml.parse(body).getTextContent == "eu-west-3")

  test("every response has a request id, id-2 and Date"):
    val ids = for (m, p, q) <- Seq(("GET", "/b", "location"), ("GET", "/b/k", "")) yield
      val (r, _) = run(default, m, p, q)
      val id = r.headers.get("x-amz-request-id").get
      assert(id.matches("[0-9A-F]{16}"))
      assert(r.headers.get("x-amz-id-2").exists(_.nonEmpty))
      assert(r.headers.get("Date").contains("Sun, 06 Dec 2026 08:09:10 GMT"))
      id
    assert(ids.distinct.size == 2)

  test("an error document's HostId is the x-amz-id-2 header"):
    val (r, body) = run(default, "GET", "/b/k")
    assert(TestXml.child(TestXml.parse(body), "HostId") == r.headers.get("x-amz-id-2"))

  test("unimplemented Phase 1 operations are 501 NotImplemented naming the operation"):
    val (r, body) = run(default, "GET", "/b/k")
    assert(r.status == 501)
    val doc = TestXml.parse(body)
    assert(TestXml.child(doc, "Code").contains("NotImplemented"))
    assert(TestXml.child(doc, "Message").exists(_.contains("GetObject")))
    assert(TestXml.child(doc, "Resource").contains("/b/k"))
    assert(TestXml.child(doc, "RequestId") == r.headers.get("x-amz-request-id"))

  test("routing errors are rendered"):
    val (r1, b1) = run(default, "GET", "/b/%zz")
    assert(r1.status == 400)
    assert(TestXml.child(TestXml.parse(b1), "Code").contains("InvalidURI"))
    val (r2, b2) = run(default, "PATCH", "/b/k")
    assert(r2.status == 405)
    val doc = TestXml.parse(b2)
    assert(TestXml.child(doc, "Method").contains("PATCH"))
    assert(TestXml.child(doc, "ResourceType").contains("OBJECT"))
    assert(r2.headers.get("x-amz-request-id").isDefined)

  test("HEAD errors have no body"):
    val (r, body) = run(default, "HEAD", "/b/k")
    assert(r.status == 501)
    assert(body.isEmpty)
    assert(r.headers.get("x-amz-request-id").isDefined)

  test("a non-S3 failure from dispatch is a 500 InternalError"):
    for h <- Seq(Failing(Future.failed(new RuntimeException("boom"))), Failing(throw new RuntimeException("boom"))) do
      val (r, body) = quietly(run(h, "GET", "/b/k"))
      assert(r.status == 500)
      assert(TestXml.child(TestXml.parse(body), "Code").contains("InternalError"))
      assert(!new String(body, "UTF-8").contains("boom"))

  test("an S3Error from dispatch is rendered as itself"):
    val (r, body) = run(Failing(Future.failed(S3Error.NoSuchKey("k"))), "GET", "/b/k")
    assert(r.status == 404)
    val doc = TestXml.parse(body)
    assert(TestXml.child(doc, "Code").contains("NoSuchKey"))
    assert(TestXml.child(doc, "Key").contains("k"))

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  test("an unsigned request is 403 AccessDenied"):
    val (r, body) = send(default, HttpRequest("GET", "/b", "location", Headers.empty, ByteStream.empty))
    assert(r.status == 403)
    assert(code(body).contains("AccessDenied"))
    assert(TestXml.child(TestXml.parse(body), "Resource").contains("/b"))
    assert(r.headers.get("x-amz-request-id").isDefined)
    assert(r.headers.get("x-amz-id-2").isDefined)
    assert(r.headers.get("Date").isDefined)
    val (h, hb) = send(default, HttpRequest("HEAD", "/b", "location", Headers.empty, ByteStream.empty))
    assert(h.status == 403)
    assert(hb.isEmpty)

  test("a tampered signature is 403 SignatureDoesNotMatch"):
    val r = signed("GET", "/b", "location")
    val auth = r.headers.get("Authorization").get
    val tampered = r.copy(headers = r.headers.set("Authorization", auth.dropRight(1) + (if auth.last == '0' then "1" else "0")))
    val (resp, body) = send(default, tampered)
    assert(resp.status == 403)
    assert(code(body).contains("SignatureDoesNotMatch"))

  test("a request signed 16 minutes early is RequestTimeTooSkewed, with the server's Date"):
    val (r, body) = send(default, signed("GET", "/b", "location", at = clock.instant().minusSeconds(16 * 60)))
    assert(r.status == 403)
    assert(code(body).contains("RequestTimeTooSkewed"))
    assert(r.headers.get("Date").contains("Sun, 06 Dec 2026 08:09:10 GMT"))

  test("dispatch receives the access key id and the request id"):
    @volatile var seen: Option[RequestContext] = None
    val h = new S3Handler(S3Config(), provider, clock):
      override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
        seen = Some(context)
        Future.successful(HttpResponse(200))
    val (r, _) = run(h, "GET", "/b/k")
    assert(r.status == 200)
    assert(seen.map(_.accessKeyId).contains(Creds.accessKeyId))
    assert(seen.map(_.requestId) == r.headers.get("x-amz-request-id"))

  private class ReadsBody extends S3Handler(S3Config(), provider, clock):
    @volatile var body: Option[String] = None
    override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
      ByteStream.readAll(request.http.body, 1024).map: bytes =>
        body = Some(new String(bytes, UTF_8))
        HttpResponse(200)

  test("a signed body is verified as dispatch reads it"):
    val hash = SigV4.sha256Hex("hello".getBytes(UTF_8))
    val good = ReadsBody()
    val (r1, _) = send(good, signed("PUT", "/b/k", payload = hash, body = ByteStream("hello".getBytes(UTF_8))))
    assert(r1.status == 200)
    assert(good.body.contains("hello"))
    val bad = ReadsBody()
    val (r2, body) = send(bad, signed("PUT", "/b/k", payload = hash, body = ByteStream("jello".getBytes(UTF_8))))
    assert(r2.status == 400)
    assert(code(body).contains("XAmzContentSHA256Mismatch"))
    assert(bad.body.isEmpty)

  test("authentication comes before routing"):
    val (r, body) = send(default, HttpRequest("OPTIONS", "/b", "", Headers.empty, ByteStream.empty))
    assert(r.status == 403)
    assert(code(body).contains("AccessDenied"))
