package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.io.{ByteArrayOutputStream, PrintStream}
import java.time.{Clock, Instant, ZoneOffset}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

class S3HandlerSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10Z"), ZoneOffset.UTC)

  private def run(handler: S3Handler, method: String, path: String, query: String = ""): (HttpResponse, Array[Byte]) =
    val r = Await.result(handler.handle(HttpRequest(method, path, query, Headers.empty, ByteStream.empty)), 5.seconds)
    (r, Await.result(ByteStream.readAll(r.body, 1 << 20), 5.seconds))

  private val default = new S3Handler(S3Config(), clock)

  /** Runs `f` with System.err captured, so expected stack traces do not clutter the test output. */
  private def quietly[T](f: => T): T =
    val saved = System.err
    System.setErr(new PrintStream(new ByteArrayOutputStream()))
    try f
    finally System.setErr(saved)

  private class Failing(failure: => Future[HttpResponse]) extends S3Handler(S3Config(), clock):
    override protected def dispatch(request: S3Request, requestId: String): Future[HttpResponse] = failure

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
    val (_, body) = run(new S3Handler(S3Config("eu-west-3"), clock), "GET", "/b", "location")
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
