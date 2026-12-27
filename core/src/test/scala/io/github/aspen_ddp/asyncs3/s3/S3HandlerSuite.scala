package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{Anonymous, CredentialProvider, Credentials, SigV4, TestSigner}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import io.github.aspen_ddp.asyncs3.storage.{CreateBucketRequest, InMemoryBackend}
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.time.{Clock, Instant, ZoneOffset}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

class S3HandlerSuite extends AnyFunSuite with HandlerTesting:

  /** A backend holding bucket `b`, owned by `Creds`. */
  private def withBucket(): InMemoryBackend =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("b", Creds.account)), 5.seconds)
    backend

  private val default = new S3Handler(S3Config(), provider, withBucket(), clock)

  private class Failing(failure: => Future[HttpResponse]) extends S3Handler(S3Config(), provider, withBucket(), clock):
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
    val (_, body) = run(new S3Handler(S3Config("eu-west-3"), provider, withBucket(), clock), "GET", "/b", "location", region = "eu-west-3")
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

  test("operations outside Phase 1 are 501 NotImplemented"):
    val (r, body) = run(default, "GET", "/b", "website")
    assert(r.status == 501)
    val doc = TestXml.parse(body)
    assert(TestXml.child(doc, "Code").contains("NotImplemented"))
    assert(TestXml.child(doc, "Message").exists(_.contains("website")))
    assert(TestXml.child(doc, "Resource").contains("/b"))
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
    assert(r.status == 404) // NoSuchKey
    assert(body.isEmpty)
    assert(r.headers.get("x-amz-request-id").isDefined)

  test("a non-S3 failure from dispatch is a 500 InternalError"):
    for h <- Seq(Failing(Future.failed(new RuntimeException("boom"))), Failing(throw new RuntimeException("boom"))) do
      val ((r, body), _) = CapturedErr(run(h, "GET", "/b/k"))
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

  test("dispatch receives the access key id, its account and the request id"):
    @volatile var seen: Option[RequestContext] = None
    val h = new S3Handler(S3Config(), provider, withBucket(), clock):
      override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
        seen = Some(context)
        Future.successful(HttpResponse(200))
    val (r, _) = run(h, "GET", "/b/k")
    assert(r.status == 200)
    assert(seen.flatMap(_.accessKeyId).contains(Creds.accessKeyId))
    assert(seen.map(_.account).contains(Creds.account))
    assert(seen.map(_.requester).contains(Creds.account))
    assert(seen.map(_.requestId) == r.headers.get("x-amz-request-id"))

  test("dispatch of an unsigned request receives nobody, who is no account"):
    @volatile var seen: Option[RequestContext] = None
    val h = new S3Handler(S3Config(), provider, withBucket(), clock):
      override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
        seen = Some(context)
        Future.successful(HttpResponse(200))
    val (r, _) = send(h, HttpRequest("GET", "/b/k", "", Headers("Content-Length" -> "0"), ByteStream.empty))
    assert(r.status == 200)
    val context = seen.get
    assert(context.requester == Anonymous && context.accessKeyId.isEmpty && context.contentLength.contains(0L))
    assert(context.requestId == r.headers.get("x-amz-request-id").get)
    assert(intercept[S3Error](context.account) == S3Error.AccessDenied())

  private class ReadsBody extends S3Handler(S3Config(), provider, withBucket(), clock):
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
    val (r, body) = send(default, HttpRequest("PATCH", "/b", "", Headers.empty, ByteStream.empty))
    assert(r.status == 403)
    assert(code(body).contains("AccessDenied"))

  test("an OPTIONS request is a preflight, not authenticated: without an Origin it is 400 BadRequest"):
    val (r, body) = send(default, HttpRequest("OPTIONS", "/b", "", Headers.empty, ByteStream.empty))
    assert(r.status == 400)
    assert(code(body).contains("BadRequest"))

  /** Reads the body to its end and answers with what `context` says about it. */
  private class Digests extends S3Handler(S3Config(), provider, withBucket(), clock):
    override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
      for
        bytes <- ByteStream.readAll(request.http.body, 1 << 20)
        d <- context.digests
      yield
        val text = s"${bytes.length} ${d.md5Hex} ${d.checksumBase64.getOrElse("-")} ${context.contentLength.getOrElse(-1)}"
        val out = text.getBytes(UTF_8)
        HttpResponse(200, Headers.empty, ByteStream(out), Some(out.length.toLong))

  private def put(body: Array[Byte], payload: String, headers: (String, String)*): (HttpResponse, String) =
    val (r, out) = send(Digests(), signed("PUT", "/b/k", payload = payload, body = ByteStream(body),
      headers = Headers(headers*)))
    (r, new String(out, UTF_8))

  private val Digits = "123456789".getBytes(UTF_8)
  private val DigitsMd5 = "25f9e794323b453885f5181f1b624d0b"

  test("a header checksum is verified, and dispatch gets the digests and the length"):
    val (r, out) = put(Digits, SigV4.UnsignedPayload, "Content-Length" -> "9", "x-amz-checksum-crc32" -> "y/Q5Jg==")
    assert(r.status == 200, out)
    assert(out == s"9 $DigitsMd5 y/Q5Jg== 9")

  test("a wrong header checksum is 400 BadDigest"):
    val (r, out) = put(Digits, SigV4.UnsignedPayload, "x-amz-checksum-crc32" -> "AAAAAA==")
    assert(r.status == 400)
    assert(code(out.getBytes(UTF_8)).contains("BadDigest"))

  test("a malformed Content-MD5 is 400 InvalidDigest"):
    val (r, out) = put(Digits, SigV4.UnsignedPayload, "Content-MD5" -> "nope")
    assert(r.status == 400)
    assert(code(out.getBytes(UTF_8)).contains("InvalidDigest"))

  private def unsignedTrailer(value: String) =
    val body = TestSigner.awsChunked(Seq(Digits.take(4), Digits.drop(4)), None, Some("x-amz-checksum-crc64nvme" -> value))
    put(body, "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "Content-Length" -> body.length.toString,
      "Content-Encoding" -> "aws-chunked", "x-amz-decoded-content-length" -> "9",
      "x-amz-trailer" -> "x-amz-checksum-crc64nvme")

  test("an aws-chunked body with a trailing checksum is decoded and verified"):
    val (r, out) = unsignedTrailer("rosUhgp5mIg=")
    assert(r.status == 200, out)
    assert(out == s"9 $DigitsMd5 rosUhgp5mIg= 9")

  test("a wrong trailing checksum is 400 BadDigest"):
    val (r, out) = unsignedTrailer("AAAAAAAAAAA=")
    assert(r.status == 400)
    assert(code(out.getBytes(UTF_8)).contains("BadDigest"))

  /** A body that records whether it was cancelled. */
  private class Recording extends ByteStream:
    @volatile var cancelled = false
    def read(): Future[Option[java.nio.ByteBuffer]] = Future.successful(None)
    def cancel(): Unit = cancelled = true

  test("a request refused before or by dispatch has its body cancelled"):
    val unsigned = Recording()
    assert(send(default, HttpRequest("PUT", "/b/k", "", Headers("Host" -> "x"), unsigned))._1.status == 403)
    val badDigest = Recording()
    assert(send(default, signed("PUT", "/b/k", body = badDigest, headers = Headers("Content-MD5" -> "bad")))._1.status == 400)
    val badKey = Recording()
    assert(send(default, signed("PUT", "/b/" + "k" * 1025, body = badKey))._1.status == 400)
    val unimplemented = Recording()
    assert(send(default, signed("PUT", "/b/k", "retention", body = unimplemented))._1.status == 501)
    assert(Seq(unsigned, badDigest, badKey, unimplemented).forall(_.cancelled))
