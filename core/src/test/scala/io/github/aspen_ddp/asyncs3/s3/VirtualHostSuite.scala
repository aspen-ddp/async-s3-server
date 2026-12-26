package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.Future

/** Virtual-hosted requests, header-signed and presigned, through the whole handler. */
class VirtualHostSuite extends AnyFunSuite with HandlerTesting:

  private val Endpoint = "s3.test"
  private val Bucket1 = "bkt1.s3.test"
  private val Bucket2 = "bkt2.s3.test"

  /** A handler with base domain `s3.test`, over an empty backend. */
  private def empty(publicEndpoint: Option[String] = None): S3Handler =
    new S3Handler(S3Config(publicEndpoint = publicEndpoint, baseDomains = Seq(Endpoint)), provider,
      InMemoryBackend(clock), clock)

  /** The same, holding buckets `bkt1` and `bkt2`. */
  private def handler(publicEndpoint: Option[String] = None): S3Handler =
    val h = empty(publicEndpoint)
    for bucket <- Seq("bkt1", "bkt2") do assert(call(h, "PUT", Endpoint, s"/$bucket")._1 == 200)
    h

  private def text(body: Array[Byte]): String = new String(body, UTF_8)

  private def child(body: String, name: String): Option[String] =
    TestXml.child(TestXml.parse(body.getBytes(UTF_8)), name)

  /** The status and body of a header-signed request to `host`. */
  private def call(h: S3Handler, method: String, host: String, path: String, query: String = "", body: String = "",
    headers: Seq[(String, String)] = Nil): (Int, String) =
    val all = Headers((Seq("Host" -> host, "Content-Length" -> body.length.toString) ++ headers)*)
    val (r, answer) = send(h, signed(method, path, query, body = ByteStream(body.getBytes(UTF_8)), headers = all))
    (r.status, text(answer))

  /** A request to `host` presigned with its `Host` signed, and an unsigned `Content-Length`. */
  private def presignedTo(method: String, host: String, path: String, query: String = "", body: String = "")
    : HttpRequest =
    val request = presigned(method, path, query, body = ByteStream(body.getBytes(UTF_8)),
      headers = Headers("Host" -> host))
    request.copy(headers = request.headers.add("Content-Length", body.length.toString))

  test("the bucket's operations by hostname"):
    val h = empty()
    assert(call(h, "PUT", Bucket1, "/")._1 == 200)
    assert(call(h, "HEAD", Endpoint, "/bkt1")._1 == 200)
    assert(call(h, "PUT", Bucket1, "/k", body = "hello")._1 == 200)
    assert(call(h, "GET", Bucket1, "/k") == (200, "hello"))
    val (listed, listing) = call(h, "GET", Bucket1, "/")
    assert(listed == 200 && listing.contains("<Name>bkt1</Name>") && listing.contains("<Key>k</Key>"))
    assert(call(h, "GET", Endpoint, "/bkt1/k") == (200, "hello"))
    val (all, buckets) = call(h, "GET", Endpoint, "/")
    assert(all == 200 && buckets.contains("ListAllMyBucketsResult") && buckets.contains("<Name>bkt1</Name>"))
    assert(call(h, "DELETE", Bucket1, "/k")._1 == 204)
    assert(call(h, "DELETE", Bucket1, "/")._1 == 204)
    assert(call(h, "HEAD", Endpoint, "/bkt1")._1 == 404)

  test("keys keep their slashes and encodings, presigned"):
    val h = handler()
    // The path sent by hostname, and another spelling of the same key.
    val paths = Seq("/a%20b" -> "/%61%20b", "/a+b" -> "/a%2Bb", "/a%2Fb" -> "/a/b", "//k" -> "/%2Fk",
      "/%C3%A9/%C3%BC" -> "/%C3%A9%2F%C3%BC")
    for (path, _) <- paths do
      val (r, body) = send(h, presignedTo("PUT", Bucket1, path, body = path))
      assert(r.status == 200, s"$path ${text(body)}")
    for (path, other) <- paths; spelling <- Seq(path, other) do
      assert(call(h, "GET", Endpoint, "/bkt1" + spelling) == (200, path), spelling)

  test("a path that begins with another bucket's name is a key of the hostname's bucket"):
    val h = handler()
    assert(send(h, presignedTo("PUT", Bucket1, "/bkt2/k", body = "hello"))._1.status == 200)
    assert(call(h, "GET", Endpoint, "/bkt1/bkt2/k") == (200, "hello"))
    assert(call(h, "GET", Endpoint, "/bkt2/k")._1 == 404)

  test("a copy by hostname names its source's bucket"):
    val h = handler()
    assert(call(h, "PUT", Bucket2, "/k", body = "hello")._1 == 200)
    val (status, body) = call(h, "PUT", Bucket1, "/copy", headers = Seq("x-amz-copy-source" -> "bkt2/k"))
    assert(status == 200, body)
    assert(call(h, "GET", Endpoint, "/bkt1/copy") == (200, "hello"))

  test("the hostname is signed"):
    val h = handler()
    for bucket <- Seq(Bucket1, Bucket2) do assert(call(h, "PUT", bucket, "/k", body = bucket)._1 == 200)
    val sent = presignedTo("GET", Bucket1, "/k")
    assert(text(send(h, sent)._2) == Bucket1)
    val (r, body) = send(h, sent.copy(headers = sent.headers.set("Host", Bucket2)))
    assert(r.status == 403 && child(text(body), "Code").contains("SignatureDoesNotMatch"))

  test("an error shows the path as sent"):
    val (status, body) = call(handler(), "GET", Bucket1, "/none")
    assert(status == 404 && child(body, "Code").contains("NoSuchKey"))
    assert(child(body, "Resource").contains("/none"))

  /** The `Location` a multipart upload of `k` completed by hostname answers. */
  private def completedLocation(h: S3Handler): Option[String] =
    val id = child(call(h, "POST", Bucket1, "/k", "uploads")._2, "UploadId").get
    val part = signed("PUT", "/k", s"partNumber=1&uploadId=$id", body = ByteStream("hello".getBytes(UTF_8)),
      headers = Headers("Host" -> Bucket1, "Content-Length" -> "5"))
    val etag = send(h, part)._1.headers.get("ETag").get
    val xml = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>" +
      s"<ETag>$etag</ETag></Part></CompleteMultipartUpload>"
    val (status, body) = call(h, "POST", Bucket1, "/k", s"uploadId=$id", xml)
    assert(status == 200, body)
    assert(call(h, "GET", Endpoint, "/bkt1/k") == (200, "hello"))
    child(body, "Location")

  test("Location is where the client can reach the object"):
    assert(completedLocation(handler()).contains("http://bkt1.s3.test/k"))
    assert(completedLocation(handler(Some("https://s3.public.example"))).contains("https://s3.public.example/bkt1/k"))

  test("a hostname no bucket could have"):
    for host <- Seq("b%41d.s3.test", "bkt1/k.s3.test", "b\u00e9.s3.test") do
      val (status, body) = call(handler(), "GET", host, "/k")
      assert(status == 400 && child(body, "Code").contains("InvalidURI"), host)

  test("a path that does not start with a slash is no key"):
    val h = handler()
    // Both spellings are signed alike, so this must not be taken for the key `/k`.
    for path <- Seq("%2Fk", "k") do
      for request <- Seq(presignedTo("PUT", Bucket1, path, body = "hello"),
        signed("PUT", path, headers = Headers("Host" -> Bucket1, "Content-Length" -> "0"))) do
        val (r, body) = send(h, request)
        assert(r.status == 400 && child(text(body), "Code").contains("InvalidURI"), path)
    val (status, listing) = call(h, "GET", Endpoint, "/bkt1")
    assert(status == 200 && !listing.contains("<Key>"))

  test("an empty path is the bucket"):
    val h = handler()
    assert(call(h, "PUT", Bucket1, "/k", body = "hello")._1 == 200)
    val (status, listing) = call(h, "GET", Bucket1, "")
    assert(status == 200 && listing.contains("<Name>bkt1</Name>") && listing.contains("<Key>k</Key>"))

  test("without base domains, the hostname means nothing"):
    val h = new S3Handler(S3Config(), provider, InMemoryBackend(clock), clock)
    assert(call(h, "PUT", Bucket1, "/bkt1")._1 == 200)
    assert(call(h, "PUT", Bucket1, "/bkt1/k", body = "hello")._1 == 200)
    assert(call(h, "GET", Bucket1, "/bkt1/k") == (200, "hello"))

  test("an operation sees the plain path and the URL's headers, and the request as received beside them"):
    @volatile var seen = Option.empty[S3Request]
    val h = new S3Handler(S3Config(baseDomains = Seq(Endpoint)), provider, InMemoryBackend(clock), clock):
      override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
        seen = Some(request)
        Future.successful(HttpResponse(200))
    // A path without its slash, as an adapter could hand on an empty one.
    for (path, plain) <- Seq("/k" -> "/bkt1/k", "/" -> "/bkt1/", "" -> "/bkt1/") do
      val sent = presignedTo("GET", Bucket1, path, "x-amz-meta-a=1")
      assert(send(h, sent)._1.status == 200)
      assert(seen.get.http.rawPath == plain)
      assert(seen.get.http.headers == sent.headers.add("x-amz-meta-a", "1"))
      assert(seen.get.received.eq(sent))
