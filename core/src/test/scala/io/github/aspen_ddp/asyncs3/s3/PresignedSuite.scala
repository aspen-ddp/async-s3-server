package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.SigV4
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CreateBucketRequest, DeletePublicAccessBlockRequest,
  InMemoryBackend, ObjectOwnership}
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** Presigned URLs through the whole handler. */
class PresignedSuite extends AnyFunSuite with HandlerTesting:

  /** A backend holding bucket `b`. */
  private def backend(): InMemoryBackend =
    val backend = InMemoryBackend(clock)
    Await.result(backend.createBucket(CreateBucketRequest("b", Creds.account)), 5.seconds)
    backend

  private def handler(): S3Handler = new S3Handler(S3Config(), provider, backend(), clock)

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  private def text(body: Array[Byte]): String = new String(body, UTF_8)

  private def putRequest(path: String, query: String = "", body: String = "hello"): HttpRequest =
    withHeader(presigned("PUT", path, query, body = ByteStream(body.getBytes(UTF_8))),
      "Content-Length", body.length.toString)

  private def put(h: S3Handler, path: String, query: String = "", body: String = "hello")
    : (HttpResponse, Array[Byte]) =
    send(h, putRequest(path, query, body))

  private def get(h: S3Handler, path: String, query: String = ""): (HttpResponse, Array[Byte]) =
    send(h, presigned("GET", path, query))

  /** `request` with a header its signature does not cover. */
  private def withHeader(request: HttpRequest, name: String, value: String): HttpRequest =
    request.copy(headers = request.headers.add(name, value))

  test("a presigned PUT stores the metadata of its URL"):
    val h = handler()
    assert(put(h, "/b/k", "x-amz-meta-colour=blue")._1.status == 200)
    val (r, body) = get(h, "/b/k")
    assert(r.status == 200 && text(body) == "hello")
    assert(r.headers.get("x-amz-meta-colour").contains("blue"))

  test("non-ASCII metadata in the URL is stored as the header's is"):
    val h = handler()
    put(h, "/b/k", "x-amz-meta-a=%C3%A9")
    send(h, signed("PUT", "/b/k2", headers = Headers("Content-Length" -> "0", "x-amz-meta-a" -> "\u00c3\u00a9")))
    val stored = get(h, "/b/k")._1.headers.get("x-amz-meta-a")
    assert(stored.contains("=?UTF-8?B?w6k=?=") && get(h, "/b/k2")._1.headers.get("x-amz-meta-a") == stored)

  test("an empty body's CRC32 in the URL is ignored"):
    val h = handler()
    val (r, body) = put(h, "/b/k", "x-amz-checksum-crc32=AAAAAA%3D%3D&x-amz-sdk-checksum-algorithm=CRC32")
    assert(r.status == 200, text(body))
    assert(text(get(h, "/b/k")._2) == "hello")

  test("the expected owner in the URL is checked"):
    val h = handler()
    put(h, "/b/k")
    val wrong = s"x-amz-expected-bucket-owner=${Other.account}"
    for (r, body) <- Seq(get(h, "/b/k", wrong), put(h, "/b/k", wrong, "changed")) do
      assert(r.status == 403 && code(body).contains("AccessDenied"))
    assert(text(get(h, "/b/k")._2) == "hello")
    val right = s"x-amz-expected-bucket-owner=${Creds.account}"
    assert(get(h, "/b/k", right)._1.status == 200)
    assert(put(h, "/b/k", right, "changed")._1.status == 200)
    assert(text(get(h, "/b/k")._2) == "changed")

  test("a presigned copy copies"):
    val h = handler()
    put(h, "/b/k")
    val (r, body) = put(h, "/b/copy", "x-amz-copy-source=b%2Fk", body = "")
    assert(r.status == 200, text(body))
    assert(text(get(h, "/b/copy")._2) == "hello")

  test("a presigned copy checks the source's expected owner and condition in its URL, and copies nothing"):
    val h = handler()
    put(h, "/b/k")
    for (condition, status, expected) <- Seq(
      (s"x-amz-source-expected-bucket-owner=${Other.account}", 403, "AccessDenied"),
      ("x-amz-copy-source-if-match=%22no%22", 412, "PreconditionFailed")) do
      val (r, body) = put(h, "/b/copy", s"x-amz-copy-source=b%2Fk&$condition", body = "")
      assert(r.status == status && code(body).contains(expected), condition)
      assert(get(h, "/b/copy")._1.status == 404, condition)

  test("an ACL in the URL is refused as the header is, and nothing stored"):
    val h = handler()
    for (name, value) <- Seq("x-amz-acl" -> "public-read", "x-amz-grant-read" -> s"id=${Other.account}") do
      val inHeader = signed("PUT", "/b/k", headers = Headers("Content-Length" -> "0", name -> value))
      val inUrl = putRequest("/b/k", s"$name=${SigV4.uriEncode(value.getBytes(UTF_8), encodeSlash = true)}")
      for request <- Seq(inHeader, inUrl) do
        val (r, body) = send(h, request)
        assert(r.status == 400 && code(body).contains("AccessControlListNotSupported"), name)
      assert(get(h, "/b/k")._1.status == 404, name)

  test("an owner's presigned PUT with a public ACL in its URL makes a public object"):
    val inner = InMemoryBackend(clock)
    val unblocked =
      for
        _ <- inner.createBucket(CreateBucketRequest("b", Creds.account, ObjectOwnership.ObjectWriter))
        _ <- inner.deletePublicAccessBlock(DeletePublicAccessBlockRequest(Authorize.Always, "b"))
      yield ()
    Await.result(unblocked, 5.seconds)
    val h = new S3Handler(S3Config(), provider, inner, clock)
    assert(put(h, "/b/k", "x-amz-acl=public-read")._1.status == 200)
    assert(put(h, "/b/closed")._1.status == 200)
    def unsigned(path: String) = send(h, HttpRequest("GET", path, "", Headers("Host" -> "x"), ByteStream.empty))
    val (r, body) = unsigned("/b/k")
    assert(r.status == 200 && text(body) == "hello")
    assert(unsigned("/b/closed")._1.status == 403)

  test("a presigned PUT stores the tags of its URL"):
    val h = handler()
    val (r, body) = put(h, "/b/k", "x-amz-tagging=a%3Db%2520c")
    assert(r.status == 200, text(body))
    assert(TagDocument.parse(get(h, "/b/k", "tagging")._2).map(_.entries) == Right(Vector("a" -> "b c")))

  test("a line break in the URL's metadata is refused, and nothing stored"):
    val h = handler()
    val (r, body) = put(h, "/b/k", "x-amz-meta-a=1%0D%0ASet-Cookie%3Aa")
    assert(r.status == 400 && code(body).contains("InvalidArgument"))
    assert(get(h, "/b/k")._1.status == 404)

  test("metadata in the URL that is not UTF-8 is refused, and nothing stored"):
    val h = handler()
    // The query does not decode, so the URL counts as not signed at all.
    val (r, body) = put(h, "/b/k", "x-amz-meta-a=%FF")
    assert(r.status == 403 && code(body).contains("AccessDenied"))
    assert(get(h, "/b/k")._1.status == 404)

  test("a checksum in the URL does not count as DeleteObjects' own, and nothing is deleted"):
    val h = handler()
    put(h, "/b/k")
    val xml = "<Delete><Object><Key>k</Key></Object></Delete>".getBytes(UTF_8)
    val digest = ChecksumAlgorithm.CRC32.newDigest()
    digest.update(ByteBuffer.wrap(xml))
    val crc = ChecksumAlgorithm.CRC32.encode(digest.result())
    val query = s"delete&x-amz-checksum-crc32=${SigV4.uriEncode(crc.getBytes(UTF_8), encodeSlash = true)}"
    val request = presigned("POST", "/b", query, body = ByteStream(xml))
    val (r, body) = send(h, withHeader(request, "Content-Length", xml.length.toString))
    assert(r.status == 400 && code(body).contains("InvalidRequest"))
    assert(text(body).contains("Content-MD5 OR x-amz-checksum-*"))
    assert(text(get(h, "/b/k")._2) == "hello")

  test("a presigned DeleteObjects with x-amz-trailer in its URL is refused, and deletes nothing"):
    val h = handler()
    put(h, "/b/k")
    val xml = "<Delete><Object><Key>k</Key></Object></Delete>".getBytes(UTF_8)
    for name <- Seq("x-amz-trailer", "X-Amz-Trailer") do
      val request = presigned("POST", "/b", s"delete&$name=x-amz-checksum-crc32", body = ByteStream(xml))
      val (r, body) = send(h, withHeader(request, "Content-Length", xml.length.toString))
      assert(r.status == 400 && code(body).contains("InvalidRequest"), name)
      assert(text(body).contains("x-amz-trailer is not supported with presigned URLs"), name)
    assert(text(get(h, "/b/k")._2) == "hello")

  test("x-amz-* parameters of a header-signed request are not headers"):
    val h = handler()
    val request = signed("PUT", "/b/k2", "x-amz-meta-a=1", headers = Headers("Content-Length" -> "0"))
    assert(send(h, request)._1.status == 200)
    val (r, _) = get(h, "/b/k2")
    assert(r.status == 200 && !r.headers.contains("x-amz-meta-a"))

  test("an unsigned Content-Type is stored"):
    val h = handler()
    assert(send(h, withHeader(putRequest("/b/k"), "Content-Type", "text/plain"))._1.status == 200)
    val (r, _) = send(h, presigned("HEAD", "/b/k"))
    assert(r.status == 200 && r.headers.get("Content-Type").contains("text/plain"))

  test("a presigned GET takes an unsigned Range"):
    val h = handler()
    put(h, "/b/k", body = "abcdefgh")
    val (r, body) = send(h, withHeader(presigned("GET", "/b/k"), "Range", "bytes=1-3"))
    assert(r.status == 206 && text(body) == "bcd")

  test("response-content-disposition is answered"):
    val h = handler()
    put(h, "/b/k")
    val (r, _) = get(h, "/b/k", "response-content-disposition=attachment%3B%20filename%3Da.txt")
    assert(r.status == 200 && r.headers.get("Content-Disposition").contains("attachment; filename=a.txt"))

  test("a presigned GET's URL does not serve HEAD"):
    val h = handler()
    put(h, "/b/k")
    val (r, body) = send(h, presigned("GET", "/b/k").copy(method = "HEAD"))
    assert(r.status == 403 && body.isEmpty)

  test("an expired PUT stores nothing"):
    val h = handler()
    val expired = presigned("PUT", "/b/k", at = clock.instant().minusSeconds(61), expires = "60",
      body = ByteStream("hello".getBytes(UTF_8)))
    assert(send(h, expired)._1.status == 403)
    val (r, body) = get(h, "/b/k")
    assert(r.status == 404 && code(body).contains("NoSuchKey"))

  test("an operation sees the URL's headers in the plain request, and the request as received beside it"):
    @volatile var seen = Option.empty[S3Request]
    val h = new S3Handler(S3Config(), provider, backend(), clock):
      override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
        seen = Some(request)
        Future.successful(HttpResponse(200))
    val sent = presigned("GET", "/b/k", "x-amz-meta-a=1")
    send(h, sent)
    assert(seen.get.http.headers == sent.headers.add("x-amz-meta-a", "1"))
    assert(seen.get.received.eq(sent))
