package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.auth.{AccountId, CredentialProvider, Credentials, TestSigner}
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.s3.{CopyStubBackend, KeepAlive, PartCopyStubBackend, RequestContext, Resource,
  S3Config, S3Error, S3Handler, S3Request}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest as ClientRequest, HttpResponse as ClientResponse}
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.nio.ByteBuffer
import java.security.MessageDigest
import io.github.aspen_ddp.asyncs3.storage.{CreateBucketRequest, CreateUploadRequest, InMemoryBackend, ListPartsRequest,
  ObjectInfo, PartInfo}
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.time.{Duration, Instant}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

class NettyS3Suite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val EmptyConstraint =
    """<?xml version="1.0" encoding="UTF-8"?>""" + "\n" +
      """<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"""

  private val Creds = Credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    AccountId.hashOf("AKIAIOSFODNN7EXAMPLE"))
  private val Other = Credentials("AKIAOTHEREXAMPLE0000", "otherSecretKeyEXAMPLEotherSecretKeyEXAMPL",
    AccountId.hashOf("AKIAOTHEREXAMPLE0000"))
  private val provider = CredentialProvider.static(Creds, Other)

  private def latin1(s: String): String = new String(s.getBytes(UTF_8), ISO_8859_1)

  /** A signed request head, as text whose chars are the bytes to send (`TestClient.send` writes ISO-8859-1). */
  private def signed(method: String, rawPath: String, rawQuery: String = "",
    headers: Seq[(String, String)] = Nil): String =
    val r = TestSigner.sign(
      HttpRequest(method, rawPath, rawQuery, Headers(("Host" -> "x") +: headers*), ByteStream.empty),
      Creds, "us-east-1", Instant.now())
    val target = if rawQuery.isEmpty then rawPath else s"$rawPath?$rawQuery"
    r.headers.entries.map((n, v) => s"$n: $v\r\n").mkString(s"$method $target HTTP/1.1\r\n", "", "\r\n")

  /** A backend holding buckets `b` and `bucket`, owned by `Creds`. */
  private def backend(): InMemoryBackend =
    val backend = InMemoryBackend()
    for name <- Seq("b", "bucket") do
      Await.result(backend.createBucket(CreateBucketRequest(name, Creds.account)), 5.seconds)
    backend

  private def withServer[T](f: NettyServer => T): T = withHandler(new S3Handler(S3Config(), provider, backend()))(f)

  private def withHandler[T](handler: S3Handler)(f: NettyServer => T): T =
    val server = NettyServer.start(handler)
    try f(server)
    finally server.close()

  test("GetBucketLocation over HTTP"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("GET", "/bucket", "location"))
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == EmptyConstraint)
        assert(r.header("Content-Length").contains(r.body.length.toString))
        assert(r.header("x-amz-request-id").isDefined)

  test("buckets over a socket: create, list, head, delete"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("PUT", "/sock-bucket"))
        val created = c.readResponse()
        assert(created.status == 200, created.bodyString)
        assert(created.header("Location").contains("/sock-bucket"))
        c.send(signed("GET", "/"))
        val list = c.readResponse()
        assert(list.status == 200)
        assert(list.bodyString.contains("<Name>sock-bucket</Name>"), list.bodyString)
        c.send(signed("HEAD", "/sock-bucket"))
        assert(c.readHead().status == 200)
        c.send(signed("DELETE", "/sock-bucket"))
        assert(c.readHead().status == 204)
        c.send(signed("HEAD", "/sock-bucket"))
        assert(c.readHead().status == 404)

  test("a large PUT refused to a stranger gets its 403 through a real client, whose next request succeeds"):
    withServer: server =>
      val client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
      def send(method: String, path: String, body: ClientRequest.BodyPublisher): ClientResponse[String] =
        val host = s"127.0.0.1:${server.port}"
        val r = TestSigner.sign(HttpRequest(method, path, "", Headers("Host" -> host), ByteStream.empty),
          Other, "us-east-1", Instant.now())
        val request = ClientRequest.newBuilder(URI.create(s"http://$host$path")).method(method, body)
          .timeout(Duration.ofSeconds(20))
        // The client sets Host itself, to the same value.
        for (n, v) <- r.headers.entries if n != "Host" do request.header(n, v)
        client.send(request.build(), ClientResponse.BodyHandlers.ofString())
      val refused = send("PUT", "/b/large", ClientRequest.BodyPublishers.ofByteArray(new Array[Byte](32 << 20)))
      assert(refused.statusCode == 403 && refused.body.contains("<Code>AccessDenied</Code>"), refused.body)
      val next = send("GET", "/", ClientRequest.BodyPublishers.noBody())
      assert(next.statusCode == 200, next.body)

  test("non-ASCII user metadata over a socket is stored as text and returned RFC 2047 encoded"):
    withServer: server =>
      TestClient.using(server.port): c =>
        // The value's chars are the bytes on the wire: UTF-8 octets, as SDKs send them.
        val utf8Octets = new String("Hello World\u00e9".getBytes(UTF_8), ISO_8859_1)
        c.send(signed("PUT", "/b/meta", headers = Seq("Content-Length" -> "0", "x-amz-meta-m1" -> utf8Octets)))
        val put = c.readResponse()
        assert(put.status == 200, put.bodyString)
        c.send(signed("GET", "/b/meta"))
        val got = c.readResponse()
        assert(got.status == 200)
        assert(got.header("x-amz-meta-m1").contains("=?UTF-8?B?SGVsbG8gV29ybGTDqQ==?="))

  test("objects over a socket: an 8 MiB PUT, GET, ranged GET, HEAD and DELETE"):
    val content = new Array[Byte](8 << 20)
    java.util.concurrent.ThreadLocalRandom.current().nextBytes(content)
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("PUT", "/b/big", headers = Seq("Content-Length" -> content.length.toString)))
        c.send(content)
        val put = c.readResponse()
        assert(put.status == 200, put.bodyString)
        c.send(signed("GET", "/b/big"))
        val got = c.readResponse()
        assert(got.status == 200 && got.header("Content-Length").contains("8388608"))
        assert(java.util.Arrays.equals(got.body, content))
        c.send(signed("GET", "/b/big", headers = Seq("Range" -> "bytes=1000001-5000003")))
        val ranged = c.readResponse()
        assert(ranged.status == 206)
        assert(ranged.header("Content-Range").contains("bytes 1000001-5000003/8388608"))
        assert(java.util.Arrays.equals(ranged.body, content.slice(1000001, 5000004)))
        c.send(signed("HEAD", "/b/big"))
        val head = c.readHead()
        assert(head.status == 200 && head.header("Content-Length").contains("8388608"))
        c.send(signed("DELETE", "/b/big"))
        assert(c.readHead().status == 204)
        c.send(signed("GET", "/b/big"))
        assert(c.readResponse().status == 404)

  test("a CopyObject with a body leaves the connection usable for the next request"):
    val info = ObjectInfo("k", 0, "abc", Instant.parse("2026-12-06T08:09:10Z"), Creds.account)
    val stub = CopyStubBackend(backend(), Right(info), info)
    withHandler(new S3Handler(S3Config(), provider, stub)): server =>
      TestClient.using(server.port): c =>
        // One write, so the whole body has arrived by the time the response is written.
        c.send(signed("PUT", "/b/dst", headers = Seq("x-amz-copy-source" -> "/b/k", "Content-Length" -> "5")) + "stray")
        val copied = c.readResponse()
        assert(copied.status == 200, copied.bodyString)
        assert(copied.bodyString.contains("<CopyObjectResult"), copied.bodyString)
        assert(!copied.header("Connection").exists(_.equalsIgnoreCase("close")))
        c.send(signed("GET", "/b", "location"))
        val r = c.readResponse()
        assert(r.status == 200, r.bodyString)
        assert(r.bodyString == EmptyConstraint)

  /** A server whose UploadPartCopy waits for `gate`, with its answers kept alive every 50 ms, and object `/b/src` of 11
    * bytes; the signed request head of a copy of it to a part; and the parts stored.
    */
  private def withHeldCopy(gate: Promise[Unit])(f: (NettyServer, String, () => Vector[PartInfo]) => Unit): Unit =
    val inner = backend()
    val held = PartCopyStubBackend(inner)(request => gate.future.flatMap(_ => inner.uploadPartCopy(request)))
    val create = CreateUploadRequest(Always, "b", "dst", AccountId.hashOf("o"))
    val upload = Await.result(inner.createMultipartUpload(create), 5.seconds)
    def parts() = Await.result(inner.listParts(ListPartsRequest(Always, "b", "dst", upload.uploadId)), 5.seconds).parts
    withHandler(S3Handler(S3Config(), provider, held, keepAlive = KeepAlive(50.millis, 50.millis))): server =>
      TestClient.using(server.port): c =>
        c.send(signed("PUT", "/b/src", headers = Seq("Content-Length" -> "11")) + "hello world")
        assert(c.readResponse().status == 200)
      f(server, signed("PUT", "/b/dst", s"partNumber=1&uploadId=${upload.uploadId}",
        Seq("x-amz-copy-source" -> "/b/src", "Content-Length" -> "0")), () => parts())

  /** Reads the answer to a held copy, letting the copy go with `release` once two spaces have arrived. */
  private def readKeptAlive(c: TestClient)(release: => Unit): (TestClient.Head, String) =
    val head = c.readHead()
    val text = StringBuilder()
    var released = false
    c.readBody(head): (b, off, len) =>
      text ++= String(b, off, len, UTF_8)
      if !released && text.endsWith("  ") then
        released = true
        release
    assert(head.status == 200 && head.header("Transfer-Encoding").contains("chunked"))
    assert(released && text.startsWith("""<?xml version="1.0" encoding="UTF-8"?>"""), text)
    (head, text.toString)

  test("a slow UploadPartCopy sends the declaration and spaces while it runs, then its result"):
    val gate = Promise[Unit]()
    withHeldCopy(gate): (server, request, parts) =>
      TestClient.using(server.port): c =>
        c.send(request)
        val (_, text) = readKeptAlive(c):
          assert(parts().isEmpty)
          gate.success(())
        assert(text.contains("<CopyPartResult") && text.contains(parts().head.etag), text)
        c.send(signed("GET", "/b", "location"))
        assert(c.readResponse().bodyString == EmptyConstraint)

  test("a slow UploadPartCopy that fails ends in an Error with the response's request id"):
    val gate = Promise[Unit]()
    withHeldCopy(gate): (server, request, parts) =>
      TestClient.using(server.port): c =>
        c.send(request)
        // Not NoSuchKey: this backend fails before it checks the source, and a missing key is then not told
        val (head, text) = readKeptAlive(c)(gate.failure(S3Error.NoSuchBucket("src")))
        assert(text.contains("<Code>NoSuchBucket</Code>"), text)
        assert(text.contains(s"<RequestId>${head.header("x-amz-request-id").get}</RequestId>"), text)
        assert(parts().isEmpty)
        c.send(signed("GET", "/b", "location"))
        assert(c.readResponse().bodyString == EmptyConstraint)

  test("a client that leaves a slow UploadPartCopy does not stop it, nor the server"):
    val gate = Promise[Unit]()
    withHeldCopy(gate): (server, request, parts) =>
      TestClient.using(server.port): c =>
        c.send(request)
        assert(c.readHead().status == 200)
      // Spaces go on being written to the closed connection for a while.
      Thread.sleep(300)
      TestClient.using(server.port): c =>
        c.send(signed("GET", "/b", "location"))
        assert(c.readResponse().bodyString == EmptyConstraint)
      assert(parts().isEmpty)
      gate.success(())
      val deadline = 5.seconds.fromNow
      while parts().isEmpty && deadline.hasTimeLeft() do Thread.sleep(10)
      assert(parts().map(_.size) == Vector(11L))

  test("an unsigned request is 403 AccessDenied over HTTP"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send("GET /b?location HTTP/1.1\r\nHost: x\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 403)
        assert(r.bodyString.contains("<Code>AccessDenied</Code>"), r.bodyString)

  test("a public bucket is read without a signature over a socket, a missing key told only where it is listed"):
    def allow(action: String, resource: String) =
      s"""{"Effect":"Allow","Principal":"*","Action":"$action","Resource":"arn:aws:s3:::$resource"}"""
    withServer: server =>
      TestClient.using(server.port): c =>
        def put(path: String, query: String, text: String, status: Int): Unit =
          c.send(signed("PUT", path, query, Seq("Content-Length" -> text.length.toString)) + text)
          assert(c.readHead().status == status, s"$path?$query")
        def unsigned(method: String, path: String): Unit = c.send(s"$method $path HTTP/1.1\r\nHost: x\r\n\r\n")
        // Everyone reads both buckets, and lists `b` alone.
        for (name, more) <- Seq("b" -> Seq(allow("s3:ListBucket", "b")), "bucket" -> Nil) do
          c.send(signed("DELETE", s"/$name", "publicAccessBlock"))
          assert(c.readHead().status == 204)
          put(s"/$name/k", "", "hello", 200)
          val statements = allow("s3:GetObject", s"$name/*") +: more
          put(s"/$name", "policy", statements.mkString("""{"Statement":[""", ",", "]}"), 204)
        for (name, status, code) <- Seq(("b", 404, "NoSuchKey"), ("bucket", 403, "AccessDenied")) do
          unsigned("GET", s"/$name/k")
          val got = c.readResponse()
          assert(got.status == 200 && got.bodyString == "hello", name)
          unsigned("GET", s"/$name/missing")
          val missing = c.readResponse()
          assert(missing.status == status && missing.bodyString.contains(s"<Code>$code</Code>"), missing.bodyString)
          unsigned("HEAD", s"/$name/missing")
          assert(c.readHead().status == status, name)

  test("a header value with raw UTF-8 bytes verifies"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("GET", "/b", "location", Seq("x-amz-meta-name" -> latin1("café"))))
        val r = c.readResponse()
        assert(r.status == 200, r.bodyString)

  test("a HEAD error keeps the connection usable"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("HEAD", "/b/k"))
        val head = c.readHead()
        assert(head.status == 404) // NoSuchKey
        assert(head.header("x-amz-request-id").isDefined)
        // Any body bytes from the HEAD response would corrupt the next response's status line.
        c.send(signed("GET", "/b", "location"))
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == EmptyConstraint)

  test("a key sent as raw UTF-8 bytes is decoded like its escaped form"):
    val echoKey = new S3Handler(S3Config(), provider, backend()):
      override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
        request.resource match
          case Resource.Object(_, key) => Future.failed(S3Error.NoSuchKey(key))
          case _ => super.dispatch(request, context)
    withHandler(echoKey): server =>
      TestClient.using(server.port): c =>
        c.send(signed("GET", latin1("/b/é") + "%C3%A9"))
        val r = c.readResponse()
        assert(r.status == 404, r.bodyString)
        assert(r.bodyString.contains("<Key>éé</Key>"), r.bodyString)

  /** Reads the body to its end and answers `md5Hex checksum`. */
  private val digests = new S3Handler(S3Config(), provider, backend()):
    override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
      for
        _ <- ByteStream.readAll(request.http.body, 1 << 20)
        d <- context.digests
      yield
        val out = s"${d.md5Hex} ${d.checksumBase64.getOrElse("-")}".getBytes(UTF_8)
        HttpResponse(200, Headers.empty, ByteStream(out), Some(out.length.toLong))

  private val Data = Array.tabulate(200000)(i => (i % 251).toByte)
  private val DataCrc32c =
    val d = ChecksumAlgorithm.CRC32C.newDigest()
    d.update(ByteBuffer.wrap(Data))
    ChecksumAlgorithm.CRC32C.encode(d.result())

  /** A signed aws-chunked PUT of `Data` in 64 KiB chunks with a CRC32C trailer: the head and the body. */
  private def chunkedPut(tamper: Boolean): (String, Array[Byte]) =
    val headers = Headers("Host" -> "x", "Content-Encoding" -> "aws-chunked",
      "x-amz-decoded-content-length" -> Data.length.toString, "x-amz-trailer" -> "x-amz-checksum-crc32c")
    val r = TestSigner.sign(HttpRequest("PUT", "/b/k", "", headers, ByteStream.empty), Creds, "us-east-1",
      Instant.now(), "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER")
    val body = TestSigner.awsChunked(Data.grouped(65536).toSeq, Some(TestSigner.chunkSigning(r, Creds, "us-east-1")),
      Some("x-amz-checksum-crc32c" -> DataCrc32c))
    if tamper then body(70000) = (body(70000) ^ 1).toByte
    // Content-Length is not signed here (TestSigner signed the headers above), as SDKs may leave it out.
    val head = (r.headers.entries :+ ("Content-Length" -> body.length.toString))
      .map((n, v) => s"$n: $v\r\n").mkString("PUT /b/k HTTP/1.1\r\n", "", "\r\n")
    (head, body)

  /** Sends `body` in pieces cut inside chunk headers (the first one at byte 10 is inside `10000;chunk-sig...`). */
  private def sendSplit(c: TestClient, body: Array[Byte]): Unit =
    val cuts = Seq(0, 10, 50, 65000, 65630, 65640, 140000, 196700, body.length - 30, body.length)
    cuts.sliding(2).foreach(p => c.send(body.slice(p(0), p(1))))

  test("a signed aws-chunked PUT with a trailing checksum, split inside chunk headers"):
    withHandler(digests): server =>
      TestClient.using(server.port): c =>
        val (head, body) = chunkedPut(tamper = false)
        c.send(head)
        sendSplit(c, body)
        val r = c.readResponse()
        assert(r.status == 200, r.bodyString)
        val md5 = MessageDigest.getInstance("MD5").digest(Data).map(b => f"${b & 0xFF}%02x").mkString
        assert(r.bodyString == s"$md5 $DataCrc32c")

  test("a tampered aws-chunked PUT is 403 SignatureDoesNotMatch"):
    withHandler(digests): server =>
      TestClient.using(server.port): c =>
        val (head, body) = chunkedPut(tamper = true)
        c.send(head)
        sendSplit(c, body)
        val r = c.readResponse()
        assert(r.status == 403, r.bodyString)
        assert(r.bodyString.contains("<Code>SignatureDoesNotMatch</Code>"), r.bodyString)
