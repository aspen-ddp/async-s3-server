package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.lang.reflect.{InvocationTargetException, Proxy}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

/** Preflights, and the CORS headers of every other response, through the whole handler. */
class CorsResponsesSuite extends AnyFunSuite with HandlerTesting:

  private val A = "https://a"
  private val B = "https://b"
  private val ForA = CorsRule(Vector("GET", "PUT"), Vector(A), Vector("x-amz-*"), Vector("ETag"))
  private val ForAll = CorsRule(Vector("GET"), Vector("*"))

  private val Vary = "Vary" -> "Origin, Access-Control-Request-Headers, Access-Control-Request-Method"
  /** What an ordinary response to [[A]] has by the rule [[ForA]]. */
  private val HeadersForA = Set("Access-Control-Allow-Origin" -> A, "Access-Control-Allow-Credentials" -> "true",
    "Access-Control-Allow-Methods" -> "GET, PUT", "Access-Control-Expose-Headers" -> "ETag", Vary)
  private val HeadersForAll =
    Set("Access-Control-Allow-Origin" -> "*", "Access-Control-Allow-Methods" -> "GET", Vary)

  private val NotEnabled = "CORSResponse: CORS is not enabled for this bucket."
  private val NotAllowed = "CORSResponse: This CORS request is not allowed."

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** An in-memory backend, the names of whose calls are recorded, and whose methods can be given other answers. */
  private class Stub(using ExecutionContext):
    val inner = InMemoryBackend(clock)
    @volatile var calls = Vector.empty[String]
    @volatile var answers = Map.empty[String, () => Future[Any]]

    // A proxy, so that no method can be left out of the record.
    val backend: StorageBackend =
      Proxy.newProxyInstance(classOf[StorageBackend].getClassLoader, Array(classOf[StorageBackend]),
        (_, method, arguments) =>
          synchronized:
            calls :+= method.getName
          answers.get(method.getName) match
            case Some(answer) =>
              // A read is checked all the same: one that no backend checked is not answered.
              arguments(0) match
                case r: GetObjectRequest => r.authorize(BucketAccess(Creds.account))
                case r: UploadPartCopyRequest => r.authorizeSource(BucketAccess(Creds.account))
                case _ => ()
              answer()
            case None =>
              try method.invoke(inner, arguments*)
              catch case e: InvocationTargetException => throw e.getCause).asInstanceOf[StorageBackend]

    def lookups: Int = calls.count(_ == "getBucketCors")

  /** `bucket` has the rules [[ForA]] and [[ForAll]], `one` the first alone, `empty` none; each holds `k`. */
  private class World(keepAlive: KeepAlive = KeepAlive())(using ExecutionContext):
    val stub = Stub()
    val handler = S3Handler(S3Config(baseDomains = Seq("s3.example.com")), provider, stub.backend, clock, keepAlive)
    private val hello = "hello".getBytes(UTF_8)
    for bucket <- Seq("bucket", "one", "empty") do
      await(stub.inner.createBucket(CreateBucketRequest(bucket, Creds.account)))
      await(stub.inner.putObject(PutObjectRequest(Authorize.Always, bucket, "k", hello.length, ByteStream(hello),
        Future.successful(BodyDigests(hello.length, MessageDigest.getInstance("MD5").digest(hello), None)),
        Creds.account)))
    for (bucket, rules) <- Seq("bucket" -> Vector(ForA, ForAll), "one" -> Vector(ForA)) do
      await(stub.inner.putBucketCors(PutBucketCorsRequest(Authorize.Always, bucket, CorsConfiguration(rules))))

    def ask(request: HttpRequest): (HttpResponse, Array[Byte]) = send(handler, request)

  /** `request` with an `Origin` header for each of `origins`, unsigned, as a browser adds it. */
  private def from(request: HttpRequest, origins: String*): HttpRequest =
    request.copy(headers = Headers(request.headers.entries ++ origins.map("Origin" -> _)))

  private def withHeader(request: HttpRequest, name: String, value: String): HttpRequest =
    request.copy(headers = request.headers.add(name, value))

  private def preflight(path: String, origin: String = A, method: String = "PUT", requested: String = "",
    query: String = "", headers: Seq[(String, String)] = Nil): HttpRequest =
    val names = Option.when(requested.nonEmpty)("Access-Control-Request-Headers" -> requested)
    HttpRequest("OPTIONS", path, query,
      Headers((Seq("Origin" -> origin, "Access-Control-Request-Method" -> method) ++ names ++ headers)*),
      ByteStream.empty)

  private def isCors(name: String): Boolean = name.toLowerCase.startsWith("access-control-")

  /** The `Access-Control-*` and `Vary` headers of `r`, none of which may be there twice. */
  private def corsHeaders(r: HttpResponse): Set[(String, String)] =
    val found = r.headers.entries.filter((name, _) => isCors(name) || name.equalsIgnoreCase("Vary"))
    assert(found.map(_._1.toLowerCase).distinct.size == found.size, found)
    found.toSet

  private def child(body: Array[Byte], name: String): Option[String] = TestXml.child(TestXml.parse(body), name)

  private def code(body: Array[Byte]): Option[String] = child(body, "Code")

  /** A request whose signature is wrong. */
  private def tampered(request: HttpRequest): HttpRequest =
    val authorization = request.headers.get("Authorization").get
    val last = if authorization.last == '0' then "1" else "0"
    request.copy(headers = request.headers.set("Authorization", authorization.dropRight(1) + last))

  // Preflights

  test("a preflight that a rule allows is 200, empty, with its headers"):
    val w = World()
    val hosted = Seq("Host" -> "bucket.s3.example.com")
    for (path, headers) <- Seq("/bucket" -> Nil, "/bucket/k" -> Nil, "/bucket/none" -> Nil, "/" -> hosted,
        "/k" -> hosted) do
      val (r, body) = w.ask(preflight(path, requested = "X-Amz-Date, x-amz-acl", headers = headers))
      assert(r.status == 200 && body.isEmpty && r.contentLength.contains(0L), path)
      assert(corsHeaders(r) == HeadersForA + ("Access-Control-Allow-Headers" -> "x-amz-date, x-amz-acl"), path)
      assert(r.headers.get("x-amz-request-id").exists(_.nonEmpty) && r.headers.get("x-amz-id-2").exists(_.nonEmpty))
      assert(r.headers.get("Date").contains("Sun, 06 Dec 2026 08:09:10 GMT"))
    assert(w.stub.calls.forall(_ == "getBucketCors") && w.stub.lookups == 5)
    val (r, _) = w.ask(preflight("/bucket", B, "GET"))
    assert(r.status == 200 && corsHeaders(r) == HeadersForAll)

  test("a preflight for a key that is too long is answered by the rules"):
    val w = World()
    val path = "/bucket/" + "k" * 1025
    val (r, body) = w.ask(preflight(path))
    assert(r.status == 200 && body.isEmpty && corsHeaders(r) == HeadersForA)
    val (refused, document) = w.ask(preflight(path, method = "DELETE"))
    assert(refused.status == 403 && child(document, "ResourceType").contains("OBJECT"))

  test("a preflight's signature is not looked at"):
    val w = World()
    val expired = presigned("PUT", "/bucket/k", at = clock.instant().minusSeconds(7200), expires = "60").rawQuery
    val altered = presigned("PUT", "/bucket/k").rawQuery.dropRight(4) + "zzzz"
    for (query, headers) <- Seq(expired -> Nil, altered -> Nil, "X-Amz-Algorithm" -> Nil, "%zz" -> Nil,
        "" -> Seq("Authorization" -> "nonsense")) do
      val (r, body) = w.ask(preflight("/bucket/k", query = query, headers = headers))
      assert(r.status == 200 && body.isEmpty && corsHeaders(r) == HeadersForA, s"$query $headers")

  test("a preflight's body is cancelled unread"):
    val w = World()
    for (origin, status) <- Seq(A -> 200, B -> 403) do
      @volatile var reads = 0
      @volatile var cancelled = false
      val body = new ByteStream:
        def read(): Future[Option[ByteBuffer]] =
          reads += 1
          Future.successful(None)
        def cancel(): Unit = cancelled = true
      assert(w.ask(preflight("/bucket/k", origin).copy(body = body))._1.status == status)
      assert(cancelled && reads == 0, origin)

  test("a preflight refused before storage"):
    val w = World()
    def without(name: String): HttpRequest =
      val request = preflight("/bucket/k")
      request.copy(headers = Headers(request.headers.entries.filterNot(_._1 == name)))
    val noOrigin = "Insufficient information. Origin request header needed."
    val badMethod = "Invalid Access-Control-Request-Method: "
    for (request, error, message) <- Seq(
        (without("Origin"), "BadRequest", noOrigin),
        (without("Access-Control-Request-Method"), "BadRequest", badMethod),
        (preflight("/bucket/k", method = "OPTIONS"), "BadRequest", badMethod + "OPTIONS"),
        (preflight("/bucket/k", method = "get"), "BadRequest", badMethod + "get"),
        (preflight("/%zz"), "InvalidURI", ""),
        (preflight("/bucket/%zz"), "InvalidURI", ""),
        // The URI is judged first, then the Origin.
        (HttpRequest("OPTIONS", "/%zz", "", Headers.empty, ByteStream.empty), "InvalidURI", ""),
        (HttpRequest("OPTIONS", "/bucket", "", Headers.empty, ByteStream.empty), "BadRequest", noOrigin)) do
      val (r, body) = w.ask(request)
      assert(r.status == 400 && code(body).contains(error), request)
      assert(child(body, "Message").exists(_.startsWith(message)), request)
      assert(corsHeaders(r).isEmpty, request)
    assert(w.stub.calls.isEmpty)

  test("a preflight for no bucket, a missing one and one without rules answer alike"):
    val w = World()
    val documents = for path <- Seq("/", "/missing", "/empty") yield
      val (r, body) = w.ask(preflight(path))
      assert(r.status == 403 && corsHeaders(r).isEmpty, path)
      val fields = TestXml.children(TestXml.parse(body))
      assert(fields.take(3) == Vector("Code" -> "AccessForbidden", "Message" -> NotEnabled, "Method" -> "PUT"), path)
      fields
    assert(documents.head.contains("ResourceType" -> "SERVICE"))
    val Seq(missing, empty) = documents.tail.map(_.filterNot: (name, _) =>
      Set("Resource", "RequestId", "HostId").contains(name)): @unchecked
    assert(missing == empty && missing.contains("ResourceType" -> "BUCKET"))
    assert(w.stub.lookups == 2 && w.stub.calls.size == 2)

  test("a preflight that no rule allows"):
    val w = World()
    for (request, method, resource) <- Seq(
        (preflight("/one", B), "PUT", "BUCKET"),
        (preflight("/one/k", B, "GET"), "GET", "OBJECT"),
        (preflight("/bucket/k", method = "DELETE"), "DELETE", "OBJECT"),
        (preflight("/bucket", requested = "x-amz-date, content-type"), "PUT", "BUCKET"),
        // `*` allows any origin, but these are none.
        (preflight("/bucket", "", "GET"), "GET", "BUCKET"),
        (from(preflight("/bucket", B, "GET"), A), "GET", "BUCKET")) do
      val (r, body) = w.ask(request)
      assert(r.status == 403 && corsHeaders(r) == Set(Vary), request)
      assert(TestXml.children(TestXml.parse(body)).take(4) == Vector("Code" -> "AccessForbidden",
        "Message" -> NotAllowed, "Method" -> method, "ResourceType" -> resource), request)

  test("a preflight whose lookup fails is answered with the error"):
    val w = World()
    w.stub.answers = Map("getBucketCors" -> (() => Future.failed(S3Error.ServiceUnavailable())))
    val (busy, busyBody) = w.ask(preflight("/bucket"))
    assert(busy.status == 503 && code(busyBody).contains("ServiceUnavailable") && corsHeaders(busy).isEmpty)
    for answer <- Seq(() => Future.failed(RuntimeException("boom")), () => throw RuntimeException("boom")) do
      w.stub.answers = Map("getBucketCors" -> answer)
      val ((r, body), printed) = CapturedErr(w.ask(preflight("/bucket")))
      assert(r.status == 500 && code(body).contains("InternalError") && corsHeaders(r).isEmpty)
      assert(printed.contains(r.headers.get("x-amz-request-id").get))

  // Every other request

  /** Requests for `bucket`, without an `Origin`, each with the status it gets and its error code, if it has a body. */
  private def requests(w: World, bucket: String): Seq[(String, HttpRequest, Int, Option[String])] =
    val etag = await(w.stub.inner.headObject(HeadObjectRequest(Authorize.Always, bucket, "k"))).etag
    val k = s"/$bucket/k"
    Seq(
      ("GET", signed("GET", k), 200, None),
      ("HEAD", signed("HEAD", k), 200, None),
      ("304", signed("GET", k, headers = Headers("If-None-Match" -> s"\"$etag\"")), 304, None),
      ("404", signed("GET", s"/$bucket/none"), 404, Some("NoSuchKey")),
      ("unsigned", HttpRequest("GET", k, "", Headers("Host" -> "localhost"), ByteStream.empty), 403,
        Some("AccessDenied")),
      ("wrong signature", tampered(signed("GET", k)), 403, Some("SignatureDoesNotMatch")),
      ("presigned", presigned("GET", k), 200, None),
      ("virtual-hosted", signed("GET", "/k", headers = Headers("Host" -> s"$bucket.s3.example.com")), 200, None),
      ("501", signed("GET", k, "retention"), 501, Some("NotImplemented")))

  test("every answer to an allowed origin has the headers"):
    val w = World()
    for (name, request, status, error) <- requests(w, "bucket") do
      val (r, body) = w.ask(withHeader(from(request, A), "Access-Control-Request-Headers", "x-amz-date"))
      assert(r.status == status && error.forall(e => code(body).contains(e)), name)
      // A HEAD is matched as HEAD, which the rules do not have.
      val expected = if name == "HEAD" then Set(Vary) else HeadersForA
      assert(corsHeaders(r) == expected, name)
    await(w.stub.inner.putBucketCors(PutBucketCorsRequest(Authorize.Always, "bucket",
      CorsConfiguration(Vector(ForA.copy(allowedMethods = Vector("HEAD")))))))
    val (r, body) = w.ask(from(signed("HEAD", "/bucket/k"), A))
    assert(r.status == 200 && body.isEmpty)
    assert(corsHeaders(r) == HeadersForA - ("Access-Control-Allow-Methods" -> "GET, PUT") +
      ("Access-Control-Allow-Methods" -> "HEAD"))

  test("a request whose key is refused has the headers, as its bucket is known"):
    val w = World()
    val hosted = Headers("Host" -> "bucket.s3.example.com")
    for (path, headers, error) <- Seq(
        ("/bucket/" + "k" * 1025, Headers.empty, "KeyTooLongError"),
        ("/bucket/%zz", Headers.empty, "InvalidURI"),
        ("/" + "k" * 1025, hosted, "KeyTooLongError"),
        ("/%zz", hosted, "InvalidURI"),
        // By hostname, a path must start with a slash.
        ("%2Fk", hosted, "InvalidURI")) do
      val (r, body) = w.ask(from(signed("GET", path, headers = headers), A))
      assert(r.status == 400 && code(body).contains(error), path)
      assert(corsHeaders(r) == HeadersForA, path)

  test("an origin that no rule allows gets Vary alone"):
    val w = World()
    for
      (name, request, status, error) <- requests(w, "one")
      origins <- Seq(Seq(B), Seq(A, A), Seq(""))
    do
      val (r, body) = w.ask(from(request, origins*))
      assert(r.status == status && error.forall(e => code(body).contains(e)), s"$name $origins")
      assert(corsHeaders(r) == Set(Vary), s"$name $origins")

  test("two Origin headers, or an empty one, do not match a rule for any origin"):
    val w = World()
    for origins <- Seq(Seq(A, B), Seq("")) do
      val (r, body) = w.ask(from(signed("GET", "/bucket/k"), origins*))
      assert(r.status == 200 && String(body, UTF_8) == "hello" && corsHeaders(r) == Set(Vary), origins)
    assert(corsHeaders(w.ask(from(signed("GET", "/bucket/k"), B))._1) == HeadersForAll)

  test("a bucket without rules, or a missing one, gets no header"):
    val w = World()
    for (path, status) <- Seq("/empty/k" -> 200, "/missing/k" -> 404) do
      val (r, _) = w.ask(from(signed("GET", path), A))
      assert(r.status == status && corsHeaders(r).isEmpty, path)

  test("Access-Control-Request-Method decides, if sent"):
    val w = World()
    def put(origin: String): HttpRequest =
      from(signed("PUT", "/bucket/new", headers = Headers("Content-Length" -> "0")), origin)
    val (plain, _) = w.ask(put(B))
    assert(plain.status == 200 && corsHeaders(plain) == Set(Vary))
    val (r, _) = w.ask(withHeader(put(B), "Access-Control-Request-Method", "GET"))
    assert(r.status == 200 && corsHeaders(r) == HeadersForAll)
    val (other, _) = w.ask(withHeader(put(A), "Access-Control-Request-Method", "DELETE"))
    assert(other.status == 200 && corsHeaders(other) == Set(Vary))

  test("no Origin, no lookup"):
    val w = World()
    for (name, request, status, _) <- requests(w, "bucket") do
      val (r, _) = w.ask(request)
      assert(r.status == status && corsHeaders(r).isEmpty, name)
    assert(w.stub.lookups == 0)

  test("no lookup for ListBuckets, or for a URI that names no bucket"):
    val w = World()
    for (path, status) <- Seq("/" -> 200, "/%zz" -> 400) do
      val (r, _) = w.ask(from(signed("GET", path), A))
      assert(r.status == status && corsHeaders(r).isEmpty, path)
    assert(w.stub.lookups == 0)

  test("a lookup that fails leaves the answer as it was"):
    val w = World()
    def failing(answer: () => Future[Any]): (String, String) =
      w.stub.answers = Map("getBucketCors" -> answer)
      val ((r, body), printed) = CapturedErr(w.ask(from(signed("GET", "/bucket/k"), A)))
      assert(r.status == 200 && String(body, UTF_8) == "hello" && corsHeaders(r).isEmpty)
      (r.headers.get("x-amz-request-id").get, printed)
    for answer <- Seq[() => Future[Any]](() => Future.failed(S3Error.ServiceUnavailable()),
        () => Future.failed(RuntimeException("boom")), () => throw RuntimeException("boom"),
        // Not `NonFatal`, and still not the request's failure.
        () => Future.failed(InterruptedException("boom"))) do
      val (id, printed) = failing(answer)
      assert(printed.linesIterator.count(_.contains(id)) == 1, printed)
    val (id, printed) = failing(() => Future.failed(S3Error.NoSuchBucket("bucket")))
    assert(!printed.contains(id))

  test("a refused signature whose lookup fails keeps its 403 and body"):
    val w = World()
    w.stub.answers = Map("getBucketCors" -> (() => Future.failed(S3Error.ServiceUnavailable())))
    val request = from(tampered(signed("GET", "/bucket/k")), A)
    val ((r, body), printed) = CapturedErr(w.ask(request))
    val (plain, plainBody) = w.ask(request.copy(headers =
      Headers(request.headers.entries.filterNot(_._1 == "Origin"))))
    assert(r.status == 403 && plain.status == 403 && corsHeaders(r).isEmpty)
    def fields(document: Array[Byte]) =
      TestXml.children(TestXml.parse(document)).filterNot((name, _) => Set("RequestId", "HostId").contains(name))
    assert(code(body).contains("SignatureDoesNotMatch") && fields(body) == fields(plainBody))
    assert(printed.contains(r.headers.get("x-amz-request-id").get))

  test("the lookup starts before the operation, and the answer waits for it"):
    // Everything runs on this thread, so what can be done is done when `handle` returns.
    given ExecutionContext = ExecutionContext.parasitic
    val w = World()
    val rules = Promise[Option[CorsConfiguration]]()
    w.stub.answers = Map("getBucketCors" -> (() => rules.future))
    val response = w.handler.handle(from(signed("GET", "/bucket/k"), A))
    assert(w.stub.calls == Vector("getBucketCors", "getObject"))
    assert(!response.isCompleted)
    rules.success(Some(CorsConfiguration(Vector(ForA))))
    assert(response.isCompleted)
    val r = await(response)
    assert(r.status == 200 && corsHeaders(r) == HeadersForA)

  test("a body is streamed as ever"):
    val w = World()
    val chunk = 64 << 10
    val data = Array.tabulate[Byte](8 << 20)(i => (i * 31 + i / chunk).toByte)
    @volatile var reads = 0
    val stream = ByteStream(data.grouped(chunk).toSeq*)
    val counted = new ByteStream:
      def read(): Future[Option[ByteBuffer]] =
        reads += 1
        stream.read()
      def cancel(): Unit = stream.cancel()
    val info = ObjectInfo("big", data.length, "abc", clock.instant(), AccountId.hashOf("o"))
    w.stub.answers = Map("getObject" -> (() => Future.successful(ObjectData(info, None, counted))))
    val r = await(w.handler.handle(from(signed("GET", "/bucket/big"), A)))
    assert(r.status == 200 && r.contentLength.contains(data.length.toLong) && corsHeaders(r) == HeadersForA)
    assert(reads == 0)
    val first = await(r.body.read()).get
    assert(reads == 1)
    val start = new Array[Byte](first.remaining())
    first.get(start)
    assert(java.util.Arrays.equals(start ++ await(ByteStream.readAll(r.body, data.length)), data))

  test("an UploadPartCopy answered late has the headers"):
    given ExecutionContext = ExecutionContext.parasitic
    val timer = ManualTimer()
    val w = World(KeepAlive(3.seconds, 7.seconds, timer(_)))
    val copied = Promise[PartInfo]()
    w.stub.answers = Map("uploadPartCopy" -> (() => copied.future))
    val response = w.handler.handle(from(signed("PUT", "/bucket/new", "partNumber=1&uploadId=u",
      headers = Headers("x-amz-copy-source" -> "/bucket/k")), A))
    assert(!response.isCompleted && timer.asked == Vector(3.seconds))
    timer.fire()
    assert(response.isCompleted)
    val r = await(response)
    assert(r.status == 200 && r.contentLength.isEmpty && corsHeaders(r) == HeadersForA)
    copied.success(PartInfo(1, "def", 5, clock.instant(), None))
    assert(String(await(ByteStream.readAll(r.body, 1 << 20)), UTF_8).contains("CopyPartResult"))
