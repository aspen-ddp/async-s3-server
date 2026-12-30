package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.lang.reflect.{InvocationTargetException, Proxy}
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** Requests without a signature, through the whole handler. */
class UnsignedSuite extends AnyFunSuite with HandlerTesting:

  private type Answer = (HttpResponse, Array[Byte])

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  private def policy(statements: String*): String = statements.mkString("""{"Statement":[""", ",", "]}")

  private def allow(action: String, resource: String, condition: String = ""): String =
    s"""{"Effect":"Allow","Principal":"*","Action":"$action","Resource":"arn:aws:s3:::$resource"$condition}"""

  /** `Creds` owns three buckets, none of them blocked. `bucket` is public: everyone reads, lists and locates it,
    * and reads its objects' tags and attributes. `private` has no policy. Of `partly` everyone reads and lists
    * `p/`, and reads a few more keys.
    */
  private class World:
    private val inner = InMemoryBackend(clock)
    @volatile var calls = Vector.empty[String]

    // A proxy, so that no method can be left out of the record.
    private val counted: StorageBackend =
      Proxy.newProxyInstance(classOf[StorageBackend].getClassLoader, Array(classOf[StorageBackend]),
        (_, method, arguments) =>
          synchronized:
            calls :+= method.getName
          try method.invoke(inner, arguments*)
          catch case e: InvocationTargetException => throw e.getCause).asInstanceOf[StorageBackend]

    private val handler = S3Handler(S3Config(baseDomains = Seq("s3.example.com")), provider, counted, clock)

    for bucket <- Seq("bucket", "private", "partly") do
      await(inner.createBucket(CreateBucketRequest(bucket, Creds.account)))
      block(bucket, PublicAccessBlock())
    for path <- Seq("/bucket/k", "/bucket/q%3F", "/private/k", "/partly/k", "/partly/a%20b/1", "/partly/%C3%A91",
        "/partly/x%2By") ++ (1 to 5).map(n => s"/partly/p/$n") do
      put(path, s"at $path")
    putPolicy("bucket", policy(allow("s3:GetObject", "bucket/*"), allow("s3:GetObjectTagging", "bucket/*"),
      allow("s3:GetObjectAttributes", "bucket/*"),
      allow("s3:ListBucket", "bucket"), allow("s3:GetBucketLocation", "bucket")))
    putPolicy("partly", policy(
      allow("s3:GetObject", "partly/p/*"), allow("s3:GetObject", "partly/a b/*"),
      allow("s3:GetObject", "partly/é*"), allow("s3:GetObject", "partly/x+y"),
      allow("s3:ListBucket", "partly", ""","Condition":{"StringLike":{"s3:prefix":"p/*"}}""")))
    calls = Vector.empty

    def ask(request: HttpRequest): Answer = send(handler, request)

    def block(bucket: String, block: PublicAccessBlock): Unit =
      await(inner.putPublicAccessBlock(PutPublicAccessBlockRequest(Authorize.Always, bucket, block)))

    /** Turns the bucket's ACLs on, lifts its block and gives it `acl`. */
    def setAcl(bucket: String, acl: CannedAcl): Unit =
      await(inner.putBucketOwnership(
        PutBucketOwnershipRequest(Authorize.Always, bucket, ObjectOwnership.ObjectWriter)))
      block(bucket, PublicAccessBlock())
      await(inner.putBucketAcl(PutBucketAclRequest(Authorize.Always, bucket, acl)))

    def putCors(bucket: String, rule: CorsRule): Unit =
      await(inner.putBucketCors(PutBucketCorsRequest(Authorize.Always, bucket, CorsConfiguration(Vector(rule)))))

    def putPolicy(bucket: String, text: String): Unit =
      val answer = put(s"/$bucket", text, "policy")
      assert(answer._1.status == 204, String(answer._2, UTF_8))

    def put(path: String, text: String, query: String = ""): Answer =
      val bytes = text.getBytes(UTF_8)
      val answer = ask(signed("PUT", path, query, body = ByteStream(bytes),
        headers = Headers("Content-Length" -> bytes.length.toString)))
      assert(answer._1.status / 100 == 2, String(answer._2, UTF_8))
      answer

  private def unsigned(method: String, path: String, query: String = "", headers: Seq[(String, String)] = Nil,
    body: ByteStream = ByteStream.empty, host: String = "localhost"): HttpRequest =
    HttpRequest(method, path, query, Headers((("Host" -> host) +: headers)*), body)

  private def code(answer: Answer): Option[String] = TestXml.child(TestXml.parse(answer._2), "Code")

  private def assertError(request: HttpRequest, answer: Answer, status: Int, error: String): Unit =
    val clue = s"${request.method} ${request.rawPath}?${request.rawQuery}"
    assert(answer._1.status == status, clue)
    if request.method == "HEAD" then assert(answer._2.isEmpty, clue)
    else assert(code(answer).contains(error), clue)

  /** What an answer says, but for what is every answer's own. */
  private def content(answer: Answer): (Int, Set[(String, String)], String) =
    val (r, body) = answer
    val own = Set("x-amz-request-id", "x-amz-id-2")
    (r.status, r.headers.entries.filterNot((n, _) => own(n)).toSet, String(body, UTF_8))

  /** Each operation that may be served unsigned, on `bucket` and its object `key`: method, path, query and
    * headers.
    */
  private def reads(bucket: String, key: String = "k"): Seq[(String, String, String, Seq[(String, String)])] = Seq(
    ("GET", s"/$bucket/$key", "", Nil), ("HEAD", s"/$bucket/$key", "", Nil), ("GET", s"/$bucket/$key", "tagging", Nil),
    ("GET", s"/$bucket/$key", "attributes", Seq("x-amz-object-attributes" -> "ETag,ObjectParts")),
    ("GET", s"/$bucket", "", Nil), ("GET", s"/$bucket", "list-type=2", Nil), ("HEAD", s"/$bucket", "", Nil),
    ("GET", s"/$bucket", "location", Nil))

  test("a public bucket is read without a signature"):
    val world = World()
    val operations = reads("bucket").map: (method, path, query, headers) =>
      val answer = content(world.ask(unsigned(method, path, query, headers)))
      assert(answer._1 == 200, s"$method $path?$query")
      assert(answer == content(world.ask(signed(method, path, query, headers = Headers(headers*)))),
        s"$method $path?$query")
      Router.route(unsigned(method, path, query)).map(_.operation)
    assert(operations.collect { case Right(o) => o }.toSet == Authorization.Unsigned)
    assert(content(world.ask(unsigned("GET", "/bucket/k")))._3 == "at /bucket/k")

  test("a public bucket ACL lists unsigned, an authenticated one for any account; neither reads or lists uploads"):
    for (acl, unsignedStatus) <- Seq(CannedAcl.PublicRead -> 200, CannedAcl.AuthenticatedRead -> 403) do
      val world = World()
      world.setAcl("private", acl)
      for (query, method) <- Seq("" -> "GET", "list-type=2" -> "GET", "" -> "HEAD") do
        val clue = s"$acl $method ?$query"
        assert(world.ask(unsigned(method, "/private", query))._1.status == unsignedStatus, clue)
        assert(world.ask(signed(method, "/private", query, creds = Other))._1.status == 200, clue)
      assert(world.ask(unsigned("GET", "/private/k"))._1.status == 403, acl)
      assert(world.ask(signed("GET", "/private/k", creds = Other))._1.status == 403, acl)
      assert(world.ask(unsigned("GET", "/private", "uploads"))._1.status == 403, acl)
      assert(world.ask(signed("GET", "/private", "uploads", creds = Other))._1.status == 403, acl)

  test("an object is read by its ACL as by a policy, and only where ACLs count"):
    val world = World()
    world.setAcl("private", CannedAcl.Private)
    val open = signed("PUT", "/private/open", headers = Headers("x-amz-acl" -> "public-read", "Content-Length" -> "0"))
    assert(world.ask(open)._1.status == 200)
    for method <- Seq("GET", "HEAD") do
      val same = content(world.ask(signed(method, "/private/open")))
      assert(content(world.ask(unsigned(method, "/private/open"))) == same && same._1 == 200, method)
      for path <- Seq("/private/k", "/private/missing") do
        val request = unsigned(method, path)
        assertError(request, world.ask(request), 403, "AccessDenied")
    world.block("private", PublicAccessBlock(ignorePublicAcls = true))
    // What cannot be given by an ACL costs no more than the one call that checks the bucket.
    world.calls = Vector.empty
    val ignored = unsigned("GET", "/private/open")
    assertError(ignored, world.ask(ignored), 403, "AccessDenied")
    assert(world.calls == Vector("getObject"))

  test("ranges, conditions and parts are as for a signed request"):
    val world = World()
    val etag = world.ask(unsigned("HEAD", "/bucket/k"))._1.headers.get("ETag").get
    for
      (query, header, status) <- Seq(
        ("", Seq("Range" -> "bytes=0-1"), 206),
        ("", Seq("If-None-Match" -> etag), 304),
        ("", Seq("If-Match" -> "\"other\""), 412),
        ("partNumber=1", Nil, 200),
        ("partNumber=2", Nil, 400))
      method <- Seq("GET", "HEAD")
    do
      val answer = world.ask(unsigned(method, "/bucket/k", query, header))
      val same = world.ask(signed(method, "/bucket/k", query, headers = Headers(header*)))
      assert(answer._1.status == same._1.status, s"$method $query $header")
      assert(answer._1.status == status, s"$method $query $header")
      if status < 400 then assert(content(answer) == content(same), s"$method $query $header")

  test("a private one is AccessDenied, a missing one NoSuchBucket"):
    val world = World()
    for (bucket, status, error) <- Seq(("private", 403, "AccessDenied"), ("absent", 404, "NoSuchBucket")) do
      for (method, path, query, headers) <- reads(bucket) ++ reads(bucket, key = "missing") do
        val request = unsigned(method, path, query, headers)
        assertError(request, world.ask(request), status, error)

  test("a public bucket that is then restricted is AccessDenied"):
    val world = World()
    world.block("bucket", PublicAccessBlock(restrictPublicBuckets = true))
    for (method, path, query, headers) <- reads("bucket") do
      val request = unsigned(method, path, query, headers)
      assertError(request, world.ask(request), 403, "AccessDenied")

  /** A request for each operation that is never served unsigned, to `bucket` where it names one. */
  private def refused(body: ByteStream): Seq[HttpRequest] =
    val copy = Seq("x-amz-copy-source" -> "/bucket/k")
    def request(method: String, path: String, query: String = "", headers: Seq[(String, String)] = Nil) =
      unsigned(method, path, query, headers :+ ("Content-Length" -> "5"), body)
    Seq(
      request("GET", "/"),
      request("PUT", "/bucket"),
      request("DELETE", "/bucket"),
      request("GET", "/bucket", "versioning"),
      request("PUT", "/bucket", "versioning"),
      request("GET", "/bucket", "uploads"),
      request("GET", "/bucket", "versions"),
      request("POST", "/bucket", "delete"),
      request("PUT", "/bucket/k"),
      request("DELETE", "/bucket/k"),
      request("PUT", "/bucket/new", headers = copy),
      request("PUT", "/bucket/k", "tagging"),
      request("DELETE", "/bucket/k", "tagging"),
      request("POST", "/bucket/k", "uploads"),
      request("PUT", "/bucket/k", "partNumber=1&uploadId=u"),
      request("PUT", "/bucket/k", "partNumber=1&uploadId=u", copy),
      request("POST", "/bucket/k", "uploadId=u"),
      request("DELETE", "/bucket/k", "uploadId=u"),
      request("GET", "/bucket/k", "uploadId=u"),
      request("GET", "/bucket", "acl"),
      request("PUT", "/bucket", "acl", Seq("x-amz-acl" -> "private")),
      request("GET", "/bucket/k", "acl"),
      request("PUT", "/bucket/k", "acl", Seq("x-amz-acl" -> "private")),
      request("GET", "/bucket", "cors"),
      request("PUT", "/bucket", "cors"),
      request("DELETE", "/bucket", "cors"),
      request("GET", "/bucket", "lifecycle"),
      request("PUT", "/bucket", "lifecycle"),
      request("DELETE", "/bucket", "lifecycle"),
      request("GET", "/bucket", "policy"),
      request("PUT", "/bucket", "policy"),
      request("DELETE", "/bucket", "policy"),
      request("GET", "/bucket", "policyStatus"),
      request("GET", "/bucket", "publicAccessBlock"),
      request("PUT", "/bucket", "publicAccessBlock"),
      request("DELETE", "/bucket", "publicAccessBlock"),
      request("GET", "/bucket", "ownershipControls"),
      request("PUT", "/bucket", "ownershipControls"),
      request("DELETE", "/bucket", "ownershipControls"),
      request("GET", "/bucket", "object-lock"),
      request("PUT", "/bucket", "object-lock"),
      request("GET", "/bucket/k", "retention"),
      request("PUT", "/bucket/k", "retention"),
      request("GET", "/bucket/k", "legal-hold"),
      request("PUT", "/bucket/k", "legal-hold"))

  /** Asserts that a request made with a body is refused before that or the storage is touched. */
  private def assertUntouched(world: World, make: ByteStream => HttpRequest): Unit =
    val body = UnreadBody()
    val request = make(body)
    assertError(request, world.ask(request), 403, "AccessDenied")
    val clue = s"${request.method} ${request.rawPath}?${request.rawQuery}"
    assert(world.calls.isEmpty, clue)
    assert(body.reads == 0 && body.cancelled, clue)

  test("every other operation is AccessDenied, storage and body untouched"):
    val operations = refused(ByteStream.empty).map(r => Router.route(r).map(_.operation))
    assert(operations.collect { case Right(o) => o }.toSet == Operation.values.toSet -- Authorization.Unsigned)
    val world = World()
    for i <- operations.indices do assertUntouched(world, refused(_)(i))

  test("a public bucket and object ACL gives an account no other operation"):
    val world = World()
    world.setAcl("bucket", CannedAcl.PublicRead)
    val open = signed("PUT", "/bucket/k", "acl", headers = Headers("x-amz-acl" -> "public-read"))
    assert(world.ask(open)._1.status == 200)
    // The policy gives nothing, so that only the ACLs do.
    world.block("bucket", PublicAccessBlock(restrictPublicBuckets = true))
    assert(world.ask(signed("GET", "/bucket/k", creds = Other))._1.status == 200)
    // Every account's, or judged after a body that these requests lack.
    val others = Set(Operation.ListBuckets, Operation.CreateBucket, Operation.DeleteObjects,
      Operation.CompleteMultipartUpload)
    for request <- refused(ByteStream.empty) if !Router.route(request).exists(r => others(r.operation)) do
      val headers = Headers(request.headers.entries.filterNot(_._1 == "Host")*)
      val sent = signed(request.method, request.rawPath, request.rawQuery, headers = headers, creds = Other)
      assertError(sent, world.ask(sent), 403, "AccessDenied")

  test("what does not route is AccessDenied"):
    val world = World()
    for (method, path, query) <- Seq(
        ("POST", "/bucket", ""),
        ("GET", "/bucket", "website"),
        ("PATCH", "/bucket/k", ""),
        ("GET", "/bucket/" + "k" * 1025, ""),
        ("GET", "/%zz", ""),
        ("GET", "/bucket/k", "a=%zz")) do
      val request = unsigned(method, path, query)
      assert(Router.route(request).isLeft, s"$method $path?$query")
      assertUntouched(world, body => request.copy(body = body))
    // A hostname that no bucket can have.
    assertUntouched(world, body => unsigned("GET", "/k", body = body, host = "a%2Fb.s3.example.com"))

  test("response-* overrides are InvalidRequest"):
    val world = World()
    val names = Seq("content-type", "content-language", "expires", "cache-control", "content-disposition",
      "content-encoding").map("response-" + _)
    for name <- names; method <- Seq("GET", "HEAD") do
      val request = unsigned(method, "/bucket/k", s"$name=x")
      assertError(request, world.ask(request), 400, "InvalidRequest")
      assert(world.calls.isEmpty, name)
    // They stay a signed request's.
    assert(world.ask(signed("GET", "/bucket/k", "response-expires=x"))._1.headers.get("Expires").contains("x"))

  test("a signature is judged even where none is needed"):
    val world = World()
    val unknown = Credentials("AKIAUNKNOWN000000000", "secret", Creds.account)
    def without(request: HttpRequest, parameter: String) =
      request.copy(rawQuery = request.rawQuery.split('&').filterNot(_.startsWith(parameter + "=")).mkString("&"))
    def signedOver(path: String): Seq[(HttpRequest, String)] =
      val good = signed("GET", path)
      val auth = good.headers.get("Authorization").get
      val tampered = auth.dropRight(1) + (if auth.last == '0' then "1" else "0")
      Seq(
        good.copy(headers = good.headers.set("Authorization", tampered)) -> "SignatureDoesNotMatch",
        signed("GET", path, creds = unknown) -> "InvalidAccessKeyId",
        presigned("GET", path, creds = unknown) -> "InvalidAccessKeyId",
        presigned("GET", path, at = clock.instant().minusSeconds(3601)) -> "AccessDenied",
        unsigned("GET", path, headers = Seq("Authorization" -> "Basic x")) -> "InvalidRequest",
        unsigned("GET", path, headers = Seq("Authorization" -> "")) -> "InvalidRequest",
        unsigned("GET", path, headers = Seq("Authorization" -> "AWS AKIA:c2ln")) -> "InvalidRequest",
        unsigned("GET", path, "AWSAccessKeyId=a&Signature=b&Expires=1") -> "InvalidRequest"
      ) ++ Seq("Algorithm", "Credential", "Date", "Expires", "SignedHeaders", "Signature").map: name =>
        without(presigned("GET", path), s"X-Amz-$name") -> "AuthorizationQueryParametersError"
    def said(answer: Answer) =
      val doc = TestXml.parse(answer._2)
      (answer._1.status, TestXml.child(doc, "Code"), TestXml.child(doc, "Message"))
    for ((public, error), (priv, _)) <- signedOver("/bucket/k").zip(signedOver("/private/k")) do
      val answer = world.ask(public)
      assert(code(answer).contains(error), public)
      assert(said(answer) == said(world.ask(priv)), public)
    assert(world.calls.isEmpty)

  test("keys are matched as decoded"):
    val world = World()
    for path <- Seq("/partly/a%20b/1", "/partly/%C3%A91", "/partly/x%2By") do
      val (r, body) = world.ask(unsigned("GET", path))
      assert(r.status == 200 && String(body, UTF_8) == s"at $path", path)
    assert(String(world.ask(unsigned("GET", "/partly/x+y"))._2, UTF_8) == "at /partly/x%2By")
    val other = unsigned("GET", "/partly/k")
    assertError(other, world.ask(other), 403, "AccessDenied")
    // `?` is a wildcard in a policy, which is not served, and a character like any other in a key.
    val wildcard = policy(allow("s3:GetObject", "bucket/q?*")).getBytes(UTF_8)
    val put = signed("PUT", "/bucket", "policy", body = ByteStream(wildcard),
      headers = Headers("Content-Length" -> wildcard.length.toString))
    assertError(put, world.ask(put), 501, "NotImplemented")
    assert(String(world.ask(unsigned("GET", "/bucket/q%3F"))._2, UTF_8) == "at /bucket/q%3F")

  test("the bucket's hostname works"):
    val world = World()
    val (r, body) = world.ask(unsigned("GET", "/k", host = "bucket.s3.example.com"))
    assert(r.status == 200 && String(body, UTF_8) == "at /bucket/k")
    val denied = unsigned("GET", "/k", host = "private.s3.example.com")
    assertError(denied, world.ask(denied), 403, "AccessDenied")

  /** The keys of each page of `partly`, two a page, from the one that `query` asks for; `next` finds how the following
    * one is asked for.
    */
  private def pages(world: World, query: String, next: org.w3c.dom.Element => String): Vector[Vector[String]] =
    def from(position: String): Vector[Vector[String]] =
      val answer = world.ask(unsigned("GET", "/partly", s"$query&max-keys=2$position"))
      assert(answer._1.status == 200, String(answer._2, UTF_8))
      val doc = TestXml.parse(answer._2)
      val contents = doc.getElementsByTagNameNS("*", "Key")
      val keys = (0 until contents.getLength).map(contents.item(_).getTextContent).toVector
      if TestXml.child(doc, "IsTruncated").contains("true") then keys +: from(next(doc)) else Vector(keys)
    from("")

  /** Asserts that both ways of listing `prefix` page by page find all of `p/`. */
  private def assertPages(world: World, prefix: String): Unit =
    val expected = Vector(Vector("p/1", "p/2"), Vector("p/3", "p/4"), Vector("p/5"))
    assert(pages(world, s"prefix=$prefix",
      doc => "&marker=" + doc.getElementsByTagNameNS("*", "Key").item(1).getTextContent) == expected)
    assert(pages(world, s"list-type=2&prefix=$prefix",
      doc => "&continuation-token=" + TestXml.child(doc, "NextContinuationToken").get) == expected)

  test("a public prefix is listed page by page"):
    val world = World()
    assertPages(world, "p/")
    val token = ListOperations.encodeToken("p/2")
    for query <- Seq("max-keys=2", "marker=p/2", "list-type=2&max-keys=2", s"list-type=2&continuation-token=$token",
        "prefix=", "prefix=k") do
      val request = unsigned("GET", "/partly", query)
      assertError(request, world.ask(request), 403, "AccessDenied")

  test("with StringEquals only that very prefix is listed"):
    val world = World()
    def only(prefix: String): Unit = world.putPolicy("partly", policy(
      allow("s3:ListBucket", "partly", s""","Condition":{"StringEquals":{"s3:prefix":"$prefix"}}""")))
    def assertDenied(queries: String*): Unit =
      for query <- queries; version <- Seq("", "list-type=2&") do
        val request = unsigned("GET", "/partly", version + query)
        assertError(request, world.ask(request), 403, "AccessDenied")
    only("p")
    assertPages(world, "p")
    assertDenied("prefix=p/", "prefix=p/1", "prefix=P", "prefix=", "", "marker=p", "delimiter=p")
    val head = unsigned("HEAD", "/partly")
    assertError(head, world.ask(head), 403, "AccessDenied")
    only("")
    assert(world.ask(unsigned("GET", "/partly", "prefix="))._1.status == 200)
    assertDenied("", "prefix=p")

  test("a missing key is told only where everyone may list it"):
    val world = World()
    for
      (path, status, error) <- Seq(
        ("/bucket/missing", 404, "NoSuchKey"),
        ("/partly/p/missing", 404, "NoSuchKey"),
        ("/partly/a%20b/missing", 403, "AccessDenied"))
      method <- Seq("GET", "HEAD")
    do
      val request = unsigned(method, path)
      assertError(request, world.ask(request), status, error)

  test("with an Origin, an unsigned request has its CORS headers, refused or not"):
    val world = World()
    val origin = Seq("Origin" -> "https://a")
    for bucket <- Seq("bucket", "private", "partly") do
      world.putCors(bucket, CorsRule(Vector("GET"), Vector("https://a")))
    def assertCors(answer: Answer, path: String): Unit =
      assert(answer._1.headers.get("Access-Control-Allow-Origin").contains("https://a"), path)
    val read = world.ask(unsigned("GET", "/bucket/k", headers = origin))
    assert(read._1.status == 200 && String(read._2, UTF_8) == "at /bucket/k")
    assertCors(read, "/bucket/k")
    for (path, query, status, error) <- Seq(
        ("/private/k", "", 403, "AccessDenied"),
        ("/bucket", "policy", 403, "AccessDenied"),
        ("/bucket/missing", "", 404, "NoSuchKey"),
        ("/partly/a%20b/missing", "", 403, "AccessDenied")) do
      val request = unsigned("GET", path, query, origin)
      val answer = world.ask(request)
      assertError(request, answer, status, error)
      assertCors(answer, path)
