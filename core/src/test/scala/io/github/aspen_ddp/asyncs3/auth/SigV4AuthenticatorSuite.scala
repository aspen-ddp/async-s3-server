package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.time.{Clock, Duration, Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

class SigV4AuthenticatorSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val Now = Instant.parse("2013-05-24T00:00:00Z")
  private val Akid = "AKIAIOSFODNN7EXAMPLE"
  private val Secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
  private val Creds = Credentials(Akid, Secret, AccountId.hashOf(Akid))
  private val S3Date = "20130524T000000Z"
  private val ExampleHost = "examplebucket.s3.amazonaws.com"

  private val lookups = new AtomicInteger()
  private val provider = new CredentialProvider:
    private val static = CredentialProvider.static(Creds)
    def lookup(accessKeyId: String): Future[Option[Credentials]] =
      lookups.incrementAndGet()
      static.lookup(accessKeyId)

  private val authenticator = SigV4Authenticator("us-east-1", provider, Clock.fixed(Now, ZoneOffset.UTC))

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)
  private def latin1(s: String): String = new String(s.getBytes(UTF_8), ISO_8859_1)

  private def ok(r: HttpRequest): Authenticated = await(authenticator.authenticate(r))

  /** The error `r` fails with; `beforeLookup` asserts the credential provider was not consulted. */
  private def err(r: HttpRequest, beforeLookup: Boolean = true): S3Error =
    val before = lookups.get()
    val e = await(authenticator.authenticate(r).failed).asInstanceOf[S3Error]
    if beforeLookup then assert(lookups.get() == before, s"lookup called for ${e.code}")
    e

  private def req(method: String = "GET", path: String = "/b", query: String = "", headers: Headers = Headers.empty,
    body: ByteStream = ByteStream.empty) = HttpRequest(method, path, query, headers, body)

  private def signed(r: HttpRequest = req(), at: Instant = Now, payload: String = SigV4.UnsignedPayload,
    creds: Credentials = Creds) = TestSigner.sign(r, creds, "us-east-1", at, payload)

  private def withAuth(r: HttpRequest, f: String => String): HttpRequest =
    r.copy(headers = r.headers.set("Authorization", f(r.headers.get("Authorization").get)))

  /** One of AWS's S3 examples, as a client sends it. */
  private def example(method: String, path: String, query: String, payload: String, signedHeaders: String,
    signature: String, extra: Seq[(String, String)] = Nil, body: ByteStream = ByteStream.empty): HttpRequest =
    val headers = Headers(("Host" -> ExampleHost) +: extra :+ ("x-amz-content-sha256" -> payload) :+
      ("x-amz-date" -> S3Date) :+ ("Authorization" ->
        s"AWS4-HMAC-SHA256 Credential=$Akid/20130524/us-east-1/s3/aws4_request,SignedHeaders=$signedHeaders,Signature=$signature")*)
    req(method, path, query, headers, body)

  private val PutHash = "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072"
  private def putExample(body: String) = example("PUT", "/test$file.text", "", PutHash,
    "date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class",
    "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd",
    Seq("Date" -> "Fri, 24 May 2013 00:00:00 GMT", "x-amz-storage-class" -> "REDUCED_REDUNDANCY"),
    ByteStream(body.getBytes(UTF_8)))

  test("AWS's S3 examples authenticate"):
    val requests = Seq(
      example("GET", "/test.txt", "", SigV4.EmptySha256, "host;range;x-amz-content-sha256;x-amz-date",
        "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41", Seq("Range" -> "bytes=0-9")),
      putExample("Welcome to Amazon S3."),
      example("GET", "/", "lifecycle", SigV4.EmptySha256, "host;x-amz-content-sha256;x-amz-date",
        "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"),
      example("GET", "/", "max-keys=2&prefix=J", SigV4.EmptySha256, "host;x-amz-content-sha256;x-amz-date",
        "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"))
    for r <- requests do assert(ok(r).accessKeyId == Akid, r.rawPath)

  test("a signed body reads back unchanged"):
    val a = ok(putExample("Welcome to Amazon S3."))
    assert(new String(await(ByteStream.readAll(a.body, 1024)), UTF_8) == "Welcome to Amazon S3.")

  test("a tampered signed body fails at its end with XAmzContentSHA256Mismatch"):
    val a = ok(putExample("Welcome to Amazon S4."))
    val e = intercept[S3Error.XAmzContentSHA256Mismatch](await(ByteStream.readAll(a.body, 1024)))
    assert(e.extraFields.head == ("ClientComputedContentSHA256" -> PutHash))
    assert(e.extraFields(1)._2 == SigV4.sha256Hex("Welcome to Amazon S4.".getBytes(UTF_8)))

  test("raw UTF-8 bytes in path, query and header values verify against the client's bytes"):
    val r = req("GET", latin1("/examplebucket/café"), "prefix=a+b&list-type=2", Headers(
      "Host" -> "localhost:9000", "x-amz-content-sha256" -> SigV4.UnsignedPayload, "x-amz-date" -> S3Date,
      "x-amz-meta-name" -> latin1("café  au lait"),
      "Authorization" -> (s"AWS4-HMAC-SHA256 Credential=$Akid/20130524/us-east-1/s3/aws4_request, " +
        "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-meta-name, " +
        "Signature=47e9bb16112b83f6db64bed5ff838eaf98d90be1a9fdf267fd3a804e1ddac8de")))
    assert(ok(r).accessKeyId == Akid)

  test("the Date header stands in for x-amz-date"):
    val headers = Headers("Host" -> "h", "Date" -> "Fri, 24 May 2013 00:00:00 GMT",
      "x-amz-content-sha256" -> SigV4.UnsignedPayload)
    val signedNames = Seq("date", "host", "x-amz-content-sha256")
    val creq = SigV4.canonicalRequest("GET", "/b", "", headers, signedNames, SigV4.UnsignedPayload)
    val scope = SigV4.scope("20130524", "us-east-1", "s3")
    val sig = SigV4.signature(SigV4.signingKey(Secret, "20130524", "us-east-1", "s3"),
      SigV4.stringToSign(S3Date, scope, creq))
    val r = req(headers = headers.add("Authorization",
      s"AWS4-HMAC-SHA256 Credential=$Akid/$scope, SignedHeaders=date;host;x-amz-content-sha256, Signature=$sig"))
    assert(ok(r).accessKeyId == Akid)

  test("TestSigner requests authenticate, with or without spaces after commas"):
    assert(ok(signed()).accessKeyId == Akid)
    assert(ok(withAuth(signed(), _.replace(", ", ","))).accessKeyId == Akid)

  test("1: no Authorization header"):
    assert(err(req()).isInstanceOf[S3Error.AccessDenied])
    for q <- Seq("X-Amz-Signature=abc", "X-Amz-Algorithm=AWS4-HMAC-SHA256", "X-Amz-Credential=a") do
      assert(err(req(query = q)).isInstanceOf[S3Error.AuthorizationQueryParametersError], q)

  test("2: other authorization mechanisms are not supported"):
    val e = err(req(headers = Headers("Authorization" -> "AWS AKID:c2lnbmF0dXJl")))
    assert(e.isInstanceOf[S3Error.InvalidRequest])
    assert(e.getMessage.contains("Please use AWS4-HMAC-SHA256"))

  test("3: a header without its three components is malformed"):
    assert(err(withAuth(signed(), _.replaceAll(", Signature=[0-9a-f]+", ""))).isInstanceOf[
      S3Error.AuthorizationHeaderMalformed])
    assert(err(withAuth(signed(), _ + ", Signature=00")).isInstanceOf[S3Error.AuthorizationHeaderMalformed])
    assert(err(withAuth(signed(), _.replace("SignedHeaders=", "SignedHeaders=;"))).isInstanceOf[
      S3Error.AuthorizationHeaderMalformed])

  test("4: credential scope"):
    assert(err(withAuth(signed(), _.replace(s"$Akid/", ""))).isInstanceOf[S3Error.AuthorizationHeaderMalformed])
    val region = err(TestSigner.sign(req(), Creds, "us-west-2", Now))
    assert(region.isInstanceOf[S3Error.AuthorizationHeaderMalformed])
    assert(region.extraFields == Seq("Region" -> "us-east-1"))
    assert(err(withAuth(signed(), _.replace("/s3/", "/ec2/"))).isInstanceOf[S3Error.AuthorizationHeaderMalformed])
    assert(err(withAuth(signed(), _.replace("aws4_request", "aws4_foo"))).isInstanceOf[
      S3Error.AuthorizationHeaderMalformed])

  test("5: request time"):
    val noDate = signed()
    val e = err(noDate.copy(headers = Headers(noDate.headers.entries.filterNot(_._1 == "x-amz-date"))))
    assert(e.isInstanceOf[S3Error.AccessDenied])
    assert(e.getMessage == "AWS authentication requires a valid Date or x-amz-date header")
    val bad = signed()
    assert(err(bad.copy(headers = bad.headers.set("x-amz-date", "2013-05-24"))).isInstanceOf[S3Error.AccessDenied])
    assert(err(withAuth(signed(), _.replace("/20130524/", "/20130525/"))).isInstanceOf[
      S3Error.AuthorizationHeaderMalformed])

  test("6: clock skew of 15 minutes is allowed, one second more is not"):
    val skew = Duration.ofMinutes(15)
    assert(ok(signed(at = Now.minus(skew))).accessKeyId == Akid)
    assert(ok(signed(at = Now.plus(skew))).accessKeyId == Akid)
    for at <- Seq(Now.minus(skew).minusSeconds(1), Now.plus(skew).plusSeconds(1)) do
      val r = signed(at = at)
      val e = err(r)
      assert(e.isInstanceOf[S3Error.RequestTimeTooSkewed])
      assert(e.extraFields.head == ("RequestTime" -> r.headers.get("x-amz-date").get))
      assert(e.extraFields(1) == ("ServerTime" -> "2013-05-24T00:00:00Z"))

  test("7: x-amz-content-sha256"):
    val r = signed()
    assert(err(r.copy(headers = Headers(r.headers.entries.filterNot(_._1 == "x-amz-content-sha256")))).isInstanceOf[
      S3Error.InvalidRequest])
    val bad = err(signed(payload = "abc"))
    assert(bad.isInstanceOf[S3Error.InvalidArgument])
    assert(bad.extraFields == Seq("ArgumentName" -> "x-amz-content-sha256", "ArgumentValue" -> "abc"))
    val ecdsa = err(signed(payload = "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD"), beforeLookup = false)
    assert(ecdsa.isInstanceOf[S3Error.NotImplemented])

  test("8: host and every x-amz-* header must be signed"):
    val r = signed()
    val e = err(r.copy(headers = r.headers.add("x-amz-meta-a", "1")))
    assert(e.code == "AccessDenied")
    assert(e.extraFields == Seq("HeadersNotSigned" -> "x-amz-meta-a"))
    val noHost = err(withAuth(signed(), _.replace("host;", "")))
    assert(noHost.extraFields == Seq("HeadersNotSigned" -> "host"))

  test("9: a path that cannot be decoded"):
    assert(err(signed(req(path = "/b"))
      .copy(rawPath = "/b/%zz")).isInstanceOf[S3Error.InvalidURI])

  test("10: unknown access key"):
    val e = err(signed(creds = Credentials("AKIDNOPE", Secret, Creds.account)), beforeLookup = false)
    assert(e.isInstanceOf[S3Error.InvalidAccessKeyId])
    assert(e.extraFields == Seq("AWSAccessKeyId" -> "AKIDNOPE"))

  test("11: signature mismatch"):
    val r = withAuth(signed(), a => a.dropRight(1) + (if a.last == '0' then "1" else "0"))
    val e = err(r, beforeLookup = false)
    assert(e.isInstanceOf[S3Error.SignatureDoesNotMatch])
    val f = e.extraFields.toMap
    assert(f("AWSAccessKeyId") == Akid)
    assert(f("StringToSignBytes").startsWith("41 57 53 34"))
    val signedNames = r.headers.get("Authorization").get.split("SignedHeaders=")(1).takeWhile(_ != ',').split(';')
    assert(f("CanonicalRequest") ==
      SigV4.canonicalRequest("GET", "/b", "", r.headers, signedNames.toSeq, SigV4.UnsignedPayload))
    assert(err(signed(creds = Credentials(Akid, "wrong", Creds.account)), beforeLookup = false)
      .isInstanceOf[S3Error.SignatureDoesNotMatch])

  test("checks before the credential lookup win over an unknown key"):
    val e = err(signed(at = Now.minusSeconds(3600), creds = Credentials("AKIDNOPE", Secret, Creds.account)))
    assert(e.isInstanceOf[S3Error.RequestTimeTooSkewed])

  test("header names are lowercased independently of the default locale"):
    val saved = java.util.Locale.getDefault
    java.util.Locale.setDefault(java.util.Locale.forLanguageTag("tr-TR"))
    try
      // In Turkish, "I".toLowerCase is a dotless i, so a locale-sensitive check would find x-amz-meta-ıd unsigned.
      val r = signed(req(headers = Headers("X-Amz-Meta-Id" -> "1")))
      assert(ok(r).accessKeyId == Akid)
    finally java.util.Locale.setDefault(saved)

  test("an Authorization header with presigned or SigV2 query parameters is InvalidArgument"):
    for q <- Seq("X-Amz-Signature=abc", "X-Amz-Algorithm=AWS4-HMAC-SHA256", "X-Amz-Credential=a",
      "AWSAccessKeyId=a&Signature=b") do
      val r = signed(req(query = q))
      val e = err(r)
      assert(e.isInstanceOf[S3Error.InvalidArgument], q)
      assert(e.getMessage.startsWith("Only one auth mechanism allowed"), q)
      assert(e.extraFields == Seq("ArgumentName" -> "Authorization",
        "ArgumentValue" -> r.headers.get("Authorization").get), q)
    assert(ok(signed(req(query = "Signature=b"))).accessKeyId == Akid)

  test("isUnsigned"):
    def sent(query: String = "", headers: (String, String)*) = req(query = query, headers = Headers(headers*))
    val unsigned = Seq(sent(), sent("", "x-amz-date" -> S3Date), sent(s"X-Amz-Date=$S3Date"),
      sent("AWSAccessKeyId=a"), sent("Signature=b"), sent("prefix=%zz"))
    for r <- unsigned do
      assert(SigV4Authenticator.isUnsigned(r), r)
      assert(err(r) == S3Error.AccessDenied(), r)
    val signing = Seq(sent("", "Authorization" -> ""), sent("", "authorization" -> "Basic x"),
      sent("X-Amz-Algorithm="), sent("X-Amz-Credential=a"), sent("X-Amz-Signature=a"), sent("X-Amz-Signatur%65=a"),
      sent("AWSAccessKeyId=a&Signature=b"), signed(), presigned())
    for r <- signing do assert(!SigV4Authenticator.isUnsigned(r), r)
    for r <- signing.dropRight(2) do assert(err(r) != S3Error.AccessDenied(), r)

  // Presigned URLs

  private def presigned(r: HttpRequest = req(), at: Instant = Now, expires: String = "3600",
    hash: String = SigV4.UnsignedPayload): HttpRequest = TestSigner.presign(r, Creds, "us-east-1", at, expires, hash)

  /** `r` with the query parameter `name` given once for each of `values` (raw), so not at all for none. */
  private def withParameter(r: HttpRequest, name: String, values: String*): HttpRequest =
    val others = r.rawQuery.split('&').toSeq.filterNot(_.startsWith(s"$name="))
    assert(others.size == r.rawQuery.split('&').length - 1, name)
    r.copy(rawQuery = (others ++ values.map(v => s"$name=$v")).mkString("&"))

  private def parameter(r: HttpRequest, name: String): String =
    r.rawQuery.split('&').find(_.startsWith(s"$name=")).get.substring(name.length + 1)

  test("AWS's presigned example authenticates"):
    val query = "X-Amz-Algorithm=AWS4-HMAC-SHA256" +
      "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z" +
      "&X-Amz-Expires=86400&X-Amz-SignedHeaders=host" +
      "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
    val a = ok(req(path = "/test.txt", query = query, headers = Headers("Host" -> ExampleHost)))
    assert(a.accessKeyId == Akid && a.presigned)
    assert(!ok(signed()).presigned)

  test("a presigned URL works until its expiry, and not from it on"):
    assert(ok(presigned(at = Now.minusSeconds(3599))).presigned)
    val e = err(presigned(at = Now.minusSeconds(3600)))
    assert(e.code == "AccessDenied" && e.status == 403 && e.getMessage == "Request has expired")
    assert(e.extraFields == Seq("X-Amz-Expires" -> "3600", "Expires" -> "2013-05-24T00:00:00Z",
      "ServerTime" -> "2013-05-24T00:00:00Z"))

  test("the limits of X-Amz-Expires"):
    assert(ok(presigned(expires = "604800")).presigned)
    for bad <- Seq("604801", "99999999999999999999", "1h", "+5", "1.5") do
      assert(err(presigned(expires = bad)).code == "AuthorizationQueryParametersError", bad)
    for past <- Seq("0", "-1", "-99999999999999999999") do
      assert(err(presigned(expires = past)).getMessage == "Request has expired", past)
      // Not even when it was signed by a clock ahead of the server's.
      assert(err(presigned(at = Now.plusSeconds(900), expires = past)).getMessage == "Request has expired", past)

  test("a presigned URL from the future is refused beyond 15 minutes"):
    assert(ok(presigned(at = Now.plusSeconds(900))).presigned)
    val e = err(presigned(at = Now.plusSeconds(901)))
    assert(e.code == "AccessDenied" && e.getMessage == "Request is not valid yet")

  test("each presign parameter missing, empty or repeated"):
    assert(SigV4Authenticator.PresignParameters == Set("X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date",
      "X-Amz-Expires", "X-Amz-SignedHeaders", "X-Amz-Signature"))
    val r = presigned()
    for name <- SigV4Authenticator.PresignParameters do
      val value = parameter(r, name)
      assert(ok(withParameter(r, name, value)).presigned, name)
      for values <- Seq(Nil, Seq(""), Seq(value, value)) do
        val e = err(withParameter(r, name, values*))
        assert(e.code == "AuthorizationQueryParametersError", s"$name $values")
        assert(e.getMessage == "Query-string authentication version 4 requires the X-Amz-Algorithm, " +
          "X-Amz-Credential, X-Amz-Signature, X-Amz-Date, X-Amz-SignedHeaders, and X-Amz-Expires parameters.")

  test("the algorithm, credential and date are checked"):
    val r = presigned()
    val credential = parameter(r, "X-Amz-Credential")
    for (name, value) <- Seq(
        "X-Amz-Algorithm" -> "AWS4-ECDSA-P256-SHA256",
        "X-Amz-Credential" -> credential.replace(s"$Akid%2F", ""),
        "X-Amz-Credential" -> credential.replace("%2Fs3%2F", "%2Fec2%2F"),
        "X-Amz-Credential" -> credential.replace("aws4_request", "aws5_request"),
        "X-Amz-Credential" -> credential.replace("20130524", "20130523"),
        "X-Amz-Date" -> "20130524",
        "X-Amz-SignedHeaders" -> "host%3B") do
      val e = err(withParameter(r, name, value))
      assert(e.code == "AuthorizationQueryParametersError" && e.status == 400, s"$name=$value")
      assert(e.extraFields.isEmpty, s"$name=$value")
    val region = err(TestSigner.presign(req(), Creds, "eu-west-1", Now))
    assert(region.code == "AuthorizationQueryParametersError")
    assert(region.extraFields == Seq("Region" -> "us-east-1"))

  test("changing anything signed is SignatureDoesNotMatch"):
    val r = presigned(req(query = "prefix=a", headers = Headers("x-amz-meta-a" -> "1")))
    assert(ok(r).presigned)
    val last = parameter(r, "X-Amz-Signature").last
    for (what, changed) <- Seq(
        "method" -> r.copy(method = "PUT"),
        "path" -> r.copy(rawPath = "/c"),
        "added parameter" -> r.copy(rawQuery = r.rawQuery + "&versionId=null"),
        "changed parameter" -> withParameter(r, "prefix", "b"),
        "expiry" -> withParameter(r, "X-Amz-Expires", "3601"),
        "host" -> r.copy(headers = r.headers.set("Host", "other")),
        "header" -> r.copy(headers = r.headers.set("x-amz-meta-a", "2")),
        "header left out" -> r.copy(headers = Headers(r.headers.entries.filterNot(_._1 == "x-amz-meta-a"))),
        "signature" -> r.copy(rawQuery = r.rawQuery.dropRight(1) + (if last == '0' then "1" else "0"))) do
      assert(err(changed, beforeLookup = false).code == "SignatureDoesNotMatch", what)
    assert(ok(r.copy(headers = r.headers.add("Range", "bytes=0-1"))).presigned)

  test("a presigned URL of an unknown access key"):
    val nobody = Credentials("AKIDNOPE", Secret, Creds.account)
    assert(err(TestSigner.presign(req(), nobody, "us-east-1", Now), beforeLookup = false).code == "InvalidAccessKeyId")
    assert(err(TestSigner.presign(req(), nobody, "us-east-1", Now.minusSeconds(3600))).getMessage ==
      "Request has expired")

  test("an unsigned x-amz-* header is refused"):
    val r = presigned()
    assert(err(r.copy(headers = r.headers.add("x-amz-meta-a", "1"))) == S3Error.HeadersNotSigned(Seq("x-amz-meta-a")))
    assert(err(withParameter(r, "X-Amz-SignedHeaders", "range")) == S3Error.HeadersNotSigned(Seq("host")))

  test("the payload hash of a presigned PUT"):
    def put(body: String, query: String = "", headers: Headers = Headers.empty) =
      req("PUT", "/b/k", query, headers, ByteStream(body.getBytes(UTF_8)))
    def read(r: HttpRequest): Future[String] = ByteStream.readAll(ok(r).body, 1024).map(String(_, UTF_8))
    val inQuery = put(_, query = s"X-Amz-Content-Sha256=$PutHash")
    val inHeader = put(_, headers = Headers("x-amz-content-sha256" -> PutHash))
    for r <- Seq(inQuery, inHeader) do
      assert(await(read(presigned(r("Welcome to Amazon S3."), hash = PutHash))) == "Welcome to Amazon S3.")
      val e = await(read(presigned(r("Welcome to Amazon S4."), hash = PutHash)).failed)
      assert(e.asInstanceOf[S3Error].code == "XAmzContentSHA256Mismatch")
      // The hash the request says is the one that must have been signed.
      assert(err(presigned(r("Welcome to Amazon S3.")), beforeLookup = false).code == "SignatureDoesNotMatch")
    for unsigned <- Seq(PutHash, "junk") do
      val r = presigned(put("anything"))
      assert(await(read(r.copy(headers = r.headers.add("x-amz-content-sha256", unsigned)))) == "anything", unsigned)
    for r <- Seq(put("a", query = "x-amz-content-sha256=junk"),
        put("a", headers = Headers("x-amz-content-sha256" -> "junk"))) do
      assert(err(presigned(r, hash = "junk")).code == "InvalidArgument")

  test("aws-chunked is refused with a presigned URL"):
    val refused = S3Error.InvalidRequest("aws-chunked bodies are not supported with presigned URLs")
    val hash = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
    val header = Headers("x-amz-content-sha256" -> hash)
    assert(err(presigned(req("PUT", "/b/k", s"x-amz-content-sha256=$hash"), hash = hash)) == refused)
    assert(err(presigned(req("PUT", "/b/k", headers = header), hash = hash)) == refused)
    for query <- Seq("", s"X-Amz-Content-Sha256=${SigV4.UnsignedPayload}") do
      val r = presigned(req("PUT", "/b/k", query))
      assert(ok(r).presigned)
      assert(err(r.copy(headers = r.headers.add("x-amz-content-sha256", hash))) == refused)

  test("an x-amz-trailer header is refused with a presigned URL, signed or not"):
    val refused = S3Error.InvalidRequest("x-amz-trailer is not supported with presigned URLs")
    val trailer = "x-amz-trailer" -> "x-amz-checksum-crc32"
    assert(err(presigned(req("PUT", "/b/k", headers = Headers(trailer)))) == refused)
    val r = presigned(req("PUT", "/b/k"))
    assert(err(r.copy(headers = r.headers.add(trailer._1, trailer._2))) == refused)

  test("a SigV2 query says what to change"):
    val e = err(req(query = "AWSAccessKeyId=a&Signature=b"))
    assert(e.isInstanceOf[S3Error.InvalidRequest])
    assert(e.getMessage.contains("Signature Version 4"))
    assert(e.getMessage.contains("Config(signature_version='s3v4')"))

  // aws-chunked

  private val Data1 = Array.fill(65536)('a'.toByte)
  private val Data2 = Array.fill(1024)('a'.toByte)
  private def readBody(a: Authenticated): Array[Byte] = await(ByteStream.readAll(a.body, 1 << 20))

  test("AWS's aws-chunked example authenticates and decodes"):
    val seed = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"
    val signing = ChunkSigning(Akid, SigV4.signingKey(Secret, "20130524", "us-east-1", "s3"), S3Date,
      "20130524/us-east-1/s3/aws4_request", seed, "")
    val body = TestSigner.awsChunked(Seq(Data1, Data2), Some(signing), None)
    // The encoder is pinned to AWS's published chunk signatures.
    val text = new String(body, ISO_8859_1)
    assert(body.length == 66824)
    assert(text.startsWith("10000;chunk-signature=ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648\r\n"))
    assert(text.contains("\r\n400;chunk-signature=0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497\r\n"))
    assert(text.endsWith("\r\n0;chunk-signature=b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9\r\n\r\n"))
    val r = example("PUT", "/examplebucket/chunkObject.txt", "", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
      "content-encoding;content-length;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-storage-class",
      seed, Seq("Content-Encoding" -> "aws-chunked", "Content-Length" -> "66824",
        "x-amz-decoded-content-length" -> "66560", "x-amz-storage-class" -> "REDUCED_REDUNDANCY"), ByteStream(body))
    // The aws-chunked example is path-style, on s3.amazonaws.com.
    val a = ok(r.copy(headers = r.headers.set("Host", "s3.amazonaws.com")))
    assert(a.decodedLength == Some(66560L))
    assert(a.trailing.isEmpty)
    assert(readBody(a).sameElements(Data1 ++ Data2))

  private def streaming(payload: String, decoded: Option[String], trailer: Option[String],
    body: Seq[Array[Byte]] => Option[ChunkSigning] => Array[Byte] = _ => _ => Array.emptyByteArray): HttpRequest =
    val headers = Headers(decoded.map("x-amz-decoded-content-length" -> _).toSeq ++
      trailer.map("x-amz-trailer" -> _).toSeq*)
    val r = signed(req("PUT", "/b/k", headers = headers), payload = payload)
    val signing = TestSigner.chunkSigning(r, Creds, "us-east-1")
    r.copy(body = ByteStream(body(Seq(Data1, Data2))(Some(signing))))

  test("a signed aws-chunked body with a trailer authenticates; the trailer is read at the end"):
    val r = streaming("STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", Some("66560"), Some("x-amz-checksum-crc32c"),
      data => signing => TestSigner.awsChunked(data, signing, Some("x-amz-checksum-crc32c" -> "sOO8/Q==")))
    val a = ok(r)
    assert(a.decodedLength == Some(66560L))
    assert(a.trailing.map(_.algorithm) == Some(io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm.CRC32C))
    assert(a.trailing.get.value().isEmpty)
    assert(readBody(a).length == 66560)
    assert(a.trailing.get.value() == Some("sOO8/Q=="))

  test("an unsigned aws-chunked body with a trailer authenticates"):
    val r = streaming("STREAMING-UNSIGNED-PAYLOAD-TRAILER", Some("66560"), Some(" X-Amz-Checksum-CRC32C "),
      data => _ => TestSigner.awsChunked(data, None, Some("x-amz-checksum-crc32c" -> "sOO8/Q==")))
    val a = ok(r)
    assert(readBody(a).length == 66560)
    assert(a.trailing.get.value() == Some("sOO8/Q=="))

  test("a tampered signed chunk fails as the body is read"):
    val r = streaming("STREAMING-AWS4-HMAC-SHA256-PAYLOAD", Some("66560"), None,
      data => signing =>
        val b = TestSigner.awsChunked(data, signing, None)
        b(100) = 'b'
        b)
    val e = await(ByteStream.readAll(ok(r).body, 1 << 20).failed)
    assert(e.isInstanceOf[S3Error.SignatureDoesNotMatch])

  test("x-amz-decoded-content-length is required and must be a non-negative integer"):
    assert(err(streaming("STREAMING-AWS4-HMAC-SHA256-PAYLOAD", None, None)).isInstanceOf[S3Error.MissingContentLength])
    assert(err(streaming("STREAMING-UNSIGNED-PAYLOAD-TRAILER", None, Some("x-amz-checksum-crc32"))).isInstanceOf[
      S3Error.MissingContentLength])
    for v <- Seq("abc", "-1", "") do
      val e = err(streaming("STREAMING-AWS4-HMAC-SHA256-PAYLOAD", Some(v), None))
      assert(e.isInstanceOf[S3Error.InvalidArgument], v)
      assert(e.extraFields == Seq("ArgumentName" -> "x-amz-decoded-content-length", "ArgumentValue" -> v))

  test("x-amz-trailer must name one checksum header, and only with a trailer payload"):
    val names = "x-amz-trailer must name one of x-amz-checksum-crc32, x-amz-checksum-crc32c, " +
      "x-amz-checksum-crc64nvme, x-amz-checksum-sha1, x-amz-checksum-sha256, x-amz-checksum-sha512, " +
      "x-amz-checksum-md5, x-amz-checksum-xxhash64, x-amz-checksum-xxhash3, x-amz-checksum-xxhash128"
    for t <- Seq(None, Some("x-amz-checksum-sha384"), Some("x-amz-checksum-crc32,x-amz-checksum-sha1")) do
      val e = err(streaming("STREAMING-UNSIGNED-PAYLOAD-TRAILER", Some("1"), t))
      assert(e == S3Error.InvalidRequest(names), t)
    val only = "x-amz-trailer is only allowed with a STREAMING-*-TRAILER x-amz-content-sha256"
    assert(err(streaming(SigV4.UnsignedPayload, None, Some("x-amz-checksum-crc32"))) == S3Error.InvalidRequest(only))
    assert(err(streaming("STREAMING-AWS4-HMAC-SHA256-PAYLOAD", Some("1"), Some("x-amz-checksum-crc32"))) ==
      S3Error.InvalidRequest(only))
