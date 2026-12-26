package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.http.Headers
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import org.scalatest.funsuite.AnyFunSuite

class SigV4Suite extends AnyFunSuite:
  import SigV4.*

  /** A string as the byte string an adapter delivers: one char per UTF-8 byte. */
  private def latin1(s: String): String = new String(s.getBytes(UTF_8), ISO_8859_1)

  private case class Vector(
    method: String, rawPath: String, rawQuery: String, headers: Headers, signed: Seq[String], payloadHash: String)

  private def creq(v: Vector): String =
    canonicalRequest(v.method, canonicalUri(v.rawPath).get, canonicalQuery(v.rawQuery).get, v.headers, v.signed,
      v.payloadHash)

  private def sign(v: Vector, secret: String, amzDate: String, region: String, service: String): String =
    val date = amzDate.take(8)
    val sts = stringToSign(amzDate, scope(date, region, service), creq(v))
    signature(signingKey(secret, date, region, service), sts)

  // AWS signing test suite (awslabs/aws-c-auth, tests/aws-signing-test-suite/v4)
  private val SuiteSecret = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
  private val SuiteDate = "20150830T123600Z"
  private def suite(method: String, path: String, query: String, extra: (String, String)*)(signed: String*) =
    Vector(method, path, query, Headers(("Host" -> "example.amazonaws.com") +: extra :+ ("X-Amz-Date" -> SuiteDate)*),
      if signed.isEmpty then Seq("host", "x-amz-date") else signed, EmptySha256)
  private def suiteSign(v: Vector) = sign(v, SuiteSecret, SuiteDate, "us-east-1", "service")

  test("get-vanilla"):
    val v = suite("GET", "/", "")()
    assert(creq(v) ==
      "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\n" + EmptySha256)
    assert(stringToSign(SuiteDate, scope("20150830", "us-east-1", "service"), creq(v)).endsWith(
      "bb579772317eb040ac9ed261061d46c1f17a8133879d6129b6e1c25292927e63"))
    assert(suiteSign(v) == "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31")

  test("get-vanilla-query-order-key-case"):
    val v = suite("GET", "/", "Param2=value2&Param1=value1")()
    assert(creq(v).split("\n")(2) == "Param1=value1&Param2=value2")
    assert(suiteSign(v) == "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500")

  test("get-header-value-trim"):
    val v = suite("GET", "/", "", "My-Header1" -> " value1", "My-Header2" -> " \"a   b   c\"")(
      "host", "my-header1", "my-header2", "x-amz-date")
    val lines = creq(v).split("\n")
    assert(lines(4) == "my-header1:value1")
    assert(lines(5) == "my-header2:\"a b c\"")
    assert(suiteSign(v) == "acc3ed3afb60bb290fc8d2dd0098b9911fcaa05412b367055dee359757a9c736")

  test("get-vanilla-utf8-query"):
    val v = suite("GET", "/", latin1("ሴ=bar"))()
    assert(creq(v).split("\n")(2) == "%E1%88%B4=bar")
    assert(suiteSign(v) == "2cdec8eed098649ff3a119c94853b13c643bcf08f8b0a1d91e12c9027818dd04")

  test("post-x-www-form-urlencoded"):
    val hash = "9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e"
    assert(sha256Hex("Param1=value1".getBytes(UTF_8)) == hash)
    val v = suite("POST", "/", "", "Content-Type" -> "application/x-www-form-urlencoded", "Content-Length" -> "13",
      "x-amz-content-sha256" -> hash)("content-length", "content-type", "host", "x-amz-content-sha256", "x-amz-date")
      .copy(payloadHash = hash)
    assert(suiteSign(v) == "d3875051da38690788ef43de4db0d8f280229d82040bfac253562e56c3f20e0b")

  // AWS's S3 examples (S3 API reference, "Signature calculations for the Authorization header")
  private val S3Secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
  private val S3Date = "20130524T000000Z"
  private def s3(method: String, path: String, query: String, payload: String, extra: (String, String)*)(
    signed: String*) =
    Vector(method, path, query,
      Headers(("Host" -> "examplebucket.s3.amazonaws.com") +: extra :+ ("x-amz-content-sha256" -> payload) :+
        ("x-amz-date" -> S3Date)*),
      if signed.isEmpty then Seq("host", "x-amz-content-sha256", "x-amz-date") else signed, payload)
  private def s3Sign(v: Vector) = sign(v, S3Secret, S3Date, "us-east-1", "s3")

  test("S3 example: GET object"):
    val v = s3("GET", "/test.txt", "", EmptySha256, "Range" -> "bytes=0-9")(
      "host", "range", "x-amz-content-sha256", "x-amz-date")
    assert(creq(v) == "GET\n/test.txt\n\nhost:examplebucket.s3.amazonaws.com\nrange:bytes=0-9\n" +
      s"x-amz-content-sha256:$EmptySha256\nx-amz-date:20130524T000000Z\n\n" +
      s"host;range;x-amz-content-sha256;x-amz-date\n$EmptySha256")
    assert(s3Sign(v) == "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41")

  test("S3 example: PUT object"):
    val hash = sha256Hex("Welcome to Amazon S3.".getBytes(UTF_8))
    assert(hash == "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072")
    val v = s3("PUT", "/test$file.text", "", hash, "Date" -> "Fri, 24 May 2013 00:00:00 GMT",
      "x-amz-storage-class" -> "REDUCED_REDUNDANCY")(
      "date", "host", "x-amz-content-sha256", "x-amz-date", "x-amz-storage-class")
    assert(creq(v).split("\n")(1) == "/test%24file.text")
    assert(s3Sign(v) == "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd")

  test("S3 example: GET lifecycle"):
    val v = s3("GET", "/", "lifecycle", EmptySha256)()
    assert(creq(v).split("\n")(2) == "lifecycle=")
    assert(s3Sign(v) == "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543")

  test("S3 example: list objects"):
    val v = s3("GET", "/", "max-keys=2&prefix=J", EmptySha256)()
    assert(creq(v).split("\n")(2) == "max-keys=2&prefix=J")
    assert(s3Sign(v) == "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7")

  test("byte strings in path, query and header values are signed as the client's bytes"):
    val v = Vector("GET", latin1("/examplebucket/café"), "prefix=a+b&list-type=2",
      Headers("Host" -> "localhost:9000", "x-amz-content-sha256" -> UnsignedPayload, "x-amz-date" -> S3Date,
        "x-amz-meta-name" -> latin1("café  au lait")),
      Seq("host", "x-amz-content-sha256", "x-amz-date", "x-amz-meta-name"), UnsignedPayload)
    val lines = creq(v).split("\n")
    assert(lines(1) == "/examplebucket/caf%C3%A9")
    assert(lines(2) == "list-type=2&prefix=a%20b")
    assert(lines(6) == "x-amz-meta-name:" + latin1("café au lait"))
    assert(s3Sign(v) == "47e9bb16112b83f6db64bed5ff838eaf98d90be1a9fdf267fd3a804e1ddac8de")

  test("canonicalUri decodes once and re-encodes"):
    assert(canonicalUri("").contains("/"))
    assert(canonicalUri("/").contains("/"))
    assert(canonicalUri("/b/a%7eb").contains("/b/a~b"))
    assert(canonicalUri("/b/a~b").contains("/b/a~b"))
    assert(canonicalUri("/b/a%2fb").contains("/b/a/b"))
    assert(canonicalUri("/b/a+b").contains("/b/a%2Bb"))
    assert(canonicalUri("/b/a%20b").contains("/b/a%20b"))
    assert(canonicalUri("/b/%zz").isEmpty)

  test("canonicalQuery sorts and re-encodes"):
    assert(canonicalQuery("").contains(""))
    assert(canonicalQuery("b=2&a=1&a=0").contains("a=0&a=1&b=2"))
    assert(canonicalQuery("uploads").contains("uploads="))
    assert(canonicalQuery("&&x=1&").contains("x=1"))
    assert(canonicalQuery("k=a/b").contains("k=a%2Fb"))
    assert(canonicalQuery("k=%zz").isEmpty)

  test("canonicalQuery leaves out the names given, however they are escaped, and only as spelled"):
    assert(canonicalQuery("b=2&X-S=1&a=1&X%2DS=2", Set("X-S")).contains("a=1&b=2"))
    assert(canonicalQuery("x-s=1&X-S2=2", Set("X-S")).contains("X-S2=2&x-s=1"))
    assert(canonicalQuery("a=1&X-S=%zz", Set("X-S")).isEmpty)

  test("canonicalHeaderValue trims, collapses whitespace and joins"):
    assert(canonicalHeaderValue(Seq(" a\t\tb ", "c")) == "a b,c")

  test("uriEncode keeps unreserved bytes and slash on request"):
    val all = "-._~AZaz09/ $".getBytes(UTF_8)
    assert(uriEncode(all, encodeSlash = false) == "-._~AZaz09/%20%24")
    assert(uriEncode(all, encodeSlash = true) == "-._~AZaz09%2F%20%24")

  // AWS's aws-chunked example (S3 API reference, "Signature calculations: transferring payload in multiple chunks"),
  // and a trailer vector computed in Python from the same keys.
  private val StreamKey = signingKey(S3Secret, "20130524", "us-east-1", "s3")
  private val StreamScope = "20130524/us-east-1/s3/aws4_request"

  test("aws-chunked example: first chunk signature"):
    val sts = chunkStringToSign(S3Date, StreamScope,
      "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9", sha256Hex(Array.fill(65536)('a'.toByte)))
    assert(sts.startsWith("AWS4-HMAC-SHA256-PAYLOAD\n20130524T000000Z\n20130524/us-east-1/s3/aws4_request\n4f23"))
    assert(sts.contains("\n" + EmptySha256 + "\n"))
    assert(signature(StreamKey, sts) == "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648")

  test("trailer string to sign and signature"):
    val sts = trailerStringToSign(S3Date, StreamScope,
      "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9", "x-amz-checksum-crc32c:sOO8/Q==\n")
    assert(sts == "AWS4-HMAC-SHA256-TRAILER\n20130524T000000Z\n20130524/us-east-1/s3/aws4_request\n" +
      "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9\n" +
      "1e376db7e1a34a8ef1c4bcee131a2d60a1cb62503747488624e10995f448d774")
    assert(signature(StreamKey, sts) == "838d1eeafd0ec086f3e98ef47cfb73e3cf6fea3c489e22a61089fa643e8b4b61")
