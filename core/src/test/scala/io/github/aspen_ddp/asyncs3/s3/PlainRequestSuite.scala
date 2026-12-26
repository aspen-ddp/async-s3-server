package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest}
import org.scalatest.funsuite.AnyFunSuite

class PlainRequestSuite extends AnyFunSuite:

  private def translated(query: String, headers: Headers = Headers.empty): Either[S3Error, HttpRequest] =
    PlainRequest.withQueryHeaders(HttpRequest("PUT", "/b/k", query, headers, ByteStream.empty))

  /** The headers `query` adds to a request that has none. */
  private def added(query: String): Either[S3Error, Vector[(String, String)]] =
    translated(query).map(_.headers.entries)

  private def assertCode(result: Either[S3Error, Any], code: String, clue: String): Unit =
    assert(result.left.toOption.map(_.code).contains(code), clue)

  test("x-amz-* parameters become headers, in any case, decoded once as bytes"):
    assert(added("x-amz-meta-a=1+2%2B3&X-Amz-Acl=private&x-id=PutObject&prefix=p") ==
      Right(Vector("x-amz-meta-a" -> "1 2+3", "x-amz-acl" -> "private")))
    assert(added("x-amz-meta-a=%C3%A9") == Right(Vector("x-amz-meta-a" -> "\u00c3\u00a9")))
    assert(added("x-amz-copy-source=b%2Fa%2520b") == Right(Vector("x-amz-copy-source" -> "b/a%20b")))

  test("values are trimmed as a header's are; a name may be escaped, and may have no value"):
    assert(added("x-amz-meta-a=+%091+") == Right(Vector("x-amz-meta-a" -> "1")))
    assert(added("%78-amz-meta%2Da=1&&x-amz-meta-b") == Right(Vector("x-amz-meta-a" -> "1", "x-amz-meta-b" -> "")))

  test("the path, the query and the request's own headers stay as they are"):
    val own = Headers("Host" -> "h", "X-Amz-Meta-B" -> "2")
    val query = "x-amz-meta-a=%31&uploads"
    val r = translated(query, own).toOption.get
    assert(r.rawPath == "/b/k" && r.rawQuery == query)
    assert(r.headers == own.add("x-amz-meta-a", "1"))

  test("the signature's own parameters, the token and checksums are not added"):
    for name <- Seq("X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date", "X-Amz-Expires", "X-Amz-SignedHeaders",
      "X-Amz-Signature", "X-Amz-Content-Sha256", "X-Amz-Security-Token", "x-amz-checksum-crc32", "x-amz-checksum-mode",
      "x-amz-checksum-algorithm", "x-amz-checksum-type", "x-amz-sdk-checksum-algorithm") do
      assert(added(s"$name=AAAAAA==") == Right(Vector.empty), name)

  test("a control character is InvalidArgument"):
    for value <- Seq("a%0D%0Ab", "%00", "%7F", "%0D%0Aa", "a%0A") do
      assertCode(added(s"x-amz-meta-a=$value"), "InvalidArgument", value)
    assert(added("x-amz-meta-a=a%09b") == Right(Vector("x-amz-meta-a" -> "a\tb")))

  test("a name that no header can have is InvalidArgument"):
    for name <- Seq("x-amz-meta-a%0D%0AX", "x-amz-meta-a%3Ab", "x-amz-meta-a+b", "x-amz-meta-%C3%A9",
      "x-amz-meta-%00") do
      assertCode(added(s"$name=1"), "InvalidArgument", name)

  test("x-amz-trailer is refused, as the header is"):
    val refused = Left(S3Error.InvalidRequest("x-amz-trailer is not supported with presigned URLs"))
    for query <- Seq("x-amz-trailer=x-amz-checksum-crc32", "X-Amz-Trailer=x-amz-checksum-crc32", "x-amz-trailer") do
      assert(added(query) == refused, query)

  test("values that differ are InvalidRequest, equal ones are added once"):
    assertCode(added("x-amz-meta-a=1&X-Amz-Meta-A=2"), "InvalidRequest", "twice in the query")
    assertCode(translated("x-amz-meta-a=2", Headers("x-amz-meta-a" -> "1")), "InvalidRequest", "header and query")
    assertCode(translated("x-amz-meta-a=1", Headers("x-amz-meta-a" -> "1", "x-amz-meta-a" -> "2")), "InvalidRequest",
      "a second header")
    assert(added("x-amz-meta-a=1&X-Amz-Meta-A=%31") == Right(Vector("x-amz-meta-a" -> "1")))
    assert(translated("x-amz-meta-a=1", Headers("X-Amz-Meta-A" -> "1")).map(_.headers) ==
      Right(Headers("X-Amz-Meta-A" -> "1")))
