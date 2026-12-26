package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.ObjectInfo
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

class PreconditionsSuite extends AnyFunSuite:

  private val obj = ObjectInfo("k", 3, "abc", Instant.parse("2026-12-06T08:09:10.500Z"), AccountId.hashOf("o"))
  private def check(hs: (String, String)*) = Preconditions.check(Headers(hs*), obj)
  private val At = "Sun, 06 Dec 2026 08:09:10 GMT" // Last-Modified, at whole seconds
  private val Before = "Sun, 06 Dec 2026 08:09:09 GMT"
  private val NotModified = S3Error.NotModified("abc", obj.lastModified)

  test("no conditions pass"):
    assert(check() == Right(()))

  test("If-Match: quoted, unquoted, in a list, or *; otherwise 412 If-Match"):
    for v <- Seq("\"abc\"", "abc", "\"x\", \"abc\"", "*") do assert(check("If-Match" -> v) == Right(()), v)
    assert(check("If-Match" -> "\"ABCORZ\"") == Left(S3Error.PreconditionFailed("If-Match")))

  test("If-Unmodified-Since before Last-Modified is 412; at or after passes"):
    assert(check("If-Unmodified-Since" -> Before) == Left(S3Error.PreconditionFailed("If-Unmodified-Since")))
    assert(check("If-Unmodified-Since" -> At) == Right(()))

  test("If-Match true overrides a false If-Unmodified-Since"):
    assert(check("If-Match" -> "\"abc\"", "If-Unmodified-Since" -> Before) == Right(()))

  test("If-None-Match matching is 304 with the ETag and Last-Modified; not matching passes"):
    assert(check("If-None-Match" -> "\"abc\"") == Left(NotModified))
    assert(check("If-None-Match" -> "*") == Left(NotModified))
    assert(check("If-None-Match" -> "ABCORZ") == Right(()))

  test("If-Modified-Since at or after Last-Modified (whole seconds) is 304; before passes"):
    assert(check("If-Modified-Since" -> At) == Left(NotModified))
    assert(check("If-Modified-Since" -> Before) == Right(()))

  test("If-None-Match present means If-Modified-Since is not consulted"):
    assert(check("If-None-Match" -> "\"other\"", "If-Modified-Since" -> At) == Right(()))

  test("412 wins over 304"):
    assert(check("If-Match" -> "\"x\"", "If-None-Match" -> "\"abc\"") == Left(S3Error.PreconditionFailed("If-Match")))

  test("dates in RFC 9110's obsolete RFC 850 and asctime forms are read as the IMF-fixdate form is"):
    for (at, before) <- Seq(
        ("Sunday, 06-Dec-26 08:09:10 GMT", "Sunday, 06-Dec-26 08:09:09 GMT"),
        ("Sun Dec  6 08:09:10 2026", "Sun Dec  6 08:09:09 2026"),
        ("Sun Dec 06 08:09:10 2026", "Sun Dec 06 08:09:09 2026")) do
      assert(check("If-Modified-Since" -> at) == Left(NotModified), at)
      assert(check("If-Modified-Since" -> before) == Right(()), before)
      assert(check("If-Unmodified-Since" -> before) == Left(S3Error.PreconditionFailed("If-Unmodified-Since")), before)

  test("an RFC 850 two-digit year more than 50 years ahead is the last such year in the past"):
    assert(Preconditions.parseDate("Sunday, 06-Dec-26 08:09:10 GMT", 2026) == Some(Instant.parse("2026-12-06T08:09:10Z")))
    assert(Preconditions.parseDate("Thursday, 06-Dec-76 08:09:10 GMT", 2026) == Some(Instant.parse("2076-12-06T08:09:10Z")))
    assert(Preconditions.parseDate("Monday, 06-Dec-77 08:09:10 GMT", 2026) == Some(Instant.parse("1977-12-06T08:09:10Z")))

  test("an unparsable date ignores that condition"):
    assert(check("If-Modified-Since" -> "yesterday") == Right(()))
    assert(check("If-Unmodified-Since" -> "1994-10-29") == Right(()))
    assert(check("If-Modified-Since" -> "Sunday, 06-Dec-26 08:09:10 PST") == Right(()))
    assert(check("If-Modified-Since" -> "Sun Dec  6 08:09:10 2026 GMT") == Right(()))

  private def copy(hs: (String, String)*) = Preconditions.checkCopySource(Headers(hs*), obj)
  private def failed(name: String) = Left(S3Error.PreconditionFailed("x-amz-copy-source-if-" + name))

  test("each x-amz-copy-source-if-* condition passes when true and is 412, never 304, when false"):
    assert(copy() == Right(()))
    assert(copy("x-amz-copy-source-if-match" -> "\"abc\"") == Right(()))
    assert(copy("x-amz-copy-source-if-match" -> "\"x\"") == failed("match"))
    assert(copy("x-amz-copy-source-if-none-match" -> "\"x\"") == Right(()))
    for v <- Seq("\"abc\"", "abc", "*") do
      assert(copy("x-amz-copy-source-if-none-match" -> v) == failed("none-match"), v)
    assert(copy("x-amz-copy-source-if-unmodified-since" -> At) == Right(()))
    assert(copy("x-amz-copy-source-if-unmodified-since" -> Before) == failed("unmodified-since"))
    assert(copy("x-amz-copy-source-if-modified-since" -> Before) == Right(()))
    assert(copy("x-amz-copy-source-if-modified-since" -> At) == failed("modified-since"))

  test("the source conditions combine as on GET"):
    assert(copy("x-amz-copy-source-if-match" -> "abc", "x-amz-copy-source-if-unmodified-since" -> Before) == Right(()))
    assert(copy("x-amz-copy-source-if-none-match" -> "x", "x-amz-copy-source-if-modified-since" -> At) == Right(()))
    assert(copy("x-amz-copy-source-if-match" -> "x", "x-amz-copy-source-if-none-match" -> "abc") == failed("match"))

  test("the source conditions and the GET conditions do not see each other"):
    assert(copy("If-Match" -> "x", "If-None-Match" -> "abc") == Right(()))
    assert(check("x-amz-copy-source-if-match" -> "x") == Right(()))
