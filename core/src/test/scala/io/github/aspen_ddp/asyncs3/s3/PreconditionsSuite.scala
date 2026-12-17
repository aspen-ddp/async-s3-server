package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.ObjectInfo
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

class PreconditionsSuite extends AnyFunSuite:

  private val obj = ObjectInfo("k", 3, "abc", Instant.parse("2026-12-06T08:09:10.500Z"), "o")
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

  test("an unparsable date ignores that condition"):
    assert(check("If-Modified-Since" -> "yesterday") == Right(()))
    assert(check("If-Unmodified-Since" -> "1994-10-29") == Right(()))
