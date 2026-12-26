package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{CorsConfiguration, CorsRule}
import org.scalatest.funsuite.AnyFunSuite

class CorsMatchingSuite extends AnyFunSuite:

  private def allows(pattern: String, origin: String) =
    CorsMatching.rule(CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector(pattern)))), origin, "GET").isDefined

  test("an origin matches exactly, or by its one wildcard"):
    for (pattern, origin, expected) <- Seq(
      ("*suffix", "foo.suffix", true), ("*suffix", "foo.bar", false), ("*suffix", "foo.suffix.get", false),
      ("start*end", "startend", true), ("start*end", "start12end", true), ("start*end", "0start12end", false),
      ("prefix*", "prefix", true), ("prefix*", "prefix.suffix", true), ("prefix*", "bla.prefix", false),
      ("ab*ba", "aba", false), ("*", "null", true), ("null", "null", true), ("https://a.example", "null", false),
      ("https://a.example", "https://A.example", false), ("https://a.example", "https://a.example:8443", false))
    do assert(allows(pattern, origin) == expected, s"$pattern $origin")

  test("the first rule that allows origin, method and headers is taken"):
    val any = CorsRule(Vector("GET"), Vector("*"))
    val one = CorsRule(Vector("PUT"), Vector("https://a"), Vector("x-one"))
    val all = CorsRule(Vector("PUT"), Vector("https://a"), Vector("*"))
    val c = CorsConfiguration(Vector(any, one, all))
    def taken(method: String, requested: String*) = CorsMatching.rule(c, "https://a", method, requested.toVector)
    assert(taken("PUT", "X-One").contains(one))
    assert(taken("PUT", "x-two").contains(all))
    assert(taken("PUT", "x-one", "x-two").contains(all))
    assert(taken("PUT").contains(one))
    assert(taken("GET").contains(any))
    assert(taken("DELETE").isEmpty)

  test("requested headers match in any case, by one wildcard"):
    def allowsHeader(allowed: Vector[String], requested: String) =
      val c = CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector("*"), allowed)))
      CorsMatching.rule(c, "https://a", "GET", Vector(requested)).isDefined
    assert(allowsHeader(Vector("x-amz-*"), "X-Amz-Date"))
    assert(allowsHeader(Vector("X-Amz-*"), "x-amz-date"))
    assert(!allowsHeader(Vector("x-amz-*"), "authorization"))
    assert(allowsHeader(Vector("*"), "authorization"))
    assert(!allowsHeader(Vector.empty, "authorization"))

  test("requested headers are split and trimmed"):
    val name = "Access-Control-Request-Headers"
    assert(CorsMatching.requestedHeaders(Headers(name -> "X-One , ,x-two")) == Vector("X-One", "x-two"))
    assert(CorsMatching.requestedHeaders(Headers(name -> "a", "access-control-request-headers" -> "b,c")) ==
      Vector("a", "b", "c"))
    assert(CorsMatching.requestedHeaders(Headers.empty) == Vector.empty)

  test("the response headers"):
    val rule = CorsRule(Vector("GET", "PUT"), Vector("https://a"), exposeHeaders = Vector("ETag", "x-amz-meta-a"),
      maxAgeSeconds = Some(0))
    assert(CorsMatching.responseHeaders(rule, "https://a", Vector("X-One")) == Vector(
      "Access-Control-Allow-Origin" -> "https://a",
      "Access-Control-Allow-Credentials" -> "true",
      "Access-Control-Allow-Methods" -> "GET, PUT",
      "Access-Control-Allow-Headers" -> "x-one",
      "Access-Control-Expose-Headers" -> "ETag, x-amz-meta-a",
      "Access-Control-Max-Age" -> "0"))
    assert(CorsMatching.responseHeaders(rule, "https://a", Vector("X-One", "x-Two"))
      .contains("Access-Control-Allow-Headers" -> "x-one, x-two"))
    assert(CorsMatching.Vary ==
      ("Vary" -> "Origin, Access-Control-Request-Headers, Access-Control-Request-Method"))

  test("an origin of * is answered as *, without credentials"):
    for origins <- Seq(Vector("*"), Vector("https://a", "*")) do
      assert(CorsMatching.responseHeaders(CorsRule(Vector("GET"), origins), "https://a") == Vector(
        "Access-Control-Allow-Origin" -> "*",
        "Access-Control-Allow-Methods" -> "GET"), origins.toString)
