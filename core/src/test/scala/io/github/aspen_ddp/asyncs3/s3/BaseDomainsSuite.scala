package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import org.scalatest.funsuite.AnyFunSuite

class BaseDomainsSuite extends AnyFunSuite:

  private val Domains = Seq("example.com", "s3.example.com", "localhost")
  private def bucket(host: String*) = BaseDomains.bucketOf(Headers(host.map("Host" -> _)*), Domains)

  test("the bucket is what precedes the longest base domain"):
    assert(bucket("photos.s3.example.com").contains("photos"))
    assert(bucket("a.b.S3.Example.COM.:9000").contains("a.b"))
    assert(bucket("Photos.localhost:9000").contains("photos"))
    assert(bucket("s3x.example.com").contains("s3x"))

  test("anything else is path-style"):
    for h <- Seq("s3.example.com", "EXAMPLE.com:80", "localhost", "badexample.com", "other.org", "127.0.0.1:9000",
      "[::1]:9000", ".localhost", ".s3.example.com", "") do assert(bucket(h).isEmpty, h)
    assert(bucket().isEmpty)
    assert(bucket("a.localhost", "a.localhost").isEmpty)

  test("without base domains every hostname is path-style"):
    assert(BaseDomains.bucketOf(Headers("Host" -> "photos.s3.example.com"), Nil).isEmpty)

  test("with only the parent domain configured, an endpoint below it is a bucket"):
    assert(BaseDomains.bucketOf(Headers("Host" -> "s3.example.com"), Seq("example.com")).contains("s3"))

  test("configured domains match in any case"):
    assert(BaseDomains.bucketOf(Headers("Host" -> "photos.s3.test"), Seq("S3.Test")).contains("photos"))
    assert(BaseDomains.bucketOf(Headers("Host" -> "s3.test"), Seq("Test", "S3.Test")).isEmpty)

  test("domains are validated"):
    assert(BaseDomains.validate("S3.Example.com") == Right("s3.example.com"))
    assert(BaseDomains.validate("localhost") == Right("localhost"))
    assert(BaseDomains.validate("s3-eu.3com.example") == Right("s3-eu.3com.example"))
    for bad <- Seq("", "http://a.com", "a.com:80", "a.com/", "a..com", ".a.com", "a.com.", "-a.com", "a-.com",
      "a_b.com", "10.0.0.1", "[::1]", "*.a.com", "0.1", "a.com\n") do assert(BaseDomains.validate(bad).isLeft, bad)

  test("S3Config refuses base domains that are not valid, saying why"):
    for bad <- Seq("http://a.com", "a.com:80", "a.com.", "10.0.0.1") do
      val refused = intercept[IllegalArgumentException](S3Config(baseDomains = Seq("s3.test", bad)))
      assert(refused.getMessage.contains(BaseDomains.validate(bad).left.toOption.get), bad)
    assert(S3Config(baseDomains = Seq("S3.Example.com", "localhost")).baseDomains.size == 2)
