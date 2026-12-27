package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Credentials, TestSigner}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest}
import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite
import scala.annotation.tailrec
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*

class StandaloneServerSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  import StandaloneServer.parseArgs

  /** The credentials `--key id:secret` gives. */
  private def key(id: String, secret: String): Credentials = Credentials(id, secret, AccountId.hashOf(id))

  test("defaults with one key"):
    assert(parseArgs(Seq("--key", "a:b")) ==
      Right(StandaloneConfig("127.0.0.1", 9000, "us-east-1", Seq(key("a", "b")))))

  test("each key has an account of its own, the hash of its access key id"):
    val accounts = parseArgs(Seq("--key", "a:b", "--key", "c:d")).map(_.credentials.map(_.account))
    assert(accounts == Right(Seq(AccountId.hashOf("a"), AccountId.hashOf("c"))))

  test("every flag, two keys in order, a secret holding / + = and :"):
    val args = Seq("--host", "0.0.0.0", "--port", "8000", "--region", "eu-west-1",
      "--key", "testid:h7Gh/xu+BL=Q:x", "--key", "alt:s2")
    assert(parseArgs(args) == Right(StandaloneConfig("0.0.0.0", 8000, "eu-west-1",
      Seq(key("testid", "h7Gh/xu+BL=Q:x"), key("alt", "s2")))))

  private def refused(args: Seq[String], mentions: String): Unit =
    parseArgs(args) match
      case Left(message) => assert(message.contains(mentions), message)
      case Right(config) => fail(s"$args parsed as $config")

  test("no key is refused"):
    refused(Seq("--port", "1"), "--key")

  test("a key without a colon is refused"):
    refused(Seq("--key", "nocolon"), "nocolon")

  test("a key with an empty access key id is refused"):
    refused(Seq("--key", ":secret"), "access key")

  test("a port out of range is refused"):
    refused(Seq("--key", "a:b", "--port", "70000"), "70000")

  test("a port that is not a number is refused"):
    refused(Seq("--key", "a:b", "--port", "x"), "--port")

  test("a flag missing its value is refused"):
    refused(Seq("--key", "a:b", "--port"), "--port")

  test("an unknown flag is refused as unknown, wherever it is"):
    refused(Seq("--key", "a:b", "--bogus"), "unknown argument --bogus")
    refused(Seq("--bogus", "x", "--key", "a:b"), "unknown argument --bogus")

  test("the same access key id given twice is refused"):
    refused(Seq("--key", "a:x", "--key", "a:y"), "access key id a is given twice")

  test("each --base-domain is kept, in order, in lowercase"):
    val args = Seq("--base-domain", "A.Test", "--key", "a:b", "--base-domain", "localhost")
    assert(parseArgs(args).map(_.baseDomains) == Right(Seq("a.test", "localhost")))

  test("a --base-domain that is not a domain name is refused"):
    refused(Seq("--key", "a:b", "--base-domain", "http://a"), "--base-domain")
    refused(Seq("--key", "a:b", "--base-domain"), "--base-domain needs a value")

  test("--lifecycle-day takes whole seconds, a day without it"):
    assert(parseArgs(Seq("--key", "a:b")).map(_.lifecycleDay) == Right(1.day))
    assert(parseArgs(Seq("--key", "a:b", "--lifecycle-day", "10")).map(_.lifecycleDay) == Right(10.seconds))

  test("a --lifecycle-day that is not a whole number of at least 1 is refused"):
    refused(Seq("--key", "a:b", "--lifecycle-day", "0"), "--lifecycle-day")
    refused(Seq("--key", "a:b", "--lifecycle-day", "x"), "--lifecycle-day")
    refused(Seq("--key", "a:b", "--lifecycle-day"), "--lifecycle-day needs a value")

  private def signed(method: String, path: String, creds: Credentials, body: String = "",
                     host: String = "x", query: String = ""): String =
    val headers = if method == "PUT" then Seq("Content-Length" -> body.length.toString) else Nil
    val r = TestSigner.sign(HttpRequest(method, path, query, Headers(("Host" -> host) +: headers*), ByteStream.empty),
      creds, "us-east-1", Instant.now())
    val target = if query.isEmpty then path else s"$path?$query"
    r.headers.entries.map((n, v) => s"$n: $v\r\n").mkString(s"$method $target HTTP/1.1\r\n", "", "\r\n") + body

  test("launch serves S3 with the given key and prints the bound port"):
    val out = ByteArrayOutputStream()
    val server = StandaloneServer.launch(Seq("--port", "0", "--key", "AK:SK"), PrintStream(out, true, UTF_8)) match
      case Right(s) => s
      case Left(e) => fail(e)
    try
      val printed = out.toString(UTF_8)
      val Line = """listening on 127\.0\.0\.1:(\d+)\n""".r
      printed match
        case Line(port) => assert(port.toInt == server.port)
        case other => fail(s"printed: $other")
      val creds = key("AK", "SK")
      TestClient.using(server.port): c =>
        c.send(signed("PUT", "/bkt", creds))
        val created = c.readResponse()
        assert(created.status == 200, created.bodyString)
        c.send(signed("PUT", "/bkt/k", creds, "hello"))
        val put = c.readResponse()
        assert(put.status == 200, put.bodyString)
        c.send(signed("GET", "/bkt/k", creds))
        val got = c.readResponse()
        assert(got.status == 200 && got.bodyString == "hello")
        c.send(signed("GET", "/bkt/k", key("XX", "SK")))
        val denied = c.readResponse()
        assert(denied.status == 403 && denied.bodyString.contains("<Code>InvalidAccessKeyId</Code>"), denied.bodyString)
    finally server.close()

  test("launch with --base-domain takes the bucket from the hostname"):
    val out = ByteArrayOutputStream()
    val args = Seq("--port", "0", "--key", "AK:SK", "--base-domain", "s3.test")
    val server = StandaloneServer.launch(args, PrintStream(out, true, UTF_8)) match
      case Right(s) => s
      case Left(e) => fail(e)
    try
      val creds = key("AK", "SK")
      TestClient.using(server.port): c =>
        c.send(signed("PUT", "/", creds, host = s"bkt1.s3.test:${server.port}"))
        val created = c.readResponse()
        assert(created.status == 200, created.bodyString)
        c.send(signed("GET", "/bkt1", creds))
        val listed = c.readResponse()
        assert(listed.status == 200, listed.bodyString)
    finally server.close()

  test("a launched server runs the lifecycle rules, its day as long as --lifecycle-day says"):
    val out = ByteArrayOutputStream()
    val args = Seq("--port", "0", "--key", "AK:SK", "--lifecycle-day", "1")
    val server = StandaloneServer.launch(args, PrintStream(out, true, UTF_8)) match
      case Right(s) => s
      case Left(e) => fail(e)
    try
      val creds = key("AK", "SK")
      val rules = "<LifecycleConfiguration><Rule><Status>Enabled</Status><Filter/>" +
        "<Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"
      TestClient.using(server.port): c =>
        def status(request: String): Int =
          c.send(request)
          c.readResponse().status
        assert(status(signed("PUT", "/bkt", creds)) == 200)
        assert(status(signed("PUT", "/bkt", creds, rules, query = "lifecycle")) == 200)
        assert(status(signed("PUT", "/bkt/k", creds, "hello")) == 200)
        val deadline = 10.seconds.fromNow
        @tailrec
        def awaitGone(): Unit =
          val found = status(signed("GET", "/bkt/k", creds))
          if found != 404 then
            assert(found == 200 && deadline.hasTimeLeft(), s"status $found")
            Thread.sleep(100)
            awaitGone()
        awaitGone()
    finally server.close()

  test("launch with bad arguments prints nothing and starts nothing"):
    val out = ByteArrayOutputStream()
    assert(StandaloneServer.launch(Seq("--bogus"), PrintStream(out, true, UTF_8)).isLeft)
    assert(out.size == 0)
