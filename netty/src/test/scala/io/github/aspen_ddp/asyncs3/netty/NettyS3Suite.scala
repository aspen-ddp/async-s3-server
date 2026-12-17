package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.auth.{CredentialProvider, Credentials, TestSigner}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.s3.{RequestContext, Resource, S3Config, S3Error, S3Handler, S3Request}
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.{ExecutionContext, Future}

class NettyS3Suite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val EmptyConstraint =
    """<?xml version="1.0" encoding="UTF-8"?>""" + "\n" +
      """<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"""

  private val Creds = Credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
  private val provider = CredentialProvider.static(Creds)

  private def latin1(s: String): String = new String(s.getBytes(UTF_8), ISO_8859_1)

  /** A signed request head, as text whose chars are the bytes to send (`TestClient.send` writes ISO-8859-1). */
  private def signed(method: String, rawPath: String, rawQuery: String = "",
    headers: Seq[(String, String)] = Nil): String =
    val r = TestSigner.sign(
      HttpRequest(method, rawPath, rawQuery, Headers(("Host" -> "x") +: headers*), ByteStream.empty),
      Creds, "us-east-1", Instant.now())
    val target = if rawQuery.isEmpty then rawPath else s"$rawPath?$rawQuery"
    r.headers.entries.map((n, v) => s"$n: $v\r\n").mkString(s"$method $target HTTP/1.1\r\n", "", "\r\n")

  private def withServer[T](f: NettyServer => T): T = withHandler(new S3Handler(S3Config(), provider))(f)

  private def withHandler[T](handler: S3Handler)(f: NettyServer => T): T =
    val server = NettyServer.start(handler)
    try f(server)
    finally server.close()

  test("GetBucketLocation over HTTP"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("GET", "/bucket", "location"))
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == EmptyConstraint)
        assert(r.header("Content-Length").contains(r.body.length.toString))
        assert(r.header("x-amz-request-id").isDefined)

  test("an unsigned request is 403 AccessDenied over HTTP"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send("GET /b?location HTTP/1.1\r\nHost: x\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 403)
        assert(r.bodyString.contains("<Code>AccessDenied</Code>"), r.bodyString)

  test("a header value with raw UTF-8 bytes verifies"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("GET", "/b", "location", Seq("x-amz-meta-name" -> latin1("café"))))
        val r = c.readResponse()
        assert(r.status == 200, r.bodyString)

  test("a HEAD error keeps the connection usable"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send(signed("HEAD", "/b/k"))
        val head = c.readHead()
        assert(head.status == 501)
        assert(head.header("x-amz-request-id").isDefined)
        // Any body bytes from the HEAD response would corrupt the next response's status line.
        c.send(signed("GET", "/b", "location"))
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == EmptyConstraint)

  test("a key sent as raw UTF-8 bytes is decoded like its escaped form"):
    val echoKey = new S3Handler(S3Config(), provider):
      override protected def dispatch(request: S3Request, context: RequestContext): Future[HttpResponse] =
        request.resource match
          case Resource.Object(_, key) => Future.failed(S3Error.NoSuchKey(key))
          case _ => super.dispatch(request, context)
    withHandler(echoKey): server =>
      TestClient.using(server.port): c =>
        c.send(signed("GET", latin1("/b/é") + "%C3%A9"))
        val r = c.readResponse()
        assert(r.status == 404, r.bodyString)
        assert(r.bodyString.contains("<Key>éé</Key>"), r.bodyString)
