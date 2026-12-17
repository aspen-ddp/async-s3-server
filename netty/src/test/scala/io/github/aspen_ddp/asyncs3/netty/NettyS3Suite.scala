package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.s3.{Resource, S3Config, S3Error, S3Handler, S3Request}
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.{ExecutionContext, Future}

class NettyS3Suite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val EmptyConstraint =
    """<?xml version="1.0" encoding="UTF-8"?>""" + "\n" +
      """<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"""

  private def withServer[T](f: NettyServer => T): T = withHandler(new S3Handler(S3Config()))(f)

  private def withHandler[T](handler: S3Handler)(f: NettyServer => T): T =
    val server = NettyServer.start(handler)
    try f(server)
    finally server.close()

  test("GetBucketLocation over HTTP"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send("GET /bucket?location HTTP/1.1\r\nHost: x\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == EmptyConstraint)
        assert(r.header("Content-Length").contains(r.body.length.toString))
        assert(r.header("x-amz-request-id").isDefined)

  test("a HEAD error keeps the connection usable"):
    withServer: server =>
      TestClient.using(server.port): c =>
        c.send("HEAD /b/k HTTP/1.1\r\nHost: x\r\n\r\n")
        val head = c.readHead()
        assert(head.status == 501)
        assert(head.header("x-amz-request-id").isDefined)
        // Any body bytes from the HEAD response would corrupt the next response's status line.
        c.send("GET /b?location HTTP/1.1\r\nHost: x\r\n\r\n")
        val r = c.readResponse()
        assert(r.status == 200)
        assert(r.bodyString == EmptyConstraint)

  test("a key sent as raw UTF-8 bytes is decoded like its escaped form"):
    val echoKey = new S3Handler(S3Config()):
      override protected def dispatch(request: S3Request, requestId: String): Future[HttpResponse] =
        request.resource match
          case Resource.Object(_, key) => Future.failed(S3Error.NoSuchKey(key))
          case _ => super.dispatch(request, requestId)
    withHandler(echoKey): server =>
      TestClient.using(server.port): c =>
        c.send("GET /b/".getBytes(UTF_8) ++ "é".getBytes(UTF_8) ++ "%C3%A9 HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(UTF_8))
        val r = c.readResponse()
        assert(r.status == 404)
        assert(r.bodyString.contains("<Key>éé</Key>"), r.bodyString)
