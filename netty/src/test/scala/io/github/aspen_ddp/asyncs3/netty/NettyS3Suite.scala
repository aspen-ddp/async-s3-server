package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.s3.{S3Config, S3Handler}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.ExecutionContext

class NettyS3Suite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private val EmptyConstraint =
    """<?xml version="1.0" encoding="UTF-8"?>""" + "\n" +
      """<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"""

  private def withServer[T](f: NettyServer => T): T =
    val server = NettyServer.start(new S3Handler(S3Config()))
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
