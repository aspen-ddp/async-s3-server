package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, HttpResponse}
import io.github.aspen_ddp.asyncs3.xml.TestXml
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext}

class ErrorResponseSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def body(r: HttpResponse): Array[Byte] = Await.result(ByteStream.readAll(r.body, 1 << 20), 5.seconds)

  test("renders NoSuchKey with its Key field"):
    val r = ErrorResponse(S3Error.NoSuchKey("dir/a&b.txt"), "/bkt/dir/a&b.txt", "0123456789ABCDEF", headRequest = false)
    assert(r.status == 404)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    val b = body(r)
    assert(r.contentLength.contains(b.length.toLong))
    val doc = TestXml.parse(b)
    assert(doc.getLocalName == "Error")
    assert(doc.getNamespaceURI == null)
    val c = TestXml.children(doc)
    assert(c.map(_._1) == Vector("Code", "Message", "Key", "Resource", "RequestId"))
    assert(c(0)._2 == "NoSuchKey")
    assert(c(1)._2.nonEmpty)
    assert(c(2)._2 == "dir/a&b.txt")
    assert(c(3)._2 == "/bkt/dir/a&b.txt")
    assert(c(4)._2 == "0123456789ABCDEF")

  test("MethodNotAllowed carries Method and ResourceType"):
    val r = ErrorResponse(S3Error.MethodNotAllowed("PATCH", "OBJECT"), "/b/k", "X", headRequest = false)
    assert(r.status == 405)
    val doc = TestXml.parse(body(r))
    assert(TestXml.child(doc, "Code").contains("MethodNotAllowed"))
    assert(TestXml.child(doc, "Method").contains("PATCH"))
    assert(TestXml.child(doc, "ResourceType").contains("OBJECT"))

  test("InvalidRange carries ActualObjectSize and status 416"):
    val r = ErrorResponse(S3Error.InvalidRange(1234), "/b/k", "X", headRequest = false)
    assert(r.status == 416)
    assert(TestXml.child(TestXml.parse(body(r)), "ActualObjectSize").contains("1234"))

  test("a HEAD error has the status but no body"):
    val r = ErrorResponse(S3Error.NoSuchBucket("b"), "/b", "X", headRequest = true)
    assert(r.status == 404)
    assert(body(r).isEmpty)

  test("every case has an S3 code and a 4xx/5xx status"):
    val all: Seq[S3Error] = Seq(
      S3Error.AccessDenied(), S3Error.BadDigest(), S3Error.BucketAlreadyExists("b"),
      S3Error.BucketAlreadyOwnedByYou("b"), S3Error.BucketNotEmpty("b"), S3Error.EntityTooSmall(),
      S3Error.EntityTooLarge(), S3Error.IncompleteBody(), S3Error.InternalError(), S3Error.InvalidAccessKeyId(),
      S3Error.InvalidArgument("m"), S3Error.InvalidBucketName("b"), S3Error.InvalidDigest(), S3Error.InvalidPart(),
      S3Error.InvalidPartOrder(), S3Error.InvalidRange(1), S3Error.InvalidRequest("m"), S3Error.InvalidURI(),
      S3Error.KeyTooLongError(), S3Error.MalformedXML(), S3Error.MethodNotAllowed("PATCH", "OBJECT"),
      S3Error.MissingContentLength(), S3Error.NoSuchBucket("b"), S3Error.NoSuchKey("k"), S3Error.NoSuchUpload("u"),
      S3Error.NotImplemented("m"), S3Error.PreconditionFailed("If-Match"), S3Error.RequestTimeTooSkewed(),
      S3Error.SignatureDoesNotMatch(), S3Error.XAmzContentSHA256Mismatch())
    for e <- all do
      assert(e.status >= 400 && e.status <= 599, e.code)
      assert(e.getMessage.nonEmpty, e.code)
      assert(e.code == e.getClass.getSimpleName, e.code)
    assert(S3Error.InternalError().status == 500)
    assert(S3Error.NotImplemented("m").status == 501)
    assert(S3Error.MissingContentLength().status == 411)
    assert(S3Error.BucketNotEmpty("b").status == 409)
    assert(S3Error.RequestTimeTooSkewed().status == 403)
    assert(S3Error.PreconditionFailed("If-Match").extraFields == Seq("Condition" -> "If-Match"))
