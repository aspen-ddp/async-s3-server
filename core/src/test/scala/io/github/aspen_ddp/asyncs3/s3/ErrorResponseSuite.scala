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
    val r = ErrorResponse(S3Error.NoSuchKey("dir/a&b.txt"), "/bkt/dir/a&b.txt", "0123456789ABCDEF", "HOSTID", headRequest = false)
    assert(r.status == 404)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    val b = body(r)
    assert(r.contentLength.contains(b.length.toLong))
    val doc = TestXml.parse(b)
    assert(doc.getLocalName == "Error")
    assert(doc.getNamespaceURI == null)
    val c = TestXml.children(doc)
    assert(c.map(_._1) == Vector("Code", "Message", "Key", "Resource", "RequestId", "HostId"))
    assert(c(0)._2 == "NoSuchKey")
    assert(c(1)._2.nonEmpty)
    assert(c(2)._2 == "dir/a&b.txt")
    assert(c(3)._2 == "/bkt/dir/a&b.txt")
    assert(c(4)._2 == "0123456789ABCDEF")
    assert(c(5)._2 == "HOSTID")

  test("MethodNotAllowed carries Method and ResourceType"):
    val r = ErrorResponse(S3Error.MethodNotAllowed("PATCH", "OBJECT"), "/b/k", "X", "H", headRequest = false)
    assert(r.status == 405)
    val doc = TestXml.parse(body(r))
    assert(TestXml.child(doc, "Code").contains("MethodNotAllowed"))
    assert(TestXml.child(doc, "Method").contains("PATCH"))
    assert(TestXml.child(doc, "ResourceType").contains("OBJECT"))

  test("AccessForbidden is a 403 with Method and ResourceType, BadRequest a 400 with neither"):
    val e = S3Error.AccessForbidden("m", "PUT", "OBJECT")
    assert(e.status == 403)
    assert(fields(e).slice(0, 4) ==
      Vector("Code" -> "AccessForbidden", "Message" -> "m", "Method" -> "PUT", "ResourceType" -> "OBJECT"))
    assert(S3Error.BadRequest("m").status == 400 && S3Error.BadRequest("m").extraFields.isEmpty)

  test("InvalidRange carries RangeRequested and ActualObjectSize and status 416"):
    val r = ErrorResponse(S3Error.InvalidRange("bytes=2000-", 1234), "/b/k", "X", "H", headRequest = false)
    assert(r.status == 416)
    val c = TestXml.children(TestXml.parse(body(r)))
    assert(c.slice(2, 4) == Vector("RangeRequested" -> "bytes=2000-", "ActualObjectSize" -> "1234"))

  test("size errors carry S3's size fields"):
    assert(S3Error.KeyTooLongError(1025).extraFields == Seq("Size" -> "1025", "MaxSizeAllowed" -> "1024"))
    assert(S3Error.EntityTooSmall(100, 5242880).extraFields == Seq("ProposedSize" -> "100", "MinSizeAllowed" -> "5242880"))
    assert(S3Error.EntityTooLarge(9, 8).extraFields == Seq("ProposedSize" -> "9", "MaxSizeAllowed" -> "8"))
    assert(S3Error.MetadataTooLarge(2049, 2048).extraFields == Seq("Size" -> "2049", "MaxSizeAllowed" -> "2048"))
    assert(S3Error.MetadataTooLarge(2049, 2048).status == 400)

  test("OperationAborted renders as 409 and ServiceUnavailable as 503"):
    val a = S3Error.OperationAborted()
    assert(a.code == "OperationAborted" && a.status == 409)
    assert(a.message == "A conflicting conditional operation is currently in progress against this resource. Try again.")
    val s = S3Error.ServiceUnavailable()
    assert(s.code == "ServiceUnavailable" && s.status == 503)
    assert(s.message == "Please reduce your request rate.")
    val ra = ErrorResponse(a, "/b", "X", "H", headRequest = false)
    assert(ra.status == 409)
    assert(TestXml.child(TestXml.parse(body(ra)), "Code").contains("OperationAborted"))
    val rs = ErrorResponse(s, "/b", "X", "H", headRequest = false)
    assert(rs.status == 503)
    assert(TestXml.child(TestXml.parse(body(rs)), "Code").contains("ServiceUnavailable"))

  test("fields holding characters XML 1.0 forbids are left out, so the document still parses"):
    val key = "a\u0001b"
    val r = ErrorResponse(S3Error.NoSuchKey(key), "/b/a\u0001b", "X", "H", headRequest = false)
    val doc = TestXml.parse(body(r))
    assert(TestXml.child(doc, "Code").contains("NoSuchKey"))
    assert(TestXml.child(doc, "Key").isEmpty)
    assert(TestXml.child(doc, "Resource").isEmpty)
    assert(TestXml.child(doc, "RequestId").contains("X"))
    for bad <- Seq("\uFFFE", "\uFFFF", "\uD800") do
      val d = TestXml.parse(body(ErrorResponse(S3Error.NoSuchKey(bad), "/b/k", "X", "H", headRequest = false)))
      assert(TestXml.child(d, "Key").isEmpty, bad)
    // tab, LF and CR are allowed and kept
    val ok = TestXml.parse(body(ErrorResponse(S3Error.NoSuchKey("a\tb"), "/b/k", "X", "H", headRequest = false)))
    assert(TestXml.child(ok, "Key").contains("a\tb"))

  test("forbidden characters in the message are replaced, so the message survives"):
    val r = ErrorResponse(S3Error.InvalidArgument("bad \u0001 value"), "/b/k", "X", "H", headRequest = false)
    assert(TestXml.child(TestXml.parse(body(r)), "Message").contains("bad \uFFFD value"))

  test("S3Error does not capture a stack trace"):
    assert(S3Error.NoSuchKey("k").getStackTrace.isEmpty)

  test("NotModified is a 304 with ETag and Last-Modified and no body"):
    for head <- Seq(false, true) do
      val r = ErrorResponse(S3Error.NotModified("abc", java.time.Instant.parse("2026-12-06T08:09:10Z")), "/b/k", "X",
        "H", headRequest = head)
      assert(r.status == 304)
      assert(r.headers.get("ETag").contains("\"abc\""))
      assert(r.headers.get("Last-Modified").contains("Sun, 06 Dec 2026 08:09:10 GMT"))
      assert(r.headers.get("Content-Type").isEmpty)
      assert(body(r).isEmpty)

  test("a HEAD error has the status but no body"):
    val r = ErrorResponse(S3Error.NoSuchBucket("b"), "/b", "X", "H", headRequest = true)
    assert(r.status == 404)
    assert(body(r).isEmpty)

  test("every case has an S3 code and a 4xx/5xx status"):
    val all: Seq[S3Error] = Seq(
      S3Error.AccessDenied(), S3Error.BadDigest(), S3Error.BucketAlreadyExists("b"),
      S3Error.BucketAlreadyOwnedByYou("b"), S3Error.BucketNotEmpty("b"), S3Error.EntityTooSmall(1, 2),
      S3Error.EntityTooLarge(2, 1), S3Error.IncompleteBody(), S3Error.InternalError(), S3Error.InvalidAccessKeyId("AKID"),
      S3Error.InvalidArgument("m"), S3Error.InvalidBucketName("b"), S3Error.InvalidDigest(), S3Error.InvalidPart(),
      S3Error.InvalidPartOrder(), S3Error.InvalidRange("bytes=5-", 1), S3Error.InvalidRequest("m"), S3Error.InvalidURI(),
      S3Error.KeyTooLongError(1025), S3Error.MalformedXML(), S3Error.MethodNotAllowed("PATCH", "OBJECT"),
      S3Error.MissingContentLength(), S3Error.NoSuchBucket("b"), S3Error.NoSuchKey("k"), S3Error.NoSuchUpload("u"),
      S3Error.NotImplemented("m"), S3Error.PreconditionFailed("If-Match"), S3Error.RequestTimeTooSkewed("t", "s"),
      S3Error.SignatureDoesNotMatch("a", "s", "p", "c"), S3Error.XAmzContentSHA256Mismatch("c", "s"),
      S3Error.AuthorizationHeaderMalformed("m"), S3Error.MalformedTrailerError(),
      S3Error.AuthorizationQueryParametersError("m"),
      S3Error.IllegalLocationConstraintException("eu-west-3"), S3Error.MetadataTooLarge(2049, 2048),
      S3Error.AccessForbidden("m", "GET", "BUCKET"), S3Error.BadRequest("m"), S3Error.NoSuchVersion("k", "v"),
      S3Error.InvalidRetentionPeriod(), S3Error.InvalidBucketState(), S3Error.ObjectLockConfigurationNotFoundError("b"),
      S3Error.NoSuchObjectLockConfiguration())
    for e <- all do
      assert(e.status >= 400 && e.status <= 599, e.code)
      assert(e.getMessage.nonEmpty, e.code)
      assert(e.code == e.getClass.getSimpleName, e.code)
    assert(S3Error.InternalError().status == 500)
    assert(S3Error.NotImplemented("m").status == 501)
    assert(S3Error.MissingContentLength().status == 411)
    assert(S3Error.MalformedTrailerError().status == 400)
    assert(S3Error.BucketNotEmpty("b").status == 409)
    val illegal = S3Error.IllegalLocationConstraintException("eu-west-3")
    assert(illegal.status == 400 && illegal.extraFields.isEmpty)
    assert(illegal.getMessage ==
      "The eu-west-3 location constraint is incompatible for the region specific endpoint this request was sent to.")
    assert(S3Error.RequestTimeTooSkewed("t", "s").status == 403)
    assert(S3Error.PreconditionFailed("If-Match").extraFields == Seq("Condition" -> "If-Match"))

  private def fields(e: S3Error): Vector[(String, String)] =
    TestXml.children(TestXml.parse(body(ErrorResponse(e, "/b", "X", "H", headRequest = false))))

  test("HeadersNotSigned is an AccessDenied listing the headers"):
    val e = S3Error.HeadersNotSigned(Seq("host", "x-amz-meta-a"))
    assert(e.code == "AccessDenied" && e.status == 403)
    val c = fields(e)
    assert(c.map(_._1) == Vector("Code", "Message", "HeadersNotSigned", "Resource", "RequestId", "HostId"))
    assert(c(1)._2 == "There were headers present in the request which were not signed")
    assert(c(2)._2 == "host, x-amz-meta-a")

  test("AuthorizationHeaderMalformed carries Region only when set"):
    val e = S3Error.AuthorizationHeaderMalformed("m", Some("us-east-1"))
    assert(e.status == 400)
    assert(TestXml.child(TestXml.parse(body(ErrorResponse(e, "/", "X", "H", headRequest = false))), "Region")
      .contains("us-east-1"))
    assert(S3Error.AuthorizationHeaderMalformed("m").extraFields.isEmpty)

  test("AuthorizationQueryParametersError carries Region only when set"):
    val e = S3Error.AuthorizationQueryParametersError("m", Some("us-east-1"))
    assert(e.code == "AuthorizationQueryParametersError" && e.status == 400)
    assert(fields(e).slice(0, 3) ==
      Vector("Code" -> "AuthorizationQueryParametersError", "Message" -> "m", "Region" -> "us-east-1"))
    assert(S3Error.AuthorizationQueryParametersError("m").extraFields.isEmpty)

  test("RequestExpired is an AccessDenied with the expiry and the server's time"):
    val e = S3Error.RequestExpired("60", "2013-05-24T00:01:00Z", "2013-05-24T00:02:00Z")
    assert(e.code == "AccessDenied" && e.status == 403)
    assert(fields(e).slice(0, 5) == Vector("Code" -> "AccessDenied", "Message" -> "Request has expired",
      "X-Amz-Expires" -> "60", "Expires" -> "2013-05-24T00:01:00Z", "ServerTime" -> "2013-05-24T00:02:00Z"))

  test("SignatureDoesNotMatch carries AWS's six diagnostic fields in order"):
    val c = fields(S3Error.SignatureDoesNotMatch("AKID", "AWS4\nx", "abc", "GET\n/"))
    assert(c.map(_._1).slice(2, 8) == Vector("AWSAccessKeyId", "StringToSign", "SignatureProvided",
      "StringToSignBytes", "CanonicalRequest", "CanonicalRequestBytes"))
    assert(c(2)._2 == "AKID")
    assert(c(3)._2 == "AWS4\nx")
    assert(c(4)._2 == "abc")
    assert(c(5)._2 == "41 57 53 34 0a 78")
    assert(c(6)._2 == "GET\n/")
    assert(c(7)._2 == "47 45 54 0a 2f")

  test("skew, access key, argument and payload hash errors carry their fields"):
    assert(S3Error.RequestTimeTooSkewed("20130524T000000Z", "2013-05-24T00:20:00Z").extraFields == Seq(
      "RequestTime" -> "20130524T000000Z", "ServerTime" -> "2013-05-24T00:20:00Z",
      "MaxAllowedSkewMilliseconds" -> "900000"))
    assert(S3Error.InvalidAccessKeyId("AKID").extraFields == Seq("AWSAccessKeyId" -> "AKID"))
    assert(S3Error.InvalidArgument("m", Some("n" -> "v")).extraFields == Seq("ArgumentName" -> "n",
      "ArgumentValue" -> "v"))
    assert(S3Error.InvalidArgument("m").extraFields.isEmpty)
    assert(S3Error.XAmzContentSHA256Mismatch("c", "s").extraFields == Seq("ClientComputedContentSHA256" -> "c",
      "S3ComputedContentSHA256" -> "s"))

  test("a missing key behind a delete marker, and a marker read by its id, name the marker in headers"):
    val modified = java.time.Instant.parse("2026-12-06T08:09:10Z")
    for head <- Seq(false, true) do
      def answer(error: S3Error) = ErrorResponse(error, "/b/k", "X", "H", headRequest = head)
      val missing = answer(S3Error.NoSuchKey("k", marker = Some("x")))
      assert(missing.status == 404)
      assert(missing.headers.get("x-amz-delete-marker").contains("true"))
      assert(missing.headers.get("x-amz-version-id").contains("x"))
      assert(missing.headers.get("Last-Modified").isEmpty)
      val marker = answer(S3Error.DeleteMarkerRead("x", modified))
      assert(marker.status == 405)
      assert(marker.headers.get("x-amz-delete-marker").contains("true"))
      assert(marker.headers.get("x-amz-version-id").contains("x"))
      assert(marker.headers.get("Last-Modified").contains("Sun, 06 Dec 2026 08:09:10 GMT"))
      val plain = answer(S3Error.NoSuchKey("k"))
      for name <- Seq("x-amz-delete-marker", "x-amz-version-id", "Last-Modified") do
        assert(plain.headers.get(name).isEmpty, name)

  test("the errors of Object Lock carry S3's codes"):
    val period = S3Error.InvalidRetentionPeriod()
    assert(period.code == "InvalidRetentionPeriod" && period.status == 400)
    val state = S3Error.InvalidBucketState()
    assert(state.code == "InvalidBucketState" && state.status == 409)
    val missing = S3Error.ObjectLockConfigurationNotFoundError("b")
    assert(missing.code == "ObjectLockConfigurationNotFoundError" && missing.status == 404)
    assert(missing.extraFields == Seq("BucketName" -> "b"))
    val none = S3Error.NoSuchObjectLockConfiguration()
    assert(none.code == "NoSuchObjectLockConfiguration" && none.status == 404)
    for e <- Seq(period, state, missing, none) do assert(e.getMessage.nonEmpty, e.code)

  test("the errors of versioning carry S3's codes"):
    val missing = S3Error.NoSuchVersion("k", "v")
    assert(missing.code == "NoSuchVersion" && missing.status == 404)
    assert(missing.extraFields == Seq("Key" -> "k", "VersionId" -> "v"))
    val marker = S3Error.DeleteMarkerRead("v", java.time.Instant.EPOCH)
    assert(marker.code == "MethodNotAllowed" && marker.status == 405)
    val illegal = S3Error.IllegalVersioningConfiguration("m")
    assert(illegal.code == "IllegalVersioningConfigurationException" && illegal.status == 400)
