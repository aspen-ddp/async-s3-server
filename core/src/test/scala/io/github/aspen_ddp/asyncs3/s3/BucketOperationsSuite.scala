package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{CredentialProvider, Credentials, SigV4}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, GetBucketOwnershipRequest, InMemoryBackend, ListBucketsRequest,
  ObjectOwnership}
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

class BucketOperationsSuite extends AnyFunSuite with HandlerTesting:

  private def handler(region: String = "us-east-1"): S3Handler =
    new S3Handler(S3Config(region), provider, InMemoryBackend(clock), clock)

  private def code(body: Array[Byte]): Option[String] = TestXml.child(TestXml.parse(body), "Code")

  private def configuration(constraint: String, namespace: Boolean = true): Array[Byte] =
    val ns = if namespace then s""" xmlns="${XmlWriter.S3Namespace}"""" else ""
    s"""<?xml version="1.0" encoding="UTF-8"?><CreateBucketConfiguration$ns>$constraint</CreateBucketConfiguration>"""
      .getBytes(UTF_8)

  /** A CreateBucket with `body`, its payload hash signed. */
  private def create(h: S3Handler, bucket: String, body: Array[Byte] = Array.emptyByteArray,
    region: String = "us-east-1", headers: Headers = Headers.empty,
    creds: Credentials = Creds): (HttpResponse, Array[Byte]) =
    send(h, signed("PUT", s"/$bucket", region = region, payload = SigV4.sha256Hex(body), body = ByteStream(body),
      headers = headers, creds = creds))

  private def status(h: S3Handler, method: String, path: String, region: String = "us-east-1"): Int =
    run(h, method, path, region = region)._1.status

  test("CreateBucket answers 200 with Location, and HeadBucket then finds it"):
    val h = handler()
    val (r, body) = create(h, "bkt1")
    assert(r.status == 200, new String(body, UTF_8))
    assert(r.headers.get("Location").contains("/bkt1"))
    assert(body.isEmpty)
    val (head, _) = run(h, "HEAD", "/bkt1")
    assert(head.status == 200)
    assert(head.headers.get("x-amz-bucket-region").contains("us-east-1"))

  test("CreateBucket with the handler's region as LocationConstraint, and GetBucketLocation names it"):
    val h = handler("eu-west-3")
    val (r, body) = create(h, "bkt1", configuration("<LocationConstraint> eu-west-3 </LocationConstraint>"),
      region = "eu-west-3")
    assert(r.status == 200, new String(body, UTF_8))
    val (_, location) = run(h, "GET", "/bkt1", "location", region = "eu-west-3")
    assert(TestXml.parse(location).getTextContent == "eu-west-3")

  test("CreateBucket accepts an empty LocationConstraint and a configuration without a namespace in us-east-1"):
    val h = handler()
    assert(create(h, "bkt1", configuration("<LocationConstraint/>"))._1.status == 200)
    assert(create(h, "bkt2", configuration("<LocationConstraint>us-east-1</LocationConstraint>", namespace = false))
      ._1.status == 200)
    assert(create(h, "bkt3", configuration(""))._1.status == 200)

  test("CreateBucket with another region is IllegalLocationConstraintException"):
    val h = handler()
    val (r, body) = create(h, "bkt1", configuration("<LocationConstraint>eu-west-3</LocationConstraint>"))
    assert(r.status == 400)
    assert(code(body).contains("IllegalLocationConstraintException"))
    assert(status(h, "HEAD", "/bkt1") == 404)

  test("CreateBucket with malformed XML, another root element or a DOCTYPE is MalformedXML"):
    val h = handler()
    val bodies = Seq(
      "<CreateBucketConfiguration>",
      """<Other xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint/></Other>""",
      """<!DOCTYPE C [<!ENTITY e "us-east-1">]><CreateBucketConfiguration><LocationConstraint>&e;</LocationConstraint></CreateBucketConfiguration>""")
    for b <- bodies do
      val (r, body) = create(h, "bkt1", b.getBytes(UTF_8))
      assert(r.status == 400, b)
      assert(code(body).contains("MalformedXML"), b)
    assert(status(h, "HEAD", "/bkt1") == 404)

  test("CreateBucket with a body over 1 MiB is MalformedXML and the body is cancelled"):
    val reads = AtomicInteger()
    @volatile var cancelled = false
    val big = new ByteStream:
      def read(): Future[Option[ByteBuffer]] =
        if cancelled then Future.failed(new io.github.aspen_ddp.asyncs3.http.StreamAborted("cancelled"))
        else if reads.incrementAndGet() > 17 then Future.successful(None)
        else Future.successful(Some(ByteBuffer.wrap(new Array[Byte](64 * 1024))))
      def cancel(): Unit = cancelled = true
    val h = handler()
    val (r, body) = send(h, signed("PUT", "/bkt1", body = big))
    assert(r.status == 400)
    assert(code(body).contains("MalformedXML"))
    assert(cancelled)
    assert(reads.get <= 17)
    assert(status(h, "HEAD", "/bkt1") == 404)

  /** A body that records reads and cancel(), yielding `buffers` buffers of 64 KiB (or failing, if `fail`). */
  private class Recorded(buffers: Int, fail: Boolean = false) extends ByteStream:
    val reads = AtomicInteger()
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      val n = reads.incrementAndGet()
      if cancelled then Future.failed(new io.github.aspen_ddp.asyncs3.http.StreamAborted("cancelled"))
      else if fail then Future.failed(new io.github.aspen_ddp.asyncs3.http.StreamAborted("Connection closed"))
      else if n > buffers then Future.successful(None)
      else Future.successful(Some(ByteBuffer.wrap(new Array[Byte](64 * 1024))))
    def cancel(): Unit = cancelled = true

  test("CreateBucket declaring a Content-Length over 1 MiB is MalformedXML without reading the body"):
    val body = Recorded(32)
    val h = handler()
    val (r, out) = send(h, signed("PUT", "/bkt1", body = body, headers = Headers("Content-Length" -> "2097152")))
    assert(r.status == 400)
    assert(code(out).contains("MalformedXML"))
    assert(body.reads.get == 0)
    assert(body.cancelled)
    assert(status(h, "HEAD", "/bkt1") == 404)

  test("CreateBucket with a wrong Content-MD5 is BadDigest and creates nothing"):
    val h = handler()
    val sent = configuration("")
    val (r, out) = send(h, signed("PUT", "/bkt1", payload = SigV4.sha256Hex(sent), body = ByteStream(sent),
      headers = Headers("Content-MD5" -> "1B2M2Y8AsgTpgAmY7PhCfg==")))
    assert(r.status == 400)
    assert(code(out).contains("BadDigest"))
    assert(status(h, "HEAD", "/bkt1") == 404)

  test("CreateBucket whose client goes away mid-body creates nothing"):
    val h = handler()
    val ((r, _), _) = CapturedErr(send(h, signed("PUT", "/bkt1", body = Recorded(1, fail = true))))
    assert(r.status == 500)
    assert(status(h, "HEAD", "/bkt1") == 404)

  test("CreateBucket whose body fails verification creates nothing"):
    val h = handler()
    val sent = configuration("")
    val (r, body) = send(h, signed("PUT", "/bkt1", payload = SigV4.sha256Hex("other".getBytes(UTF_8)),
      body = ByteStream(sent)))
    assert(r.status == 400)
    assert(code(body).contains("XAmzContentSHA256Mismatch"))
    assert(status(h, "HEAD", "/bkt1") == 404)

  test("CreateBucket with an invalid name is InvalidBucketName"):
    val (r, body) = create(handler(), "Bad_Name")
    assert(r.status == 400)
    assert(code(body).contains("InvalidBucketName"))
    assert(TestXml.child(TestXml.parse(body), "BucketName").contains("Bad_Name"))

  test("re-creating your own bucket is 200 in us-east-1 and BucketAlreadyOwnedByYou elsewhere"):
    val east = handler()
    assert(create(east, "bkt1")._1.status == 200)
    assert(create(east, "bkt1")._1.status == 200)
    val paris = handler("eu-west-3")
    assert(create(paris, "bkt1", region = "eu-west-3")._1.status == 200)
    val (r, body) = create(paris, "bkt1", region = "eu-west-3")
    assert(r.status == 409)
    assert(code(body).contains("BucketAlreadyOwnedByYou"))
    assert(TestXml.child(TestXml.parse(body), "BucketName").contains("bkt1"))

  test("creating another owner's bucket is BucketAlreadyExists"):
    val h = handler()
    assert(create(h, "bkt1")._1.status == 200)
    val (r, body) = create(h, "bkt1", creds = Other)
    assert(r.status == 409)
    assert(code(body).contains("BucketAlreadyExists"))
    val (_, list) = run(h, "GET", "/")
    assert(new String(list, UTF_8).contains("<Name>bkt1</Name>"))

  test("CreateBucket with Object Lock is NotImplemented"):
    val h = handler()
    val (r, _) = create(h, "bkt1", headers = Headers("x-amz-bucket-object-lock-enabled" -> "true"))
    assert(r.status == 501)
    assert(status(h, "HEAD", "/bkt1") == 404)

  test("DeleteBucket answers 204, then NoSuchBucket"):
    val h = handler()
    create(h, "bkt1")
    assert(status(h, "DELETE", "/bkt1") == 204)
    val (r, body) = run(h, "DELETE", "/bkt1")
    assert(r.status == 404)
    assert(code(body).contains("NoSuchBucket"))
    assert(TestXml.child(TestXml.parse(body), "BucketName").contains("bkt1"))

  test("HEAD and GetBucketLocation of an invalid name are NoSuchBucket"):
    val h = handler()
    assert(run(h, "HEAD", "/Bad_Name")._1.status == 404)
    val (loc, body) = run(h, "GET", "/Bad_Name", "location")
    assert(loc.status == 404)
    assert(code(body).contains("NoSuchBucket"))

  test("HEAD, DELETE and GetBucketLocation of a missing or invalid name are NoSuchBucket"):
    val h = handler()
    val (head, headBody) = run(h, "HEAD", "/bkt1")
    assert(head.status == 404)
    assert(headBody.isEmpty)
    val (del, delBody) = run(h, "DELETE", "/Bad_Name")
    assert(del.status == 404)
    assert(code(delBody).contains("NoSuchBucket"))
    val (loc, locBody) = run(h, "GET", "/bkt1", "location")
    assert(loc.status == 404)
    assert(code(locBody).contains("NoSuchBucket"))

  private def listed(body: Array[Byte]): (Vector[String], Option[String], Option[String]) =
    val doc = TestXml.parse(body)
    val names = doc.getElementsByTagName("Name")
    (Vector.tabulate(names.getLength)(names.item(_).getTextContent), TestXml.child(doc, "ContinuationToken"),
      TestXml.child(doc, "Prefix"))

  test("ListBuckets pages by max-buckets with a continuation token, in name order"):
    val h = handler()
    Seq("bkt3", "bkt1", "bkt2").foreach(create(h, _))
    val (first, firstBody) = run(h, "GET", "/", "max-buckets=2")
    assert(first.status == 200)
    val (names, token, _) = listed(firstBody)
    assert(names == Vector("bkt1", "bkt2") && token.isDefined)
    val (_, secondBody) = run(h, "GET", "/", s"max-buckets=2&continuation-token=${token.get}")
    assert(listed(secondBody) == (Vector("bkt3"), None, None))
    val (_, exact) = run(h, "GET", "/", "max-buckets=3")
    assert(listed(exact) == (Vector("bkt1", "bkt2", "bkt3"), None, None))

  test("ListBuckets filters by prefix (echoed) and bucket-region"):
    val h = handler()
    Seq("abc1", "abd2", "bkt3").foreach(create(h, _))
    val (_, byPrefix) = run(h, "GET", "/", "prefix=ab&max-buckets=1")
    val (names, token, prefix) = listed(byPrefix)
    assert(names == Vector("abc1") && prefix.contains("ab"))
    val (_, rest) = run(h, "GET", "/", s"prefix=ab&max-buckets=1&continuation-token=${token.get}")
    assert(listed(rest) == (Vector("abd2"), None, Some("ab")))
    assert(listed(run(h, "GET", "/", "bucket-region=us-east-1")._2)._1.size == 3)
    assert(listed(run(h, "GET", "/", "bucket-region=eu-west-1")._2)._1.isEmpty)

  test("ListBuckets refuses a max-buckets outside 1..10000 and a bad continuation token"):
    val h = handler()
    create(h, "bkt1")
    for q <- Seq("max-buckets=0", "max-buckets=10001", "max-buckets=x", "continuation-token=%21%21") do
      val (r, body) = run(h, "GET", "/", q)
      assert(r.status == 400 && code(body).contains("InvalidArgument"), q)

  test("GetBucketVersioning: an unversioned bucket has an empty VersioningConfiguration; a missing one is 404"):
    val h = handler()
    create(h, "bkt1")
    val (ok, body) = run(h, "GET", "/bkt1", "versioning")
    assert(ok.status == 200)
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "VersioningConfiguration" && doc.getNamespaceURI == XmlWriter.S3Namespace)
    assert(doc.getChildNodes.getLength == 0)
    val (missing, missingBody) = run(h, "GET", "/nobkt", "versioning")
    assert(missing.status == 404 && code(missingBody).contains("NoSuchBucket"))

  test("ListBuckets lists the requester's buckets by name with owner and creation date"):
    val h = handler()
    create(h, "bkt3")
    create(h, "bkt2", creds = Other)
    create(h, "bkt1")
    val (r, body) = run(h, "GET", "/")
    assert(r.status == 200)
    assert(r.headers.get("Content-Type").contains("application/xml"))
    val doc = TestXml.parse(body)
    assert(doc.getLocalName == "ListAllMyBucketsResult")
    assert(doc.getNamespaceURI == XmlWriter.S3Namespace)
    val owner = doc.getElementsByTagName("Owner").item(0).asInstanceOf[org.w3c.dom.Element]
    assert(TestXml.child(owner, "ID").contains(Creds.account.toString))
    assert(TestXml.child(owner, "DisplayName").contains(Creds.account.toString))
    val buckets = doc.getElementsByTagName("Bucket")
    val entries = (0 until buckets.getLength).map(i => buckets.item(i).asInstanceOf[org.w3c.dom.Element])
    assert(entries.map(e => TestXml.child(e, "Name").get) == Seq("bkt1", "bkt3"))
    for e <- entries do
      assert(TestXml.child(e, "CreationDate").contains("2026-12-06T08:09:10.000Z"))
      assert(TestXml.child(e, "BucketRegion").contains("us-east-1"))

  test("two keys of one account see the same buckets, owned by the account"):
    val second = Credentials("AKIASECONDEXAMPLE000", "secondSecretKeyEXAMPLEsecondSecretKeyEXA", Creds.account)
    val h = new S3Handler(S3Config(), CredentialProvider.static(Creds, second), InMemoryBackend(clock), clock)
    assert(create(h, "bkt1")._1.status == 200)
    assert(create(h, "bkt2", creds = second)._1.status == 200)
    for creds <- Seq(Creds, second) do
      val (r, body) = send(h, signed("GET", "/", creds = creds))
      assert(r.status == 200)
      assert(listed(body)._1 == Vector("bkt1", "bkt2"))
      val owner = TestXml.parse(body).getElementsByTagName("Owner").item(0).asInstanceOf[org.w3c.dom.Element]
      assert(TestXml.child(owner, "ID").contains(Creds.account.toString))
      assert(TestXml.child(owner, "DisplayName").contains(Creds.account.toString))

  test("ListBuckets with no buckets has an empty Buckets element"):
    val (r, body) = run(handler(), "GET", "/")
    assert(r.status == 200)
    val doc = TestXml.parse(body)
    assert(doc.getElementsByTagName("Buckets").getLength == 1)
    assert(doc.getElementsByTagName("Bucket").getLength == 0)

  /** A CreateBucket of `bkt1` with `headers`: its answer, and the ownership of the bucket if one was made. */
  private def createWith(headers: (String, String)*): ((Int, Option[String]), Option[ObjectOwnership]) =
    val backend = InMemoryBackend(clock)
    val (r, body) = create(S3Handler(S3Config(), provider, backend, clock), "bkt1", headers = Headers(headers*))
    val made = backend.listBuckets(ListBucketsRequest(Creds.account))
    val ownership =
      if Await.result(made, 5.seconds).isEmpty then None
      else Await.result(backend.getBucketOwnership(GetBucketOwnershipRequest(Authorize.Always, "bkt1")), 5.seconds)
    ((r.status, Option.when(body.nonEmpty)(code(body)).flatten), ownership)

  private val Ownership = "x-amz-object-ownership"

  test("CreateBucket takes the ownership, BucketOwnerEnforced without one"):
    assert(createWith() == ((200, None), Some(ObjectOwnership.BucketOwnerEnforced)))
    for o <- ObjectOwnership.values do
      assert(createWith(Ownership -> o.name) == ((200, None), Some(o)), o)
      assert(createWith(Ownership -> o.name, "x-amz-acl" -> "private") == ((200, None), Some(o)), o)

  test("CreateBucket with another ownership or ACL value is InvalidArgument, before anything else is judged"):
    val refused = ((400, Some("InvalidArgument")), None)
    for value <- Seq("Nonsense", "bucketownerenforced", "") do
      assert(createWith(Ownership -> value) == refused, value)
      assert(createWith(Ownership -> value, "x-amz-acl" -> "public-read") == refused, value)
    assert(createWith(Ownership -> "ObjectWriter", Ownership -> "BucketOwnerEnforced") == refused)
    assert(createWith(Ownership -> "ObjectWriter", "x-amz-acl" -> "nonsense") == refused)
    assert(createWith("x-amz-acl" -> "nonsense", "x-amz-bucket-object-lock-enabled" -> "true") == refused)

  test("CreateBucket with an ACL but private is refused, and makes no bucket"):
    val acls = Seq("x-amz-acl" -> "public-read", "x-amz-acl" -> "authenticated-read",
      "x-amz-acl" -> "public-read-write", "x-amz-acl" -> "bucket-owner-full-control", "x-amz-grant-read" -> "id=a")
    for acl <- acls do
      assert(createWith(acl) == ((400, Some("InvalidBucketAclWithObjectOwnership")), None), acl)
    for o <- Seq(ObjectOwnership.ObjectWriter, ObjectOwnership.BucketOwnerPreferred) do
      // Every new bucket is blocked, so no public ACL gets past BlockPublicAcls
      for acl <- acls.take(3) do
        assert(createWith(Ownership -> o.name, acl) == ((403, Some("AccessDenied")), None), acl)
      for acl <- acls.drop(3) do
        assert(createWith(Ownership -> o.name, acl) == ((501, Some("NotImplemented")), None), acl)

