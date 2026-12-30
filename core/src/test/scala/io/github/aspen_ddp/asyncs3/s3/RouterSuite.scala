package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest}
import org.scalatest.funsuite.AnyFunSuite

class RouterSuite extends AnyFunSuite:

  private def route(method: String, rawPath: String, rawQuery: String = "", headers: Headers = Headers.empty) =
    Router.route(HttpRequest(method, rawPath, rawQuery, headers, ByteStream.empty))

  private def resource(path: String): Resource = route("GET", path).toOption.get.resource

  test("operations table"):
    val cases = Seq(
      ("GET", "/", "") -> (Operation.ListBuckets, Resource.Service),
      ("GET", "/b", "location") -> (Operation.GetBucketLocation, Resource.Bucket("b")),
      ("GET", "/b/", "location=") -> (Operation.GetBucketLocation, Resource.Bucket("b")),
      ("GET", "/b", "uploads") -> (Operation.ListMultipartUploads, Resource.Bucket("b")),
      ("GET", "/b", "list-type=2&prefix=x") -> (Operation.ListObjectsV2, Resource.Bucket("b")),
      ("GET", "/b", "prefix=x") -> (Operation.ListObjects, Resource.Bucket("b")),
      ("GET", "/b", "") -> (Operation.ListObjects, Resource.Bucket("b")),
      ("HEAD", "/b", "") -> (Operation.HeadBucket, Resource.Bucket("b")),
      ("PUT", "/b", "") -> (Operation.CreateBucket, Resource.Bucket("b")),
      ("DELETE", "/b", "") -> (Operation.DeleteBucket, Resource.Bucket("b")),
      ("POST", "/b", "delete") -> (Operation.DeleteObjects, Resource.Bucket("b")),
      ("GET", "/b/k", "uploadId=u") -> (Operation.ListParts, Resource.Object("b", "k")),
      ("GET", "/b/k", "") -> (Operation.GetObject, Resource.Object("b", "k")),
      ("HEAD", "/b/k", "") -> (Operation.HeadObject, Resource.Object("b", "k")),
      ("PUT", "/b/k", "partNumber=1&uploadId=u") -> (Operation.UploadPart, Resource.Object("b", "k")),
      ("PUT", "/b/k", "") -> (Operation.PutObject, Resource.Object("b", "k")),
      ("DELETE", "/b/k", "uploadId=u") -> (Operation.AbortMultipartUpload, Resource.Object("b", "k")),
      ("DELETE", "/b/k", "") -> (Operation.DeleteObject, Resource.Object("b", "k")),
      ("POST", "/b/k", "uploads") -> (Operation.CreateMultipartUpload, Resource.Object("b", "k")),
      ("POST", "/b/k", "uploadId=u") -> (Operation.CompleteMultipartUpload, Resource.Object("b", "k")),
      ("GET", "/b", "acl") -> (Operation.GetBucketAcl, Resource.Bucket("b")),
      ("PUT", "/b", "acl") -> (Operation.PutBucketAcl, Resource.Bucket("b")),
      ("GET", "/b/k", "acl") -> (Operation.GetObjectAcl, Resource.Object("b", "k")),
      ("PUT", "/b/k", "acl") -> (Operation.PutObjectAcl, Resource.Object("b", "k")),
      ("GET", "/b", "cors") -> (Operation.GetBucketCors, Resource.Bucket("b")),
      ("GET", "/b", "list-type=2&cors") -> (Operation.GetBucketCors, Resource.Bucket("b")),
      ("PUT", "/b", "cors") -> (Operation.PutBucketCors, Resource.Bucket("b")),
      ("DELETE", "/b", "cors") -> (Operation.DeleteBucketCors, Resource.Bucket("b")),
      ("GET", "/b", "lifecycle") -> (Operation.GetBucketLifecycleConfiguration, Resource.Bucket("b")),
      ("GET", "/b", "list-type=2&lifecycle=") -> (Operation.GetBucketLifecycleConfiguration, Resource.Bucket("b")),
      ("PUT", "/b", "lifecycle") -> (Operation.PutBucketLifecycleConfiguration, Resource.Bucket("b")),
      ("DELETE", "/b", "lifecycle") -> (Operation.DeleteBucketLifecycle, Resource.Bucket("b")),
      ("GET", "/b/k", "lifecycle") -> (Operation.GetObject, Resource.Object("b", "k")),
      ("GET", "/b/k", "cors") -> (Operation.GetObject, Resource.Object("b", "k")),
      ("GET", "/b", "policy") -> (Operation.GetBucketPolicy, Resource.Bucket("b")),
      ("GET", "/b", "list-type=2&policy=") -> (Operation.GetBucketPolicy, Resource.Bucket("b")),
      ("PUT", "/b", "policy") -> (Operation.PutBucketPolicy, Resource.Bucket("b")),
      ("DELETE", "/b", "policy") -> (Operation.DeleteBucketPolicy, Resource.Bucket("b")),
      ("GET", "/b", "policyStatus") -> (Operation.GetBucketPolicyStatus, Resource.Bucket("b")),
      ("GET", "/b", "publicAccessBlock") -> (Operation.GetPublicAccessBlock, Resource.Bucket("b")),
      ("PUT", "/b", "publicAccessBlock") -> (Operation.PutPublicAccessBlock, Resource.Bucket("b")),
      ("DELETE", "/b", "publicAccessBlock") -> (Operation.DeletePublicAccessBlock, Resource.Bucket("b")),
      ("GET", "/b", "ownershipControls") -> (Operation.GetBucketOwnershipControls, Resource.Bucket("b")),
      ("PUT", "/b", "ownershipControls") -> (Operation.PutBucketOwnershipControls, Resource.Bucket("b")),
      ("DELETE", "/b", "ownershipControls") -> (Operation.DeleteBucketOwnershipControls, Resource.Bucket("b")),
      ("GET", "/b/k", "policy") -> (Operation.GetObject, Resource.Object("b", "k")),
      ("GET", "/b", "versioning") -> (Operation.GetBucketVersioning, Resource.Bucket("b")),
      ("PUT", "/b", "versioning") -> (Operation.PutBucketVersioning, Resource.Bucket("b")),
    )
    for ((m, p, q), (op, res)) <- cases do
      route(m, p, q) match
        case Right(r) =>
          assert(r.operation == op, s"$m $p?$q")
          assert(r.resource == res, s"$m $p?$q")
        case Left(e) => fail(s"$m $p?$q: $e")

  test("the request is carried through"):
    val req = HttpRequest("GET", "/b/k", "", Headers("Host" -> "x"), ByteStream.empty)
    val routed = Router.route(req).toOption.get
    assert(routed.http.eq(req) && routed.received.eq(req))

  test("keys are split on the raw path and decoded once"):
    assert(resource("/b/a%2Fb") == Resource.Object("b", "a/b"))
    assert(resource("/b//k") == Resource.Object("b", "/k"))
    assert(resource("/b/dir/") == Resource.Object("b", "dir/"))
    assert(resource("/b/a+b") == Resource.Object("b", "a+b"))
    assert(resource("/b/%E2%9C%93") == Resource.Object("b", "✓"))
    assert(resource("/b/a%2520") == Resource.Object("b", "a%20"))
    assert(resource("/b%2Fc/k") == Resource.Object("b/c", "k"))

  test("query values are decoded with plus as space and kept for later"):
    val r = route("GET", "/b", "list-type=2&prefix=a+b%2Bc&delimiter=%2F").toOption.get
    assert(r.query.get("prefix").contains("a b+c"))
    assert(r.query.get("delimiter").contains("/"))
    assert(r.query.contains("list-type"))
    assert(!r.query.contains("marker"))

  test("parameters without a value are present with an empty value"):
    val q = QueryParams.parse("uploads&a=&&b=1=2").get
    assert(q.get("uploads").contains(""))
    assert(q.get("a").contains(""))
    assert(q.get("b").contains("1=2"))
    assert(q.entries.size == 3)

  test("non-subresource parameters do not change the operation"):
    assert(route("GET", "/b/k", "x-id=GetObject&response-content-type=text/plain&versionId=null").map(_.operation) ==
      Right(Operation.GetObject))
    assert(route("PUT", "/b/k", "x-id=PutObject").map(_.operation) == Right(Operation.PutObject))
    assert(route("GET", "/b", "list-type=2&x-id=ListObjectsV2").map(_.operation) == Right(Operation.ListObjectsV2))

  test("malformed paths and queries are InvalidURI"):
    for (p, q) <- Seq("/b/%zz" -> "", "/b/%C3" -> "", "//k" -> "", "/%zz" -> "", "/b" -> "prefix=%G0") do
      assert(route("GET", p, q) == Left(S3Error.InvalidURI()), s"$p?$q")

  test("bucket names are not validated by the router"):
    assert(resource("/%2F") == Resource.Bucket("/"))

  test("a key over 1024 bytes is KeyTooLongError"):
    assert(route("GET", "/b/" + "a" * 1024).isRight)
    assert(route("GET", "/b/" + "a" * 1025) == Left(S3Error.KeyTooLongError(1025)))
    assert(route("GET", "/b/" + "%E2%9C%93" * 342) == Left(S3Error.KeyTooLongError(1026)))
    assert(route("GET", "/b/" + "%E2%9C%93" * 341).isRight)

  test("unsupported methods are MethodNotAllowed with the resource type"):
    assert(route("PATCH", "/b/k") == Left(S3Error.MethodNotAllowed("PATCH", "OBJECT")))
    assert(route("OPTIONS", "/b") == Left(S3Error.MethodNotAllowed("OPTIONS", "BUCKET")))
    assert(route("PUT", "/") == Left(S3Error.MethodNotAllowed("PUT", "SERVICE")))
    assert(route("HEAD", "/") == Left(S3Error.MethodNotAllowed("HEAD", "SERVICE")))
    assert(route("get", "/b/k") == Left(S3Error.MethodNotAllowed("get", "OBJECT")))

  test("unimplemented subresources and features are NotImplemented"):
    val cases = Seq(
      route("DELETE", "/b", "versioning"), route("PUT", "/b", "website"),
      route("DELETE", "/b", "website"), route("POST", "/b", "lifecycle"),
      route("GET", "/b", "tagging"), route("PUT", "/b/k", "torrent"),
      route("POST", "/b/k", "restore"), route("POST", "/b"), route("POST", "/b/k"))
    for r <- cases do assert(r.left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), r)
    assert(route("DELETE", "/b", "versioning") ==
      Left(S3Error.NotImplemented("The 'versioning' subresource is not implemented")))

  test("acl is served for GET and PUT only, and beside no other subresource"):
    for (m, p) <- Seq("HEAD" -> "/b", "DELETE" -> "/b", "POST" -> "/b", "HEAD" -> "/b/k", "DELETE" -> "/b/k",
        "POST" -> "/b/k") do
      assert(route(m, p, "acl").left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), s"$m $p")
    for (m, p, q) <- Seq(("PUT", "/b", "acl&policy"), ("PUT", "/b/k", "acl&retention")) do
      assert(route(m, p, q).left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), s"$m $p?$q")

  test("cors is served for GET, PUT and DELETE only, and beside no other subresource"):
    for m <- Seq("HEAD", "POST") do
      assert(route(m, "/b", "cors").left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), m)
    for (m, q) <- Seq("GET" -> "cors&acl", "GET" -> "acl&cors", "PUT" -> "cors&policy", "PUT" -> "acl&cors",
        "DELETE" -> "cors&lifecycle") do
      assert(route(m, "/b", q).left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), s"$m ?$q")

  test("the policy, block, ownership and lifecycle subresources are served beside no other, for their methods only"):
    val names = Seq("policy", "policyStatus", "publicAccessBlock", "ownershipControls", "lifecycle")
    val methods = Seq("GET", "HEAD", "PUT", "POST", "DELETE")
    val served = names.map(n => n -> (if n == "policyStatus" then Set("GET") else Set("GET", "PUT", "DELETE"))).toMap
    def refused(method: String, query: String) =
      assert(route(method, "/b", query).left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]),
        s"$method ?$query")
    for name <- names; method <- methods do
      if !served(name)(method) then refused(method, name)
      for other <- Seq("acl", "cors", "versioning", "website") ++ names.filter(_ != name) do
        refused(method, s"$name&$other")
        refused(method, s"$other&$name")

  test("versioning is served beside no other subresource"):
    for q <- Seq("versioning&cors", "cors&versioning", "versioning&acl", "acl&versioning", "versioning&policy") do
      for m <- Seq("GET", "PUT") do
        assert(route(m, "/b", q).left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), s"$m ?$q")
    for q <- Seq("versioning=", "versioning&list-type=2", "versioning&location") do
      assert(route("GET", "/b", q).map(_.operation) == Right(Operation.GetBucketVersioning), q)

  test("a PUT ?acl is the ACL call, whatever else it carries, so it never writes the object"):
    val copy = Headers("x-amz-copy-source" -> "/src/k")
    for q <- Seq("acl", "acl&partNumber=1&uploadId=u") do
      assert(route("PUT", "/b/k", q, copy).map(_.operation) == Right(Operation.PutObjectAcl), q)

  test("a PUT with uploadId is UploadPart even without partNumber, so it never overwrites the object"):
    assert(route("PUT", "/b/k", "uploadId=u").map(_.operation) == Right(Operation.UploadPart))
    assert(route("PUT", "/b/k", "partNumber=1").map(_.operation) == Right(Operation.PutObject))

  test("a PUT with x-amz-copy-source and uploadId is UploadPartCopy, even without partNumber"):
    val copy = Headers("x-amz-copy-source" -> "/src/k")
    for q <- Seq("partNumber=1&uploadId=u", "uploadId=u") do
      assert(route("PUT", "/b/k", q, copy).map(_.operation) == Right(Operation.UploadPartCopy), q)

  test("an object's tagging is served for GET, PUT and DELETE only, and beside no other subresource"):
    val served = Map("GET" -> Operation.GetObjectTagging, "PUT" -> Operation.PutObjectTagging,
      "DELETE" -> Operation.DeleteObjectTagging)
    for method <- Seq("GET", "HEAD", "PUT", "POST", "DELETE") do
      val routed = route(method, "/b/k", "tagging")
      served.get(method) match
        case Some(operation) => assert(routed.map(_.operation) == Right(operation), method)
        case None => assert(routed.left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), method)
      for q <- Seq("tagging&retention", "retention&tagging", "tagging&acl", "acl&tagging") do
        assert(route(method, "/b/k", q).left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), s"$method $q")

  test("an object's attributes are served for GET only, and beside no other subresource"):
    assert(route("GET", "/b/k", "attributes").map(_.operation) == Right(Operation.GetObjectAttributes))
    val copy = Headers("x-amz-copy-source" -> "/src/k")
    for (m, q) <- Seq("HEAD", "PUT", "POST", "DELETE").map(_ -> "attributes") ++
        Seq("GET" -> "attributes&tagging", "GET" -> "acl&attributes", "PUT" -> "attributes&uploadId=u",
          "PUT" -> "attributes&tagging") do
      assert(route(m, "/b/k", q, copy).left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), s"$m ?$q")

  test("the subresources of Object Lock are served for GET and PUT only, and beside no other"):
    for (path, name, get, put) <- Seq(
        ("/b", "object-lock", Operation.GetObjectLockConfiguration, Operation.PutObjectLockConfiguration),
        ("/b/k", "retention", Operation.GetObjectRetention, Operation.PutObjectRetention),
        ("/b/k", "legal-hold", Operation.GetObjectLegalHold, Operation.PutObjectLegalHold)) do
      // Whatever else it carries, so that none writes the object
      val copy = Headers("x-amz-copy-source" -> "/src/k")
      for q <- Seq(name, s"$name&versionId=v", s"$name&partNumber=1&uploadId=u") do
        assert(route("GET", path, q).map(_.operation) == Right(get), q)
        assert(route("PUT", path, q, copy).map(_.operation) == Right(put), q)
      for (m, q) <- Seq("HEAD" -> name, "POST" -> name, "DELETE" -> name, "GET" -> s"$name&acl", "PUT" -> s"acl&$name",
          "PUT" -> s"$name&tagging") do
        assert(route(m, path, q).left.toOption.exists(_.isInstanceOf[S3Error.NotImplemented]), s"$m $path?$q")

  test("a PUT or DELETE ?tagging is the tagging call, whatever else it carries, so it never touches the object"):
    val copy = Headers("x-amz-copy-source" -> "/src/k")
    for q <- Seq("tagging", "tagging=", "tagging&partNumber=1&uploadId=u", "uploadId=u&tagging") do
      assert(route("PUT", "/b/k", q, copy).map(_.operation) == Right(Operation.PutObjectTagging), q)
      assert(route("DELETE", "/b/k", q).map(_.operation) == Right(Operation.DeleteObjectTagging), q)

  test("a PUT with x-amz-copy-source and no uploadId is CopyObject"):
    val copy = Headers("x-amz-copy-source" -> "/src/k")
    for q <- Seq("", "partNumber=1", "x-id=CopyObject") do
      assert(route("PUT", "/b/k", q, copy).map(_.operation) == Right(Operation.CopyObject), q)
    assert(route("PUT", "/b", "", copy).map(_.operation) == Right(Operation.CreateBucket))
