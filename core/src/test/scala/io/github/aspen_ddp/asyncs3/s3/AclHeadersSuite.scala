package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, ObjectAcl}
import org.scalatest.funsuite.AnyFunSuite

class AclHeadersSuite extends AnyFunSuite:
  private def parse(onObject: Boolean, headers: (String, String)*) = AclHeaders.parse(Headers(headers*), onObject)

  private def served(acl: CannedAcl) = Right(Some(AskedAcl.Served(ObjectAcl(acl))))
  private def unserved(what: String, public: Boolean = false) = Right(Some(AskedAcl.Unserved(what, public)))

  private def invalid(result: Either[S3Error, Option[AskedAcl]]) = result match
    case Left(_: S3Error.InvalidArgument) => true
    case _ => false

  test("no ACL header asks for nothing"):
    for onObject <- Seq(false, true) do
      assert(parse(onObject) == Right(None))
      assert(parse(onObject, "Content-Type" -> "text/plain") == Right(None))

  test("every canned ACL, on a bucket and on an object"):
    for onObject <- Seq(false, true) do
      def asked(value: String) = parse(onObject, "x-amz-acl" -> value)
      assert(asked("private") == served(CannedAcl.Private))
      assert(asked("public-read") == served(CannedAcl.PublicRead))
      assert(asked("authenticated-read") == served(CannedAcl.AuthenticatedRead))
      assert(asked("public-read-write") == unserved("x-amz-acl: public-read-write", public = true))
      for value <- Seq("aws-exec-read", "bucket-owner-read", "log-delivery-write") do
        assert(asked(value) == unserved(s"x-amz-acl: $value"), value)
    assert(parse(onObject = true, "x-amz-acl" -> "bucket-owner-full-control") ==
      Right(Some(AskedAcl.Served(ObjectAcl(bucketOwnerFullControl = true)))))
    assert(parse(onObject = false, "x-amz-acl" -> "bucket-owner-full-control") ==
      unserved("x-amz-acl: bucket-owner-full-control"))

  test("the header's name is in any case, and its value is trimmed"):
    assert(parse(onObject = true, "X-Amz-Acl" -> " public-read ") == served(CannedAcl.PublicRead))

  test("an unknown value is InvalidArgument, whatever else is sent"):
    for value <- Seq("public", "Public-Read", "") do
      assert(invalid(parse(onObject = true, "x-amz-acl" -> value)), value)
    assert(invalid(parse(onObject = true, "x-amz-acl" -> "private", "x-amz-acl" -> "nonsense")))
    assert(invalid(parse(onObject = true, "x-amz-acl" -> "nonsense", "x-amz-grant-read" -> "id=1")))

  test("two different values are InvalidArgument, and two equal ones count once"):
    assert(invalid(parse(onObject = true, "x-amz-acl" -> "private", "x-amz-acl" -> "public-read")))
    assert(invalid(parse(onObject = false, "x-amz-acl" -> "private", "x-amz-acl" -> "public-read",
      "x-amz-grant-read" -> "id=1")))
    assert(parse(onObject = true, "x-amz-acl" -> "public-read", "X-Amz-Acl" -> " public-read") ==
      served(CannedAcl.PublicRead))

  test("any x-amz-grant-* header is not served, with x-amz-acl or without"):
    for name <- Seq("x-amz-grant-read", "x-amz-grant-write", "x-amz-grant-read-acp", "x-amz-grant-write-acp",
        "x-amz-grant-full-control", "X-Amz-Grant-Read"); onObject <- Seq(false, true) do
      val what = name.toLowerCase
      assert(parse(onObject, name -> "id=1") == unserved(what), name)
      assert(parse(onObject, "x-amz-acl" -> "private", name -> "id=1") == unserved(what), name)
      // A public ACL asked for stays public, whatever is sent with it
      for acl <- Seq("public-read", "authenticated-read") do
        assert(parse(onObject, "x-amz-acl" -> acl, name -> "id=1") == unserved(what, public = true), (name, acl))
      assert(parse(onObject, "x-amz-acl" -> "public-read-write", name -> "id=1") ==
        unserved("x-amz-acl: public-read-write", public = true), name)
