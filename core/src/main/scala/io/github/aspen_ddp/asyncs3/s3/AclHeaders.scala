package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, ObjectAcl}
import java.util.Locale

/** The ACL a request asks for, by its headers or a body. */
enum AskedAcl:
  case Served(acl: ObjectAcl)
  /** Valid on AWS but not served: `what` names it. `public`: a public canned ACL was asked for (public-read,
    * authenticated-read or public-read-write), alone or with a grant header.
    */
  case Unserved(what: String, public: Boolean)

  /** Whether it asks to let everyone, or every account, in. */
  def isPublic: Boolean = this match
    case Served(acl) => acl.canned != CannedAcl.Private
    case Unserved(_, public) => public

/** The ACL headers a write, or a PUT of an ACL, may carry: `x-amz-acl` and `x-amz-grant-*`. */
object AclHeaders:
  private val Acl = "x-amz-acl"
  private val GrantPrefix = "x-amz-grant-"
  private val PublicReadWrite = "public-read-write"
  private val BucketOwnerFullControl = "bucket-owner-full-control"

  private val PublicCannedAcls = Set("public-read", "authenticated-read", PublicReadWrite)

  private val CannedAcls = PublicCannedAcls ++
    Set("private", "aws-exec-read", "bucket-owner-read", BucketOwnerFullControl, "log-delivery-write")

  /** What the headers ask for, `None` if there are none of them. A value of `x-amz-acl` that is no canned ACL, or two
    * different ones, is `InvalidArgument`. Any `x-amz-grant-*` header is not served.
    */
  def parse(headers: Headers, onObject: Boolean): Either[S3Error, Option[AskedAcl]] =
    val values = headers.getAll(Acl).map(_.trim).distinct
    values.find(!CannedAcls(_)) match
      case Some(unknown) => Left(S3Error.InvalidArgument(s"Unknown $Acl", Some(Acl -> unknown)))
      case None if values.size > 1 =>
        Left(S3Error.InvalidArgument(s"Different values of $Acl", Some(Acl -> values.mkString(", "))))
      case None => Right(asked(values.headOption, grantHeader(headers), onObject))

  private def asked(value: Option[String], grant: Option[String], onObject: Boolean): Option[AskedAcl] =
    def served(canned: CannedAcl) = AskedAcl.Served(ObjectAcl(canned))
    def unserved(acl: String) = AskedAcl.Unserved(s"$Acl: $acl", public = PublicCannedAcls(acl))
    if value.contains(PublicReadWrite) then
      // Whatever else is sent, so that BlockPublicAcls refuses it
      Some(unserved(PublicReadWrite))
    else if grant.isDefined then
      grant.map(AskedAcl.Unserved(_, public = value.exists(PublicCannedAcls)))
    else
      value.map:
        case "private" => served(CannedAcl.Private)
        case "public-read" => served(CannedAcl.PublicRead)
        case "authenticated-read" => served(CannedAcl.AuthenticatedRead)
        case BucketOwnerFullControl if onObject => AskedAcl.Served(ObjectAcl(bucketOwnerFullControl = true))
        case other => unserved(other)

  /** The ACL a write stores: private without one. What is not served is refused by the write's `authorize`
    * (`Authorization.ofWrite`), before anything is stored; it counts as private here.
    */
  def toStore(asked: Option[AskedAcl]): ObjectAcl = asked match
    case Some(AskedAcl.Served(acl)) => acl
    case Some(AskedAcl.Unserved(_, _)) | None => ObjectAcl()

  /** The name of the first `x-amz-grant-*` header, in lower case. */
  private def grantHeader(headers: Headers): Option[String] =
    headers.entries.map((name, _) => name.toLowerCase(Locale.ROOT)).find(_.startsWith(GrantPrefix))
