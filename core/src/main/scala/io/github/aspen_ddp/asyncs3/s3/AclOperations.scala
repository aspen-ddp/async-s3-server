package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{HeadBucketRequest, HeadObjectRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}
import java.util.Locale
import scala.concurrent.{ExecutionContext, Future}

/** There are no ACLs: every bucket and object is private, and a request to set anything else is refused, as S3 does
  * for a bucket with ACLs disabled. These are the ACL headers a write may carry.
  */
object AclHeaders:
  private val Acl = "x-amz-acl"
  private val GrantPrefix = "x-amz-grant-"

  private val CannedAcls = Set("private", "public-read", "public-read-write", "aws-exec-read", "authenticated-read",
    "bucket-owner-read", "bucket-owner-full-control", "log-delivery-write")

  /** Accepts `x-amz-acl: private`, and on an object `bucket-owner-full-control`, which is true of every object here.
    * A value that is no canned ACL is `InvalidArgument`; another canned one, or any `x-amz-grant-*` header, is
    * `AccessControlListNotSupported`. Every value of a repeated header counts.
    */
  def check(headers: Headers, onObject: Boolean): Either[S3Error, Unit] =
    val values = headers.getAll(Acl).map(_.trim)
    val accepted = if onObject then Set("private", "bucket-owner-full-control") else Set("private")
    val grants = headers.entries.exists((name, _) => name.toLowerCase(Locale.ROOT).startsWith(GrantPrefix))
    values.find(!CannedAcls(_)) match
      case Some(unknown) => Left(S3Error.InvalidArgument(s"Unknown $Acl", Some(Acl -> unknown)))
      case None => Either.cond(!grants && values.forall(accepted), (), S3Error.AccessControlListNotSupported())

/** GetBucketAcl, PutBucketAcl, GetObjectAcl and PutObjectAcl, for the bucket's owner alone. An ACL is its resource's
  * owner (an object's is the account that wrote it) with `FULL_CONTROL`; a PUT changes nothing, and succeeds only if
  * it asks for that.
  */
final class AclOperations(backend: StorageBackend)(using ExecutionContext):
  import AclOperations.*

  def getBucketAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    bucketOwner(request, context, S3Action.GetBucketAcl).map(describe)

  def getObjectAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    ObjectOperations.versionCheck(request.query) match
      case Left(error) => Future.failed(error)
      case Right(_) => objectOwner(request, context, S3Action.GetObjectAcl).map(describe)

  def putBucketAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    put(request, context, onObject = false)(bucketOwner(request, context, S3Action.PutBucketAcl))

  def putObjectAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    ObjectOperations.versionCheck(request.query) match
      case Left(error) => Future.failed(error)
      case Right(_) =>
        put(request, context, onObject = true)(objectOwner(request, context, S3Action.PutObjectAcl))

  /** The owner of the request's bucket, which the requester must be allowed `action` on. */
  private def bucketOwner(request: S3Request, context: RequestContext, action: S3Action): Future[AccountId] =
    val name = request.resource match
      case Resource.Bucket(name) => name
      case other => throw IllegalArgumentException(s"not a bucket: $other")
    backend.headBucket(HeadBucketRequest(Authorization.ofRequest(request, context, action), name)).map(_.owner)

  /** The owner of the request's object, which the requester must be allowed `action` on. */
  private def objectOwner(request: S3Request, context: RequestContext, action: S3Action): Future[AccountId] =
    val (bucket, key) = request.resource match
      case Resource.Object(bucket, key) => (bucket, key)
      case other => throw IllegalArgumentException(s"not an object: $other")
    backend.headObject(HeadObjectRequest(Authorization.ofRequest(request, context, action), bucket, key)).map(_.owner)

  /** The headers are checked first, then `owner` is read (and the requester's right with it), then the body. */
  private def put(request: S3Request, context: RequestContext, onObject: Boolean)(
    owner: => Future[AccountId]): Future[HttpResponse] =
    val headers = request.http.headers
    AclHeaders.check(headers, onObject) match
      case Left(error) => Future.failed(error)
      case Right(()) =>
        for
          id <- owner
          body <- readBody(request, context)
          _ <- judge(headers.contains("x-amz-acl"), body, id).fold(Future.failed, Future.successful)
        yield HttpResponse(200)

  private def readBody(request: S3Request, context: RequestContext): Future[Array[Byte]] =
    // A body declared too long is refused before any of it is read.
    if context.contentLength.exists(_ > MaxAclBytes) then Future.failed(S3Error.MalformedACLError())
    else
      ByteStream.readAll(request.http.body, MaxAclBytes)
        .recoverWith { case _: BodyTooLarge => Future.failed(S3Error.MalformedACLError()) }
        .flatMap(body => context.digests.map(_ => body))

  private def describe(owner: AccountId): HttpResponse =
    val id = owner.toString
    val w = XmlWriter()
    w.open("AccessControlPolicy", "xmlns" -> XmlWriter.S3Namespace)
    w.open("Owner").leaf("ID", id).leaf("DisplayName", id).close()
    w.open("AccessControlList").open("Grant")
    w.open("Grantee", "xmlns:xsi" -> XmlReader.XsiNamespace, "xsi:type" -> CanonicalUser)
    w.leaf("ID", id).leaf("DisplayName", id).close()
    w.leaf("Permission", FullControl)
    w.close().close().close()
    S3Handler.xmlResponse(200, w.toBytes)

object AclOperations:
  /** The most PutBucketAcl or PutObjectAcl body read. */
  val MaxAclBytes: Long = 64L << 10

  private val CanonicalUser = "CanonicalUser"
  private val FullControl = "FULL_CONTROL"

  /** Whether a PUT asks for what the resource of `owner` has: by `x-amz-acl` (`header`, already checked) with no
    * body, or by a body alone.
    */
  private def judge(header: Boolean, body: Array[Byte], owner: AccountId): Either[S3Error, Unit] =
    if header then
      Either.cond(body.isEmpty, (), S3Error.InvalidRequest("Specify an ACL by a header or by a body, not both"))
    else
      XmlReader.parse(body).left.map(_ => S3Error.MalformedACLError()).flatMap(judgeDocument(_, owner.toString))

  /** A document must say what GetAcl answers: one grant, of `FULL_CONTROL` to `owner`, and no other `Owner`. An
    * element where no ACL has one is malformed; a grantee that also names a `URI` or an `EmailAddress`, or whose
    * `xsi:type` is not `CanonicalUser` (whatever its prefix), is another grantee. Otherwise only the ids and the
    * permission are compared.
    */
  private def judgeDocument(root: XmlElement, owner: String): Either[S3Error, Unit] =
    def texts(of: Vector[XmlElement], name: String) = of.flatMap(_.childrenNamed(name)).map(_.text.trim)
    def holdsOnly(element: XmlElement, names: String*) = element.children.forall(c => names.contains(c.name))
    val lists = root.childrenNamed("AccessControlList")
    val grants = lists.flatMap(_.childrenNamed("Grant"))
    val wellFormed = root.name == "AccessControlPolicy" && lists.size == 1 &&
      holdsOnly(root, "Owner", "AccessControlList") &&
      holdsOnly(lists.head, "Grant") &&
      grants.forall(holdsOnly(_, "Grantee", "Permission"))
    if !wellFormed then
      Left(S3Error.MalformedACLError())
    else
      val grantees = grants.flatMap(_.childrenNamed("Grantee"))
      val same = texts(root.childrenNamed("Owner"), "ID").forall(_ == owner) &&
        grants.size == 1 &&
        texts(grants, "Permission") == Vector(FullControl) &&
        grantees.size == 1 && texts(grantees, "ID") == Vector(owner) &&
        grantees.forall(g => g.child("URI").isEmpty && g.child("EmailAddress").isEmpty) &&
        grantees.flatMap(_.xsiType).forall(_.trim.split(":", 2).last == CanonicalUser)
      Either.cond(same, (), S3Error.AccessControlListNotSupported())
