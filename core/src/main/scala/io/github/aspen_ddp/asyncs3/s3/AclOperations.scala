package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, HeadBucketRequest, HeadObjectRequest, ObjectAcl,
  PutBucketAclRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}
import scala.concurrent.{ExecutionContext, Future}

/** GetBucketAcl, PutBucketAcl, GetObjectAcl and PutObjectAcl, for the bucket's owner alone. An ACL is its resource's
  * owner (an object's is the account that wrote it) with `FULL_CONTROL`, and for a public one a group's `READ`. A
  * bucket's may be set to `private`, `public-read` or `authenticated-read`; a PUT of an object's changes nothing, and
  * succeeds only if it asks for what the object has.
  */
final class AclOperations(backend: StorageBackend)(using ExecutionContext):
  import AclOperations.*

  /** While ACLs are off the answer is the owner alone; `IgnorePublicAcls` does not change it. */
  def getBucketAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val seen = SeenAccess(Authorization.ofRequest(request, context, S3Action.GetBucketAcl))
    backend.headBucket(HeadBucketRequest(seen.authorize, bucketOf(request))).map: info =>
      val access = seen.last
      describe(info.owner, if access.aclsEnabled then access.acl else CannedAcl.Private)

  def getObjectAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    ObjectOperations.versionCheck(request.query) match
      case Left(error) => Future.failed(error)
      case Right(_) => objectOwner(request, context, S3Action.GetObjectAcl).map(describe(_, CannedAcl.Private))

  /** The headers are checked first. Then the bucket is, with the requester's right and with what a header asks for;
    * then the body is read. The backend judges both again as it takes the ACL.
    */
  def putBucketAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    AclHeaders.parse(request.http.headers, onObject = false) match
      case Left(error) => Future.failed(error)
      case Right(header) =>
        val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketAcl)
        val seen = SeenAccess(authorize)
        for
          info <- backend.headBucket(HeadBucketRequest(seen.authorize, name))
          access = seen.last
          takes = (asked: AskedAcl) => Authorization.takesAsked(access, asked, onObject = false).map(_ => asked)
          _ <- header.fold(Right(()))(takes).fold(Future.failed, Future.successful)
          body <- SmallBody.read(request, context, MaxAclBytes, S3Error.MalformedACLError())
          asked <- header.fold(parse(body, info.owner).flatMap(takes))(alone(body, _))
            .fold(Future.failed, Future.successful)
          _ <- backend.putBucketAcl(PutBucketAclRequest(authorize, name, canned(asked)))
        yield HttpResponse(200)

  /** The headers are checked first, then the object is read (and the requester's right with it), then the body. */
  def putObjectAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    ObjectOperations.versionCheck(request.query) match
      case Left(error) => Future.failed(error)
      case Right(_) =>
        val headers = request.http.headers
        AclHeaders.check(headers, onObject = true) match
          case Left(error) => Future.failed(error)
          case Right(()) =>
            for
              owner <- objectOwner(request, context, S3Action.PutObjectAcl)
              body <- SmallBody.read(request, context, MaxAclBytes, S3Error.MalformedACLError())
              _ <- judgeObject(headers.contains("x-amz-acl"), body, owner).fold(Future.failed, Future.successful)
            yield HttpResponse(200)

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")

  /** The owner of the request's object, which the requester must be allowed `action` on. */
  private def objectOwner(request: S3Request, context: RequestContext, action: S3Action): Future[AccountId] =
    val (bucket, key) = request.resource match
      case Resource.Object(bucket, key) => (bucket, key)
      case other => throw IllegalArgumentException(s"not an object: $other")
    backend.headObject(HeadObjectRequest(Authorization.ofRequest(request, context, action), bucket, key)).map(_.owner)

  private def describe(owner: AccountId, acl: CannedAcl): HttpResponse =
    val id = owner.toString
    val w = XmlWriter()
    w.open("AccessControlPolicy", "xmlns" -> XmlWriter.S3Namespace)
    w.open("Owner").leaf("ID", id).leaf("DisplayName", id).close()
    w.open("AccessControlList")
    // The group's grant comes first, as in Ceph, whose tests rely on it.
    groupOf(acl).foreach: uri =>
      w.open("Grant")
      w.open("Grantee", "xmlns:xsi" -> XmlReader.XsiNamespace, "xsi:type" -> Group)
      w.leaf("URI", uri)
      w.close()
      w.leaf("Permission", Read)
      w.close()
    w.open("Grant")
    w.open("Grantee", "xmlns:xsi" -> XmlReader.XsiNamespace, "xsi:type" -> CanonicalUser)
    w.leaf("ID", id).leaf("DisplayName", id).close()
    w.leaf("Permission", FullControl)
    w.close().close().close()
    S3Handler.xmlResponse(200, w.toBytes)

object AclOperations:
  /** The most PutBucketAcl or PutObjectAcl body read. */
  val MaxAclBytes: Long = 64L << 10

  private val CanonicalUser = "CanonicalUser"
  private val Group = "Group"
  private val FullControl = "FULL_CONTROL"
  private val Read = "READ"

  private val AllUsers = "http://acs.amazonaws.com/groups/global/AllUsers"
  private val AuthenticatedUsers = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers"

  /** The group that `acl` lets read. */
  private def groupOf(acl: CannedAcl): Option[String] = acl match
    case CannedAcl.Private => None
    case CannedAcl.PublicRead => Some(AllUsers)
    case CannedAcl.AuthenticatedRead => Some(AuthenticatedUsers)

  /** What a PUT with an `x-amz-acl` or grant header asks for: the header's, if there is no body too. */
  private def alone(body: Array[Byte], header: AskedAcl): Either[S3Error, AskedAcl] =
    Either.cond(body.isEmpty, header,
      S3Error.InvalidRequest("Specify an ACL by a header or by a body, not both"))

  /** The ACL of what `Authorization.takesAsked` has let through, which is served. */
  private def canned(asked: AskedAcl): CannedAcl = asked match
    case AskedAcl.Served(acl) => acl.canned
    case AskedAcl.Unserved(what, _) => throw IllegalStateException(s"$what was not refused")

  /** A PUT of an object's ACL asks for what the object of `owner` has: by `x-amz-acl` (`header`, already checked) with
    * no body, or by a body alone.
    */
  private def judgeObject(header: Boolean, body: Array[Byte], owner: AccountId): Either[S3Error, Unit] =
    if header then
      alone(body, AskedAcl.Served(ObjectAcl())).map(_ => ())
    else
      parse(body, owner).flatMap: asked =>
        Either.cond(asked == AskedAcl.Served(ObjectAcl()), (), S3Error.AccessControlListNotSupported())

  /** A grant of a body: the owner's `FULL_CONTROL`, a group's `READ` as a served ACL has it, or another, named by
    * `what`.
    */
  private enum Grant:
    case Owners
    case Public(acl: CannedAcl)
    case Other(what: String)

  /** What a body asks for, on a resource whose owner shown is `owner`: the owner's `FULL_CONTROL` and at most one
    * `READ` for `AllUsers` or `AuthenticatedUsers` are served, anything else is not. A body that is no ACL, or has an
    * element where no ACL has one, is `MalformedACLError`. A grantee is the owner if it names the owner's id and no
    * `URI` or `EmailAddress`, and a group if it names a `URI` and neither of the others; its `xsi:type`, if it has
    * one, must say which (whatever its prefix). Display names do not matter.
    */
  private def parse(body: Array[Byte], owner: AccountId): Either[S3Error, AskedAcl] =
    XmlReader.parse(body).left.map(_ => S3Error.MalformedACLError()).flatMap(judgeDocument(_, owner.toString))

  private def judgeDocument(root: XmlElement, owner: String): Either[S3Error, AskedAcl] =
    def holdsOnly(element: XmlElement, names: String*) = element.children.forall(c => names.contains(c.name))
    val lists = root.childrenNamed("AccessControlList")
    val elements = lists.flatMap(_.childrenNamed("Grant"))
    val wellFormed = root.name == "AccessControlPolicy" && lists.size == 1 &&
      holdsOnly(root, "Owner", "AccessControlList") &&
      holdsOnly(lists.head, "Grant") &&
      elements.forall(holdsOnly(_, "Grantee", "Permission"))
    if !wellFormed then
      Left(S3Error.MalformedACLError())
    else
      val grants = elements.map(grantOf(_, owner))
      val otherOwner = texts(root.childrenNamed("Owner"), "ID").find(_ != owner).map(id => s"the Owner $id")
      val ownerGrants = grants.count(_ == Grant.Owners)
      val groups = grants.collect { case Grant.Public(acl) => acl }
      val unserved = otherOwner
        .orElse(grants.collectFirst { case Grant.Other(what) => what })
        .orElse(Option.when(ownerGrants != 1)("an ACL without just one grant of FULL_CONTROL to the owner"))
        .orElse(Option.when(groups.size > 1)("an ACL with more than one grant to a group"))
      // Whatever else it says, a grant to a public group is what BlockPublicAcls refuses
      val public = texts(elements.flatMap(_.childrenNamed("Grantee")), "URI")
        .exists(uri => uri == AllUsers || uri == AuthenticatedUsers)
      Right(unserved match
        case Some(what) => AskedAcl.Unserved(what, public)
        case None => AskedAcl.Served(ObjectAcl(groups.headOption.getOrElse(CannedAcl.Private))))

  private def texts(of: Vector[XmlElement], name: String): Vector[String] =
    of.flatMap(_.childrenNamed(name)).map(_.text.trim)

  private def grantOf(grant: XmlElement, owner: String): Grant =
    val grantees = grant.childrenNamed("Grantee")
    val permissions = grant.childrenNamed("Permission").map(_.text.trim)
    val ids = texts(grantees, "ID")
    val uris = texts(grantees, "URI")
    val email = grantees.exists(_.child("EmailAddress").isDefined)
    def typed(name: String) = grantees.flatMap(_.xsiType).forall(_.trim.split(":", 2).last == name)
    val single = grantees.size == 1 && !email
    val isOwner = single && uris.isEmpty && ids == Vector(owner) && typed(CanonicalUser)
    val group = Option.when(single && ids.isEmpty && uris.size == 1 && typed(Group))(uris.head).flatMap:
      case AllUsers => Some(CannedAcl.PublicRead)
      case AuthenticatedUsers => Some(CannedAcl.AuthenticatedRead)
      case _ => None
    group match
      case Some(acl) if permissions == Vector(Read) => Grant.Public(acl)
      case _ if isOwner && permissions == Vector(FullControl) => Grant.Owners
      case _ =>
        Grant.Other(s"a grant of ${permissions.mkString(", ")} to ${(uris ++ ids).mkString(", ")}")
