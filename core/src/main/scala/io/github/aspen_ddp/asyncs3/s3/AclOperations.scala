package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, CannedAcl, HeadBucketRequest, HeadObjectRequest, ObjectAcl,
  PutBucketAclRequest, PutObjectAclRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}
import scala.concurrent.{ExecutionContext, Future}

/** GetBucketAcl, PutBucketAcl, GetObjectAcl and PutObjectAcl, for the bucket's owner alone. An ACL is its resource's
  * owner (an object's as `Authorization.shownOwner` has it) with `FULL_CONTROL`, and for a public one a group's `READ`.
  * It may be set to `private`, `public-read` or `authenticated-read`.
  */
final class AclOperations(backend: StorageBackend)(using ExecutionContext):
  import AclOperations.*

  /** While ACLs are off the answer is the owner alone; `IgnorePublicAcls` does not change it. */
  def getBucketAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val seen = SeenAccess(Authorization.ofRequest(request, context, S3Action.GetBucketAcl))
    backend.headBucket(HeadBucketRequest(seen.authorize, bucketOf(request))).map: info =>
      val access = seen.last
      describe(info.owner, access, access.acl)

  def getObjectAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = objectOf(request)
    val versionId = ObjectOperations.versionIdOf(request)
    val action = Authorization.ofVersion(S3Action.GetObjectAcl, versionId)
    val seen = SeenAccess(Authorization.ofRequest(request, context, action))
    val head = HeadObjectRequest(seen.authorize, bucket, key, versionId)
    ObjectOperations.unnamed(request)(backend.headObject(head)).map: info =>
      val access = seen.last
      val response = describe(Authorization.shownOwner(access, info.owner, info.acl), access, info.acl.canned)
      versioned(response, info.versionId)

  /** The headers are checked first. Then the bucket is, with the requester's right and with what a header asks for;
    * then the body is read. The backend judges both again as it takes the ACL.
    */
  def putBucketAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    AclHeaders.parse(request.http.headers, onObject = false) match
      case Left(error) => Future.failed(error)
      case Right(header) =>
        val rights = Authorization.ofRequest(request, context, S3Action.PutBucketAcl)
        val seen = SeenAccess(Authorization.alsoTaking(rights, header, onObject = false))
        for
          info <- backend.headBucket(HeadBucketRequest(seen.authorize, name))
          acl <- askedAcl(request, context, header, info.owner, seen.last, onObject = false)
          _ <- backend.putBucketAcl(PutBucketAclRequest(rights, name, acl))
        yield HttpResponse(200)

  /** As for a bucket: the headers are checked first, then the object is read, with the requester's right and with what
    * a header asks for, then the body. The backend's change is checked for both again.
    */
  def putObjectAcl(request: S3Request, context: RequestContext): Future[HttpResponse] =
    AclHeaders.parse(request.http.headers, onObject = true) match
      case Left(error) => Future.failed(error)
      case Right(header) =>
        val (bucket, key) = objectOf(request)
        val versionId = ObjectOperations.versionIdOf(request)
        val action = Authorization.ofVersion(S3Action.PutObjectAcl, versionId)
        val rights = Authorization.ofRequest(request, context, action)
        val seen = SeenAccess(Authorization.alsoTaking(rights, header, onObject = true))
        val head = HeadObjectRequest(seen.authorize, bucket, key, versionId)
        for
          info <- ObjectOperations.unnamed(request)(backend.headObject(head))
          owner = Authorization.shownOwner(seen.last, info.owner, info.acl)
          acl <- askedAcl(request, context, header, owner, seen.last, onObject = true)
          // A PUT of the ACL does not change whether the object was written with bucket-owner-full-control.
          taking = Authorization.alsoTaking(rights, Some(AskedAcl.Served(ObjectAcl(acl))), onObject = true)
          change = PutObjectAclRequest(taking, bucket, key, acl, versionId)
          changed <- ObjectOperations.unnamed(request)(backend.putObjectAcl(change))
        yield versioned(HttpResponse(200), changed)

  private def versioned(response: HttpResponse, versionId: Option[String]): HttpResponse =
    response.copy(headers = Headers(response.headers.entries ++ ObjectHeaders.versionHeader(versionId)))

  /** The ACL that a PUT asks for: by `header`, already judged on `access`, or else by its body, which is judged here,
    * for a resource whose owner shown is `owner`. The body is read either way, as there may be only one of them.
    */
  private def askedAcl(request: S3Request, context: RequestContext, header: Option[AskedAcl], owner: AccountId,
    access: BucketAccess, onObject: Boolean): Future[CannedAcl] =
    SmallBody.read(request, context, MaxAclBytes, S3Error.MalformedACLError()).flatMap: body =>
      val asked = header match
        case Some(acl) => alone(body, acl)
        case None => parse(body, owner).flatMap(acl => Authorization.takesAsked(access, acl, onObject).map(_ => acl))
      asked.map(canned).fold(Future.failed, Future.successful)

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")

  private def objectOf(request: S3Request): (String, String) = request.resource match
    case Resource.Object(bucket, key) => (bucket, key)
    case other => throw IllegalArgumentException(s"not an object: $other")

  /** The document of `stored`, the ACL of something in a bucket whose access is `access`. While ACLs are off it is the
    * owner alone.
    */
  private def describe(owner: AccountId, access: BucketAccess, stored: CannedAcl): HttpResponse =
    val acl = if access.aclsEnabled then stored else CannedAcl.Private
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

  /** The most characters of one thing a body names that an error repeats. */
  private val MaxNamed = 100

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
      val otherOwner = texts(root.childrenNamed("Owner"), "ID").find(_ != owner).map(id => s"the Owner ${brief(id)}")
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
    val emails = texts(grantees, "EmailAddress")
    def typed(name: String) = grantees.flatMap(_.xsiType).forall(_.trim.split(":", 2).last == name)
    val single = grantees.size == 1 && emails.isEmpty
    val isOwner = single && uris.isEmpty && ids == Vector(owner) && typed(CanonicalUser)
    val group = Option.when(single && ids.isEmpty && uris.size == 1 && typed(Group))(uris.head).flatMap:
      case AllUsers => Some(CannedAcl.PublicRead)
      case AuthenticatedUsers => Some(CannedAcl.AuthenticatedRead)
      case _ => None
    group match
      case Some(acl) if permissions == Vector(Read) => Grant.Public(acl)
      case _ if isOwner && permissions == Vector(FullControl) => Grant.Owners
      case _ =>
        val named = (uris ++ ids ++ emails).mkString(", ")
        Grant.Other(s"a grant of ${brief(permissions.mkString(", "))} to ${brief(named)}")

  /** `text`, a client's, cut short enough for an error's message. */
  private def brief(text: String): String =
    if text.length <= MaxNamed then text else text.take(MaxNamed) + "..."
