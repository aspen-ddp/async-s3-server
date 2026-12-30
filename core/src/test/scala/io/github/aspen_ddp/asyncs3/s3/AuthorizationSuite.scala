package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Anonymous, Requester}
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, CannedAcl, KeyPattern, LegalHold, ObjectAcl, ObjectLock,
  ObjectOwnership, ObjectRetention, ObjectTags, Permission, PublicAccessBlock, PublicRules, RetentionMode,
  WritePrecondition}
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

class AuthorizationSuite extends AnyFunSuite:
  import S3Action.*

  private val Owner = AccountId.hashOf("owner")
  private val Reader = AccountId.hashOf("reader")
  private val Writer = AccountId.hashOf("writer")
  private val Both = AccountId.hashOf("both")
  private val Stranger = AccountId.hashOf("stranger")

  private val Access = BucketAccess(Owner, Map(
    Reader -> Set(Permission.Read),
    Writer -> Set(Permission.Write),
    Both -> Set(Permission.Read, Permission.Write)))

  /** Each action's name, and whether it is allowed to an account with read, with write, and with both. */
  private val Table: Seq[(S3Action, String, Boolean, Boolean, Boolean)] = Seq(
    (GetObject, "s3:GetObject", true, false, true),
    (GetObjectTagging, "s3:GetObjectTagging", true, false, true),
    (PutObjectTagging, "s3:PutObjectTagging", false, true, true),
    (DeleteObjectTagging, "s3:DeleteObjectTagging", false, true, true),
    (GetObjectAttributes, "s3:GetObjectAttributes", true, false, true),
    (ListBucket, "s3:ListBucket", true, false, true),
    (ListBucketMultipartUploads, "s3:ListBucketMultipartUploads", true, true, true),
    (ListMultipartUploadParts, "s3:ListMultipartUploadParts", false, true, true),
    (PutObject, "s3:PutObject", false, true, true),
    (AbortMultipartUpload, "s3:AbortMultipartUpload", false, true, true),
    (DeleteObject, "s3:DeleteObject", false, true, true),
    (GetBucketLocation, "s3:GetBucketLocation", true, true, true),
    (GetBucketVersioning, "s3:GetBucketVersioning", true, true, true),
    (DeleteBucket, "s3:DeleteBucket", false, false, false),
    (GetBucketAcl, "s3:GetBucketAcl", false, false, false),
    (PutBucketAcl, "s3:PutBucketAcl", false, false, false),
    (GetObjectAcl, "s3:GetObjectAcl", false, false, false),
    (PutObjectAcl, "s3:PutObjectAcl", false, false, false),
    (GetBucketCORS, "s3:GetBucketCORS", false, false, false),
    (PutBucketCORS, "s3:PutBucketCORS", false, false, false),
    (GetLifecycleConfiguration, "s3:GetLifecycleConfiguration", false, false, false),
    (PutLifecycleConfiguration, "s3:PutLifecycleConfiguration", false, false, false),
    (GetBucketPolicy, "s3:GetBucketPolicy", false, false, false),
    (PutBucketPolicy, "s3:PutBucketPolicy", false, false, false),
    (DeleteBucketPolicy, "s3:DeleteBucketPolicy", false, false, false),
    (GetBucketPolicyStatus, "s3:GetBucketPolicyStatus", false, false, false),
    (GetBucketPublicAccessBlock, "s3:GetBucketPublicAccessBlock", false, false, false),
    (PutBucketPublicAccessBlock, "s3:PutBucketPublicAccessBlock", false, false, false),
    (GetBucketOwnershipControls, "s3:GetBucketOwnershipControls", false, false, false),
    (PutBucketOwnershipControls, "s3:PutBucketOwnershipControls", false, false, false),
    (PutBucketVersioning, "s3:PutBucketVersioning", false, false, false),
    (ListBucketVersions, "s3:ListBucketVersions", true, false, true),
    (GetObjectVersion, "s3:GetObjectVersion", true, false, true),
    (GetObjectVersionTagging, "s3:GetObjectVersionTagging", true, false, true),
    (GetObjectVersionAttributes, "s3:GetObjectVersionAttributes", true, false, true),
    (PutObjectVersionTagging, "s3:PutObjectVersionTagging", false, true, true),
    (DeleteObjectVersionTagging, "s3:DeleteObjectVersionTagging", false, true, true),
    (DeleteObjectVersion, "s3:DeleteObjectVersion", false, false, false),
    (GetObjectVersionAcl, "s3:GetObjectVersionAcl", false, false, false),
    (PutObjectVersionAcl, "s3:PutObjectVersionAcl", false, false, false),
    (PutObjectRetention, "s3:PutObjectRetention", false, true, true),
    (PutObjectLegalHold, "s3:PutObjectLegalHold", false, true, true),
    (LiftObjectLegalHold, "s3:PutObjectLegalHold", false, false, false),
    (BypassGovernanceRetention, "s3:BypassGovernanceRetention", false, false, false),
    (GetObjectRetention, "s3:GetObjectRetention", true, false, true),
    (GetObjectLegalHold, "s3:GetObjectLegalHold", true, false, true),
    (GetBucketObjectLockConfiguration, "s3:GetBucketObjectLockConfiguration", true, true, true),
    (PutBucketObjectLockConfiguration, "s3:PutBucketObjectLockConfiguration", false, false, false),
    (CreateBucket, "s3:CreateBucket", true, true, true),
    (ListAllMyBuckets, "s3:ListAllMyBuckets", true, true, true))

  /** The actions that need no rights in a bucket. */
  private val EveryAccount = Set(CreateBucket, ListAllMyBuckets)

  test("the table names every action once"):
    assert(Table.map(_._1).toSet == S3Action.values.toSet && Table.size == S3Action.values.length)
    for (action, name, _, _, _) <- Table do assert(action.name == name)

  test("the owner may do everything, whatever the grants"):
    for action <- S3Action.values do
      assert(Authorization.allows(Owner, action, Access), action)
      assert(Authorization.allows(Owner, action, BucketAccess(Owner)), action)
      assert(Authorization.allows(Owner, action, BucketAccess(Owner, Map(Owner -> Set.empty))), action)

  test("a stranger may do nothing in the bucket, nor may an account whose grant is empty"):
    val emptied = BucketAccess(Owner, Map(Stranger -> Set.empty))
    for action <- S3Action.values; access <- Seq(Access, emptied) do
      assert(Authorization.allows(Stranger, action, access) == EveryAccount(action), action)

  test("each grant allows its actions of the table, and no others"):
    for (action, _, read, write, both) <- Table do
      assert(Authorization.allows(Reader, action, Access) == read, action)
      assert(Authorization.allows(Writer, action, Access) == write, action)
      assert(Authorization.allows(Both, action, Access) == both, action)

  private val Locking = Seq(PutObjectRetention, PutObjectLegalHold, LiftObjectLegalHold, BypassGovernanceRetention,
    GetObjectRetention, GetObjectLegalHold, GetBucketObjectLockConfiguration, PutBucketObjectLockConfiguration)

  test("neither a policy nor a public ACL gives any action of Object Lock"):
    val access = Access.copy(publicRules = AllRules, acl = CannedAcl.PublicRead,
      ownership = Some(ObjectOwnership.ObjectWriter), objectLock = true)
    for action <- Locking do
      for requester <- Seq[Requester](Anonymous, Stranger) do
        assert(!Authorization.allows(requester, action, access, key = Some("k"), prefix = Some("")),
          (requester, action))

  private def authorize(account: AccountId, expectedOwners: Seq[String] = Nil): Either[S3Error, Unit] =
    Authorization.authorize(account, GetObject, "bucket", Some("key"), expectedOwners)(Access)

  test("authorize refuses with AccessDenied what is not allowed"):
    assert(authorize(Owner) == Right(()) && authorize(Reader) == Right(()))
    assert(authorize(Stranger) == Left(S3Error.AccessDenied()))
    assert(authorize(Writer) == Left(S3Error.AccessDenied()))

  test("a write asks for the right to set tags only if it sends any"):
    val tags = ObjectTags.stored(Seq("a" -> "1"))
    assert(Authorization.writing(None, None, ObjectTags.Empty, ObjectLock.None) == Seq(PutObject))
    assert(Authorization.writing(None, None, tags, ObjectLock.None) == Seq(PutObject, PutObjectTagging))
    val asked = Some(AskedAcl.Served(ObjectAcl(CannedAcl.PublicRead)))
    assert(Authorization.writing(Some(WritePrecondition.IfMatch("*")), asked, tags, ObjectLock.None).toSet ==
      Set(PutObject, GetObject, PutObjectAcl, PutObjectTagging))

  test("a write asks for the right to each part of the lock it names, a hold OFF being one"):
    val retention = Some(ObjectRetention(RetentionMode.Governance, Instant.parse("2030-01-01T00:00:00Z")))
    def asks(lock: ObjectLock) = Authorization.writing(None, None, ObjectTags.Empty, lock)
    assert(asks(ObjectLock(retention)) == Seq(PutObject, PutObjectRetention))
    for hold <- LegalHold.values do
      assert(asks(ObjectLock(hold = Some(hold))) == Seq(PutObject, PutObjectLegalHold), hold)
      assert(asks(ObjectLock(retention, Some(hold))) == Seq(PutObject, PutObjectRetention, PutObjectLegalHold), hold)

  test("an expected owner other than the bucket's refuses even the owner; the right one gives no rights"):
    val id = Owner.toString
    assert(authorize(Owner, Seq(id)) == Right(()) && authorize(Reader, Seq(id)) == Right(()))
    assert(authorize(Stranger, Seq(id)) == Left(S3Error.AccessDenied()))
    for wrong <- Seq(Stranger.toString, "", "123456789012", id.toUpperCase, id.dropRight(1), id + "0") do
      assert(authorize(Owner, Seq(wrong)) == Left(S3Error.AccessDenied()), wrong)

  /** Rules that give a part of each action they can give. */
  private val Rules = PublicRules(
    read = Vector(KeyPattern("p/", prefix = true), KeyPattern("one", prefix = false)),
    listPrefixes = Vector(KeyPattern("p/", prefix = true)),
    location = true)

  /** Rules that give all they can. */
  private val AllRules =
    val all = Vector(KeyPattern("", prefix = true))
    PublicRules(read = all, listAll = true, location = true, readTags = all, readAttributes = all)

  /** What rules can give. */
  private val Public = Set(GetObject, GetObjectTagging, GetObjectAttributes, ListBucket, GetBucketLocation)

  test("everyone has what the rules give"):
    val access = Access.copy(publicRules = Rules)
    for requester <- Seq[Requester](Anonymous, Stranger, Writer) do
      def reads(key: Option[String]) = Authorization.allows(requester, GetObject, access, key = key)
      def lists(prefix: Option[String]) = Authorization.allows(requester, ListBucket, access, prefix = prefix)
      for key <- Seq("p/x", "p/", "one") do assert(reads(Some(key)), (requester, key))
      for key <- Seq(Some("two"), Some("on"), Some("one/x"), Some("p"), None) do assert(!reads(key), (requester, key))
      for prefix <- Seq("p/", "p/2026") do assert(lists(Some(prefix)), (requester, prefix))
      for prefix <- Seq(Some("p"), Some(""), None) do assert(!lists(prefix), (requester, prefix))
      assert(Authorization.allows(requester, GetBucketLocation, access), requester)

  test("rules give no other action, whatever they say"):
    val access = Access.copy(publicRules = AllRules)
    for action <- S3Action.values do
      def allowed(requester: Requester) =
        Authorization.allows(requester, action, access, key = Some("p/x"), prefix = Some("p/"))
      assert(allowed(Anonymous) == Public(action), action)
      assert(allowed(Stranger) == (Public(action) || EveryAccount(action)), action)
      assert(allowed(Writer) == (Public(action) || Authorization.allows(Writer, action, Access)), action)

  test("without rules an anonymous requester may do nothing"):
    for action <- S3Action.values do
      assert(!Authorization.allows(Anonymous, action, Access, key = Some("k"), prefix = Some("")), action)

  test("each kind of rule gives its own action only"):
    for (rules, action) <- Seq(
        PublicRules(read = AllRules.read) -> GetObject,
        PublicRules(listAll = true) -> ListBucket,
        PublicRules(listPrefixes = AllRules.read) -> ListBucket,
        PublicRules(location = true) -> GetBucketLocation,
        PublicRules(readTags = AllRules.read) -> GetObjectTagging,
        PublicRules(readAttributes = AllRules.read) -> GetObjectAttributes) do
      val allowed = S3Action.values.filter(
        Authorization.allows(Anonymous, _, Access.copy(publicRules = rules), key = Some("k"), prefix = Some("")))
      assert(allowed.toSeq == Seq(action), rules)

  test("rules of tags and of attributes give those of the keys that match"):
    val patterns = Vector(KeyPattern("p/", prefix = true), KeyPattern("one", prefix = false))
    for (rules, action) <- Seq(PublicRules(readTags = patterns) -> GetObjectTagging,
        PublicRules(readAttributes = patterns) -> GetObjectAttributes) do
      def allowed(key: Option[String]) =
        Authorization.allows(Anonymous, action, Access.copy(publicRules = rules), key = key)
      for key <- Seq("p/x", "p/", "one") do assert(allowed(Some(key)), (action, key))
      for key <- Seq(Some("two"), Some("one/x"), Some("p"), None) do assert(!allowed(key), (action, key))

  test("listAll allows any prefix, and none"):
    val access = Access.copy(publicRules = PublicRules(listAll = true))
    for prefix <- Seq(None, Some(""), Some("p/")) do
      assert(Authorization.allows(Anonymous, ListBucket, access, prefix = prefix), prefix)

  test("a pattern of every prefix allows the empty one, and not a request without any"):
    val access = Access.copy(publicRules = PublicRules(listPrefixes = Vector(KeyPattern("", prefix = true))))
    assert(Authorization.allows(Anonymous, ListBucket, access, prefix = Some("")))
    assert(!Authorization.allows(Anonymous, ListBucket, access, prefix = None))

  test("restrictPublicBuckets suspends the rules and no grant"):
    val restricted = Access.copy(publicRules = AllRules,
      block = Some(PublicAccessBlock(restrictPublicBuckets = true)))
    for action <- S3Action.values do
      def allowed(requester: Requester) =
        Authorization.allows(requester, action, restricted, key = Some("k"), prefix = Some(""))
      assert(!allowed(Anonymous), action)
      assert(allowed(Stranger) == EveryAccount(action), action)
      assert(allowed(Reader) == Authorization.allows(Reader, action, Access), action)
      assert(allowed(Owner), action)

  test("no other setting of the block suspends the rules"):
    for block <- OtherSettings; action <- Public do
      val access = Access.copy(publicRules = AllRules, block = Some(block))
      assert(Authorization.allows(Anonymous, action, access, key = Some("k")), (block, action))

  /** Each setting but `restrictPublicBuckets`, alone. */
  private def OtherSettings = Seq(PublicAccessBlock(blockPublicAcls = true), PublicAccessBlock(ignorePublicAcls = true),
    PublicAccessBlock(blockPublicPolicy = true))

  test("takesPolicy refuses a policy where blockPublicPolicy is on, naming it"):
    for block <- Seq(PublicAccessBlock.All, PublicAccessBlock(blockPublicPolicy = true)) do
      Authorization.takesPolicy(Access.copy(block = Some(block))) match
        case Left(S3Error.AccessDenied(message)) => assert(message.contains("BlockPublicPolicy"), block)
        case other => fail(s"$block: $other")
    for block <- Seq(None, Some(PublicAccessBlock()), Some(PublicAccessBlock(blockPublicAcls = true)),
        Some(PublicAccessBlock(ignorePublicAcls = true)), Some(PublicAccessBlock(restrictPublicBuckets = true))) do
      assert(Authorization.takesPolicy(Access.copy(block = block)) == Right(()), block)

  test("an expected owner counts for everyone"):
    val access = Access.copy(publicRules = AllRules)
    def judged(owners: String*) = Authorization.authorize(Anonymous, GetObject, "bucket", Some("k"), owners)(access)
    assert(judged() == Right(()) && judged(Owner.toString) == Right(()))
    assert(judged(Stranger.toString) == Left(S3Error.AccessDenied()))

  test("authorize judges the key and the prefix it was given"):
    val access = Access.copy(publicRules = Rules)
    def read(key: Option[String]) = Authorization.authorize(Anonymous, GetObject, "bucket", key)(access)
    def list(prefix: Option[String]) =
      Authorization.authorize(Anonymous, ListBucket, "bucket", None, prefix = prefix)(access)
    assert(read(Some("p/x")) == Right(()) && list(Some("p/")) == Right(()))
    assert(Seq(read(Some("two")), read(None), list(Some("")), list(None)).forall(_ == Left(S3Error.AccessDenied())))

  /** Every ownership setting, none included; ACLs are on in all but `BucketOwnerEnforced`. */
  private val Ownerships: Seq[Option[ObjectOwnership]] = None +: ObjectOwnership.values.toSeq.map(Some(_))
  private val Requesters: Seq[Requester] = Seq(Owner, Reader, Writer, Stranger, Anonymous)

  /** The blocks that leave ACLs' effect alone, and those that end it. */
  private val NotIgnoring: Seq[Option[PublicAccessBlock]] = Seq(None, Some(PublicAccessBlock()),
    Some(PublicAccessBlock(blockPublicAcls = true, blockPublicPolicy = true, restrictPublicBuckets = true)))
  private val Ignoring: Seq[Option[PublicAccessBlock]] =
    Seq(Some(PublicAccessBlock(ignorePublicAcls = true)), Some(PublicAccessBlock.All))

  private def on(ownership: Option[ObjectOwnership]) = !ownership.contains(ObjectOwnership.BucketOwnerEnforced)

  test("a bucket's access is by default without ACLs, and private"):
    val access = BucketAccess(Owner)
    assert(access.acl == CannedAcl.Private)
    assert(access.ownership.contains(ObjectOwnership.BucketOwnerEnforced) && !access.aclsEnabled)
    for ownership <- Ownerships do
      assert(access.copy(ownership = ownership).aclsEnabled == on(ownership), ownership)

  test("a bucket's ACL gives the listing, while ACLs are on and not ignored, and no other action"):
    for requester <- Requesters; ownership <- Ownerships; acl <- CannedAcl.values;
        block <- NotIgnoring ++ Ignoring do
      val access = Access.copy(acl = acl, ownership = ownership, block = block)
      val byAcl = on(ownership) && !Ignoring.contains(block) && (acl match
        case CannedAcl.PublicRead => true
        case CannedAcl.AuthenticatedRead => requester != Anonymous
        case CannedAcl.Private => false)
      for action <- S3Action.values do
        val without = Authorization.allows(requester, action, Access.copy(block = block), Some("k"), Some(""))
        val expected = without || (action == ListBucket && byAcl)
        assert(Authorization.allows(requester, action, access, Some("k"), Some("")) == expected,
          (requester, ownership, acl, block, action))
      assert(Authorization.allows(requester, ListBucket, access) ==
        (Authorization.allows(requester, ListBucket, Access) || byAcl), (requester, ownership, acl, block))

  test("a read is judged by the object's ACL exactly when nothing else allows it, ACLs on and not ignored"):
    for requester <- Requesters; ownership <- Ownerships; acl <- CannedAcl.values;
        block <- NotIgnoring ++ Ignoring; rules <- Seq(PublicRules.None, Rules); key <- Seq("p/x", "two") do
      val access = Access.copy(publicRules = rules, acl = acl, ownership = ownership, block = block)
      val expected =
        if Authorization.allows(requester, GetObject, access, key = Some(key)) then ReadAccess.Allowed
        else if on(ownership) && !Ignoring.contains(block) then ReadAccess.ByObjectAcl
        else ReadAccess.Refused
      assert(Authorization.reading(requester, access, key) == expected, (requester, access, key))

  test("reading allows by ownership, grant and policy before it looks at ACLs"):
    val access = Access.copy(publicRules = Rules, ownership = Some(ObjectOwnership.ObjectWriter))
    assert(Authorization.reading(Owner, access, "two") == ReadAccess.Allowed)
    assert(Authorization.reading(Reader, access, "two") == ReadAccess.Allowed)
    assert(Authorization.reading(Anonymous, access, "p/x") == ReadAccess.Allowed)
    assert(Authorization.reading(Anonymous, access, "two") == ReadAccess.ByObjectAcl)
    assert(Authorization.reading(Writer, access, "two") == ReadAccess.ByObjectAcl)
    // restrictPublicBuckets suspends the rules, and no ACL
    val restricted = access.copy(block = Some(PublicAccessBlock(restrictPublicBuckets = true)))
    assert(Authorization.reading(Anonymous, restricted, "p/x") == ReadAccess.ByObjectAcl)

  test("where the object's ACL decides, no action is allowed without it"):
    val access = Access.copy(acl = CannedAcl.Private, ownership = None)
    for requester <- Seq[Requester](Anonymous, Stranger, Writer) do
      assert(Authorization.reading(requester, access, "k") == ReadAccess.ByObjectAcl, requester)
      assert(!Authorization.allows(requester, GetObject, access, key = Some("k")), requester)
      for action <- S3Action.values do
        assert(Authorization.allows(requester, action, access, key = Some("k")) ==
          Authorization.allows(requester, action, Access, key = Some("k")), (requester, action))

  test("an object's ACL lets everyone or every account read, while ACLs are on and not ignored"):
    for requester <- Requesters; ownership <- Ownerships; acl <- CannedAcl.values;
        block <- NotIgnoring ++ Ignoring do
      val access = Access.copy(ownership = ownership, block = block)
      val expected = on(ownership) && !Ignoring.contains(block) && (acl match
        case CannedAcl.PublicRead => true
        case CannedAcl.AuthenticatedRead => requester != Anonymous
        case CannedAcl.Private => false)
      for full <- Seq(false, true) do
        assert(Authorization.objectAclAllows(requester, access, ObjectAcl(acl, full)) == expected,
          (requester, ownership, acl, block))

  private val AclsOn = BucketAccess(Owner, ownership = Some(ObjectOwnership.ObjectWriter))
  private val BlockedAcls = Some(PublicAccessBlock(blockPublicAcls = true))
  private val PublicAcls = Seq(CannedAcl.PublicRead, CannedAcl.AuthenticatedRead)

  private def served(acl: CannedAcl) = AskedAcl.Served(ObjectAcl(acl))
  private val ReadWrite = AskedAcl.Unserved("x-amz-acl: public-read-write", public = true)
  private val Other = AskedAcl.Unserved("x-amz-grant-read", public = false)
  private val FullControlAsked = AskedAcl.Served(ObjectAcl(bucketOwnerFullControl = true))

  private def assertBlocked(result: Either[S3Error, Unit], clue: Any): Unit = result match
    case Left(S3Error.AccessDenied(message)) => assert(message.contains("BlockPublicAcls"), clue)
    case other => fail(s"$clue: $other")

  test("takesAsked, with ACLs off, takes private alone, whatever the block says"):
    val notSupported = Left(S3Error.AccessControlListNotSupported())
    for block <- NotIgnoring ++ Ignoring do
      val access = BucketAccess(Owner, block = block)
      for onObject <- Seq(false, true) do
        assert(Authorization.takesAsked(access, served(CannedAcl.Private), onObject) == Right(()), block)
        for asked <- PublicAcls.map(served) :+ ReadWrite :+ Other do
          assert(Authorization.takesAsked(access, asked, onObject) == notSupported, (block, asked))
      assert(Authorization.takesAsked(access, FullControlAsked, onObject = true) == Right(()), block)
      assert(Authorization.takesAsked(access, FullControlAsked, onObject = false) == notSupported, block)

  test("takesAsked, with ACLs on, refuses public ACLs under BlockPublicAcls, before what is not served"):
    for block <- Seq(BlockedAcls, Some(PublicAccessBlock.All)); onObject <- Seq(false, true) do
      val access = AclsOn.copy(block = block)
      for asked <- PublicAcls.map(served) :+ ReadWrite do
        assertBlocked(Authorization.takesAsked(access, asked, onObject), (block, asked))
      assert(Authorization.takesAsked(access, served(CannedAcl.Private), onObject) == Right(()))
      assert(Authorization.takesAsked(access, Other, onObject) ==
        Left(S3Error.NotImplemented("x-amz-grant-read is not implemented")))

  test("takesAsked, with ACLs on and no BlockPublicAcls, takes what is served"):
    for block <- Seq(None, Some(PublicAccessBlock(ignorePublicAcls = true)),
        Some(PublicAccessBlock(blockPublicPolicy = true, restrictPublicBuckets = true)));
        onObject <- Seq(false, true) do
      val access = AclsOn.copy(block = block)
      for acl <- CannedAcl.values do
        assert(Authorization.takesAsked(access, served(acl), onObject) == Right(()), (block, acl))
      assert(Authorization.takesAsked(access, ReadWrite, onObject) ==
        Left(S3Error.NotImplemented("x-amz-acl: public-read-write is not implemented")))
    assert(Authorization.takesAsked(AclsOn, FullControlAsked, onObject = true) == Right(()))

  test("a public ACL sent with a grant header is refused as public: by ACLs off, then the block, then as not served"):
    for acl <- Seq("public-read", "authenticated-read", "public-read-write"); onObject <- Seq(false, true) do
      val headers = Headers("x-amz-acl" -> acl, "x-amz-grant-read" -> "id=1")
      val asked = AclHeaders.parse(headers, onObject).toOption.flatten.get
      assert(Authorization.takesAsked(BucketAccess(Owner, block = BlockedAcls), asked, onObject) ==
        Left(S3Error.AccessControlListNotSupported()), acl)
      assertBlocked(Authorization.takesAsked(AclsOn.copy(block = BlockedAcls), asked, onObject), (acl, onObject))
      Authorization.takesAsked(AclsOn, asked, onObject) match
        case Left(_: S3Error.NotImplemented) =>
        case other => fail(s"$acl: $other")

  test("takesAcl takes private on any access, and a public ACL only with ACLs on and unblocked"):
    for ownership <- Ownerships; block <- NotIgnoring ++ Ignoring do
      val access = BucketAccess(Owner, ownership = ownership, block = block)
      assert(Authorization.takesAcl(access, CannedAcl.Private) == Right(()), access)
      for acl <- PublicAcls do
        val result = Authorization.takesAcl(access, acl)
        if !on(ownership) then assert(result == Left(S3Error.AccessControlListNotSupported()), access)
        else if block.exists(_.blockPublicAcls) then assertBlocked(result, access)
        else assert(result == Right(()), access)

  test("takesOwnership refuses BucketOwnerEnforced while the bucket's ACL is not private"):
    for current <- Ownerships; acl <- CannedAcl.values; ownership <- ObjectOwnership.values do
      val access = BucketAccess(Owner, acl = acl, ownership = current)
      val refused = ownership == ObjectOwnership.BucketOwnerEnforced && acl != CannedAcl.Private
      val expected = Either.cond(!refused, (), S3Error.InvalidBucketAclWithObjectOwnership())
      assert(Authorization.takesOwnership(access, ownership) == expected, (current, acl, ownership))

  test("the owner shown for an object follows the ownership setting"):
    def shown(ownership: Option[ObjectOwnership], full: Boolean) =
      Authorization.shownOwner(BucketAccess(Owner, ownership = ownership), Writer,
        ObjectAcl(bucketOwnerFullControl = full))
    for full <- Seq(false, true) do
      assert(shown(Some(ObjectOwnership.BucketOwnerEnforced), full) == Owner)
      assert(shown(Some(ObjectOwnership.ObjectWriter), full) == Writer)
      assert(shown(None, full) == Writer)
    assert(shown(Some(ObjectOwnership.BucketOwnerPreferred), full = true) == Owner)
    assert(shown(Some(ObjectOwnership.BucketOwnerPreferred), full = false) == Writer)

  test("a policy that lets everyone read every object does not cover versions"):
    val access = Access.copy(publicRules = AllRules)
    for requester <- Seq[Requester](Anonymous, Stranger); action <- Seq(GetObjectVersion, GetObjectVersionTagging,
        GetObjectVersionAttributes, ListBucketVersions) do
      assert(!Authorization.allows(requester, action, access, key = Some("k"), prefix = Some("")), (requester, action))

  test("a request that names a version asks for the action's counterpart"):
    val counterparts = Map(GetObject -> GetObjectVersion, GetObjectTagging -> GetObjectVersionTagging,
      GetObjectAttributes -> GetObjectVersionAttributes, PutObjectTagging -> PutObjectVersionTagging,
      DeleteObjectTagging -> DeleteObjectVersionTagging, DeleteObject -> DeleteObjectVersion,
      GetObjectAcl -> GetObjectVersionAcl, PutObjectAcl -> PutObjectVersionAcl)
    for action <- S3Action.values do
      assert(Authorization.ofVersion(action, None) == action, action)
      assert(Authorization.ofVersion(action, Some("null")) == counterparts.getOrElse(action, action), action)

  test("reading a version needs GetObjectVersion, and may be left to its ACL while ACLs are on"):
    val on = Access.copy(publicRules = AllRules, ownership = Some(ObjectOwnership.ObjectWriter))
    val off = Access.copy(publicRules = AllRules)
    for requester <- Seq[Requester](Anonymous, Stranger, Writer) do
      assert(Authorization.reading(requester, on, "k", versioned = true) == ReadAccess.ByObjectAcl, requester)
      assert(Authorization.reading(requester, off, "k", versioned = true) == ReadAccess.Refused, requester)
    for requester <- Seq[Requester](Owner, Reader) do
      assert(Authorization.reading(requester, off, "k", versioned = true) == ReadAccess.Allowed, requester)
