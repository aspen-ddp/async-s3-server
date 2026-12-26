package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Anonymous, Requester}
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, KeyPattern, Permission, PublicAccessBlock, PublicRules}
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
    (GetBucketPolicy, "s3:GetBucketPolicy", false, false, false),
    (PutBucketPolicy, "s3:PutBucketPolicy", false, false, false),
    (DeleteBucketPolicy, "s3:DeleteBucketPolicy", false, false, false),
    (GetBucketPolicyStatus, "s3:GetBucketPolicyStatus", false, false, false),
    (GetBucketPublicAccessBlock, "s3:GetBucketPublicAccessBlock", false, false, false),
    (PutBucketPublicAccessBlock, "s3:PutBucketPublicAccessBlock", false, false, false),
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

  private def authorize(account: AccountId, expectedOwners: Seq[String] = Nil): Either[S3Error, Unit] =
    Authorization.authorize(account, GetObject, "bucket", Some("key"), expectedOwners)(Access)

  test("authorize refuses with AccessDenied what is not allowed"):
    assert(authorize(Owner) == Right(()) && authorize(Reader) == Right(()))
    assert(authorize(Stranger) == Left(S3Error.AccessDenied()))
    assert(authorize(Writer) == Left(S3Error.AccessDenied()))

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
  private val AllRules = PublicRules(read = Vector(KeyPattern("", prefix = true)), listAll = true, location = true)

  /** What rules can give. */
  private val Public = Set(GetObject, ListBucket, GetBucketLocation)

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
        PublicRules(location = true) -> GetBucketLocation) do
      val allowed = S3Action.values.filter(
        Authorization.allows(Anonymous, _, Access.copy(publicRules = rules), key = Some("k"), prefix = Some("")))
      assert(allowed.toSeq == Seq(action), rules)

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
