package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Anonymous, Requester}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** What a read passes and judges; and that a backend that throws, where it should fail its Future, tells no more than
  * one that does not.
  */
class JudgedReadSuite extends AnyFunSuite with HandlerTesting:

  /** Judges a read on what `ReadOnly` gives, and then throws `error`. */
  private class Throwing(inner: InMemoryBackend, error: S3Error) extends StorageBackend:
    export inner.{getObject as _, headObject as _, *}
    def getObject(request: GetObjectRequest) = judged(request.authorize)
    def headObject(request: HeadObjectRequest) = judged(request.authorize)
    private def judged(authorize: Authorize): Nothing =
      throw authorize(JudgedBackend.ReadOnly).fold(identity, _ => error)

  private def answer(method: String, error: S3Error) =
    val handler = S3Handler(S3Config(), provider, Throwing(InMemoryBackend(clock), error), clock)
    run(handler, method, "/bucket/missing")

  test("a missing key that is thrown is hidden too"):
    val (r, body) = answer("GET", S3Error.NoSuchKey("missing"))
    assert(r.status == 403)
    assert(TestXml.child(TestXml.parse(body), "Code").contains("AccessDenied"))
    assert(answer("HEAD", S3Error.NoSuchKey("missing"))._1.status == 403)

  test("another error that is thrown stays as it is"):
    assert(answer("GET", S3Error.NoSuchBucket("bucket"))._1.status == 404)

  private val Denied = Left(S3Error.AccessDenied())
  private val Passed = Right(())

  /** A bucket of `Creds`'s: with ACLs on, with ACLs off, and with public ACLs ignored. */
  private val On = BucketAccess(Creds.account, ownership = Some(ObjectOwnership.ObjectWriter))
  private val Off = BucketAccess(Creds.account)
  private val Ignoring = On.copy(block = Some(PublicAccessBlock(ignorePublicAcls = true)))

  private def info(acl: CannedAcl): ObjectInfo =
    ObjectInfo("k", 3, "abc", clock.instant(), Creds.account, acl = ObjectAcl(acl))

  private def read(requester: Requester, expectedOwners: String*): JudgedRead =
    JudgedRead(requester, "k", expectedOwners)

  test("a read left to the object's ACL is passed, and judged once its info is found"):
    for (acl, unsigned, account) <- Seq((CannedAcl.Private, Denied, Denied), (CannedAcl.PublicRead, Passed, Passed),
        (CannedAcl.AuthenticatedRead, Denied, Passed)) do
      for (who, expected) <- Seq(Anonymous -> unsigned, Other.account -> account) do
        val judged = read(who)
        assert(judged.authorize(On) == Passed, (acl, who))
        assert(!judged.isJudged, (acl, who))
        assert(judged.found(info(acl)) == expected, (acl, who))
        assert(judged.isJudged == expected.isRight, (acl, who))

  test("a read allowed outright needs no judging, and one that ACLs cannot give is refused at once"):
    val owner = read(Creds.account)
    assert(owner.authorize(On) == Passed && owner.isJudged)
    assert(owner.found(info(CannedAcl.Private)) == Passed)
    for access <- Seq(Off, Ignoring) do
      val judged = read(Other.account)
      assert(judged.authorize(access) == Denied, access)
      assert(judged.found(info(CannedAcl.PublicRead)) == Denied && !judged.isJudged, access)

  test("each info is judged, on the access last passed, and passing another asks for another info"):
    val judged = read(Other.account)
    judged.authorize(On)
    assert(judged.found(info(CannedAcl.PublicRead)) == Passed)
    assert(judged.found(info(CannedAcl.Private)) == Denied && !judged.isJudged)
    assert(judged.found(info(CannedAcl.PublicRead)) == Passed && judged.isJudged)
    judged.authorize(On)
    assert(!judged.isJudged)
    // Granted, and then no longer
    judged.authorize(On.copy(grants = Map(Other.account -> Set(Permission.Read))))
    assert(judged.isJudged && judged.found(info(CannedAcl.Private)) == Passed)
    judged.authorize(On)
    assert(judged.found(info(CannedAcl.Private)) == Denied)

  test("a refusal after a pass takes the pass back"):
    val judged = read(Other.account)
    judged.authorize(On)
    judged.found(info(CannedAcl.PublicRead))
    assert(judged.authorize(Ignoring) == Denied)
    assert(!judged.isJudged && judged.found(info(CannedAcl.PublicRead)) == Denied)

  test("a backend that checked nothing has judged nothing"):
    val judged = read(Creds.account)
    assert(!judged.isJudged && judged.found(info(CannedAcl.PublicRead)) == Denied)

  test("another expected owner refuses a public object too"):
    for who <- Seq(Anonymous, Creds.account) do
      assert(read(who, AccountId.hashOf("else").toString).authorize(On) == Denied, who)
      assert(read(who, Creds.account.toString).authorize(On) == Passed, who)

  private val AllKeys = Vector(KeyPattern("", prefix = true))
  private val Attributes = Set(S3Action.GetObject, S3Action.GetObjectAttributes)
  private val Tags = Set(S3Action.GetObjectTagging)

  private def reading(requester: Requester, reads: Set[S3Action]): JudgedRead = JudgedRead(requester, "k", Nil, reads)

  test("only GetObject may be left to the object's ACL: a further right is needed at once"):
    val public = info(CannedAcl.PublicRead)
    val attributes = On.copy(publicRules = PublicRules(readAttributes = AllKeys))
    for who <- Seq(Anonymous, Other.account) do
      val lacking = reading(who, Attributes)
      assert(lacking.authorize(On) == Denied, who)
      assert(lacking.found(public) == Denied && !lacking.isJudged, who)
      val having = reading(who, Attributes)
      assert(having.authorize(attributes) == Passed && !having.isJudged, who)
      assert(having.found(info(CannedAcl.Private)) == Denied && !having.isJudged, who)
      assert(having.found(public) == Passed && having.isJudged, who)
      // GetObject alone is not enough either
      assert(reading(who, Attributes).authorize(On.copy(publicRules = PublicRules(read = AllKeys))) == Denied, who)
      // With ACLs off, nothing gives GetObject
      assert(reading(who, Attributes).authorize(Off.copy(publicRules = attributes.publicRules)) == Denied, who)
    val owner = reading(Creds.account, Attributes)
    assert(owner.authorize(Off) == Passed && owner.isJudged)

  test("a read without GetObject needs no info judged, and no ACL gives it"):
    val tags = PublicRules(readTags = AllKeys)
    for access <- Seq(On, Off) do
      val judged = reading(Anonymous, Tags)
      assert(judged.authorize(access.copy(publicRules = tags)) == Passed && judged.isJudged, access)
      assert(judged.found(info(CannedAcl.Private)) == Passed && judged.isJudged, access)
      val refused = reading(Anonymous, Tags)
      assert(refused.authorize(access) == Denied && !refused.isJudged, access)
      assert(refused.found(info(CannedAcl.PublicRead)) == Denied && !refused.isJudged, access)

  test("a read that names no right is refused"):
    val judged = reading(Creds.account, Set.empty)
    assert(judged.authorize(On) == Denied && !judged.isJudged && judged.found(info(CannedAcl.PublicRead)) == Denied)

  test("tags may be seen by who has the right to them on the access last passed, once the read is judged"):
    val tags = PublicRules(read = AllKeys, readTags = AllKeys)
    val judged = read(Anonymous)
    assert(!judged.maySeeTags)
    judged.authorize(On.copy(publicRules = tags))
    assert(judged.maySeeTags)
    judged.authorize(On.copy(publicRules = PublicRules(read = AllKeys)))
    assert(judged.isJudged && !judged.maySeeTags)
    judged.authorize(On.copy(publicRules = tags))
    assert(judged.maySeeTags)
    // Refused: the earlier pass no longer counts
    judged.authorize(Off)
    assert(!judged.maySeeTags)

  test("an object public by its ACL does not show its tags, unless a policy gives them"):
    val judged = read(Anonymous)
    judged.authorize(On)
    assert(judged.found(info(CannedAcl.PublicRead)) == Passed && !judged.maySeeTags)
    judged.authorize(On.copy(publicRules = PublicRules(readTags = AllKeys)))
    assert(!judged.maySeeTags, "not judged yet")
    assert(judged.found(info(CannedAcl.Private)) == Denied && !judged.maySeeTags)
    assert(judged.found(info(CannedAcl.PublicRead)) == Passed && judged.maySeeTags)

  /** What `read` answers for a backend that says the key is missing. */
  private def hidden(read: JudgedRead): S3Error =
    import scala.concurrent.ExecutionContext.Implicits.global
    intercept[S3Error](Await.result(read.hiding(Future.failed(S3Error.NoSuchKey("k"))), 5.seconds))

  test("an object found under an access taken back says nothing of the next one"):
    val judged = read(Other.account)
    judged.authorize(On)
    judged.found(info(CannedAcl.PublicRead))
    // The bucket was recreated: the key may be missing from it, which this requester may not learn
    judged.authorize(On)
    assert(hidden(judged).isInstanceOf[S3Error.AccessDenied])

  test("a missing key is told only under a held access that may list it"):
    // Nothing was checked, or the last check refused
    assert(hidden(read(Creds.account)).isInstanceOf[S3Error.AccessDenied])
    val refused = read(Other.account)
    refused.authorize(On)
    refused.authorize(Off)
    assert(hidden(refused).isInstanceOf[S3Error.AccessDenied])
    val owner = read(Creds.account)
    owner.authorize(On)
    assert(hidden(owner).isInstanceOf[S3Error.NoSuchKey])

  test("a missing key is hidden from a reader of tags or attributes too, unless they may list it"):
    val rules = PublicRules(read = AllKeys, readTags = AllKeys, readAttributes = AllKeys)
    for reads <- Seq(Tags, Attributes) do
      def answer(rules: PublicRules): S3Error =
        val judged = reading(Anonymous, reads)
        assert(judged.authorize(Off.copy(publicRules = rules)) == Passed)
        hidden(judged)
      assert(answer(rules).isInstanceOf[S3Error.AccessDenied], reads)
      assert(answer(rules.copy(listPrefixes = Vector(KeyPattern("other", prefix = true))))
        .isInstanceOf[S3Error.AccessDenied], reads)
      assert(answer(rules.copy(listPrefixes = Vector(KeyPattern("k", prefix = false))))
        .isInstanceOf[S3Error.NoSuchKey], reads)

  /** What `hiding` makes of `error`, for `Other` with `grants`, after a read was passed. */
  private def hidden(error: S3Error, versionId: Option[String], rules: PublicRules,
    grants: Set[Permission] = Set.empty): Throwable =
    val judged = JudgedRead(Other.account, "k", Nil, versionId = versionId)
    judged.authorize(On.copy(publicRules = rules, grants = Map(Other.account -> grants)))
    Await.result(judged.hiding(Future.failed[Unit](error)).failed, 5.seconds)

  /** A policy that lets everyone list: the bucket's current objects, not its versions. */
  private val Listable = PublicRules(listAll = true)

  test("a missing version, and a delete marker, are told only to who may list versions"):
    for error <- Seq(S3Error.NoSuchVersion("k", "v"), S3Error.DeleteMarkerRead("v", clock.instant())) do
      assert(hidden(error, Some("v"), PublicRules.None, Set(Permission.Read)) == error)
      for rules <- Seq(PublicRules.None, Listable) do
        assert(hidden(error, Some("v"), rules) == S3Error.AccessDenied(), (error, rules))

  test("a missing key with a marker is a plain AccessDenied without headers to who may not list"):
    val missing = S3Error.NoSuchKey("k", marker = Some("x"))
    hidden(missing, None, PublicRules.None) match
      case error: S3Error => assert(error == S3Error.AccessDenied() && error.responseHeaders.isEmpty)
      case other => fail(other.toString)

  test("a missing key's marker is named only to who may list versions"):
    val missing = S3Error.NoSuchKey("k", marker = Some("x"))
    /** What `hiding` makes of `missing`, for `requester`, after a read passed `access`. */
    def answered(requester: Requester, access: BucketAccess): Throwable =
      val judged = read(requester)
      assert(judged.authorize(access) == Passed)
      Await.result(judged.hiding(Future.failed[Unit](missing)).failed, 5.seconds)
    // A policy and a bucket ACL each give ListBucket, and not ListBucketVersions
    for access <- Seq(On.copy(publicRules = Listable), On.copy(acl = CannedAcl.PublicRead));
        requester <- Seq[Requester](Anonymous, Other.account) do
      answered(requester, access) match
        case error: S3Error => assert(error == S3Error.NoSuchKey("k") && error.responseHeaders.isEmpty)
        case other => fail(other.toString)
    assert(answered(Creds.account, On) == missing)
    assert(answered(Other.account, On.copy(grants = Map(Other.account -> Set(Permission.Read)))) == missing)

  test("a read of a version is checked for the version's actions"):
    val rules = PublicRules(read = Vector(KeyPattern("", prefix = true)))
    val public = Off.copy(publicRules = rules)
    assert(JudgedRead(Other.account, "k", Nil).authorize(public) == Passed)
    assert(JudgedRead(Other.account, "k", Nil, versionId = Some("v")).authorize(public) == Denied)
    val reader = Off.copy(grants = Map(Other.account -> Set(Permission.Read)))
    val judged = JudgedRead(Other.account, "k", Nil, versionId = Some("v"))
    assert(judged.authorize(reader) == Passed && judged.isJudged && judged.maySeeTags)
    // The ACL of a version gives reading it, as an object's does
    val byAcl = JudgedRead(Other.account, "k", Nil, versionId = Some("v"))
    assert(byAcl.authorize(On) == Passed && !byAcl.isJudged)
    assert(byAcl.found(info(CannedAcl.PublicRead)) == Passed && byAcl.isJudged && !byAcl.maySeeTags)

  test("shown leaves out what the reader may not see"):
    val tags = ObjectTags.of(Seq("a" -> "b")).fold(throw _, identity)
    val lock = ObjectLock(Some(ObjectRetention(RetentionMode.Governance, clock.instant().plusSeconds(60))),
      Some(LegalHold.On))
    val stored = info(CannedAcl.PublicRead).copy(tags = tags, lock = lock, versionId = Some("v"))
    def shown(requester: Requester, access: BucketAccess): ObjectInfo =
      val judged = read(requester)
      assert(judged.authorize(access) == Passed && judged.found(stored) == Passed)
      judged.shown(stored)
    // By the ACL alone: neither tags nor lock, and the writer is the owner shown
    assert(shown(Anonymous, On) == stored.copy(acl = ObjectAcl(), tags = ObjectTags.Empty, lock = ObjectLock.None))
    assert(shown(Creds.account, Off) == stored.copy(acl = ObjectAcl()))
    val written = stored.copy(owner = Other.account)
    val judged = read(Creds.account)
    judged.authorize(Off)
    assert(judged.shown(written).owner == Authorization.shownOwner(Off, Other.account, written.acl))
    assert(judged.shown(written).owner == Creds.account)
    judged.authorize(On)
    assert(judged.shown(written).owner == Other.account)

  test("shown answers nothing while the read is not judged"):
    val stored = info(CannedAcl.Private)
    val unchecked = read(Creds.account)
    assert(intercept[S3Error](unchecked.shown(stored)) == S3Error.AccessDenied())
    val undecided = read(Anonymous)
    undecided.authorize(On)
    assert(intercept[S3Error](undecided.shown(stored)) == S3Error.AccessDenied())

  test("an object listed shows no tags, lock or ACL"):
    val stored = info(CannedAcl.PublicRead).copy(owner = Other.account,
      tags = ObjectTags.of(Seq("a" -> "b")).fold(throw _, identity), lock = ObjectLock(hold = Some(LegalHold.On)))
    val bare = stored.copy(acl = ObjectAcl(), tags = ObjectTags.Empty, lock = ObjectLock.None)
    assert(Authorization.shownListed(On, stored) == bare)
    assert(Authorization.shownListed(Off, stored) == bare.copy(owner = Creds.account))
