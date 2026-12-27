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
