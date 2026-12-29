package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Credentials}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** What the suites of objects' ACLs share. */
trait ObjectAclTesting extends AnyFunSuite with HandlerTesting:

  /** A backend of its own, and requests to it through `wrap`'s. `block` and `own` set up `bucket`. */
  protected class BucketWorld(wrap: InMemoryBackend => StorageBackend = identity):
    val backend = InMemoryBackend(clock)
    private val handler = S3Handler(S3Config(), provider, wrap(backend), clock)

    protected def waitFor[T](f: Future[T]): T = Await.result(f, 5.seconds)

    def block(value: PublicAccessBlock): Unit =
      waitFor(backend.putPublicAccessBlock(PutPublicAccessBlockRequest(Authorize.Always, "bucket", value)))

    /** Sets the Object Ownership of `bucket`, or removes it. */
    def own(ownership: Option[ObjectOwnership]): Unit = waitFor(ownership match
      case Some(o) => backend.putBucketOwnership(PutBucketOwnershipRequest(Authorize.Always, "bucket", o))
      case None => backend.deleteBucketOwnership(DeleteBucketOwnershipRequest(Authorize.Always, "bucket")))

    /** Gives `bucket` a policy of `rules`. */
    def setRules(rules: PublicRules): Unit =
      waitFor(backend.putBucketPolicy(PutBucketPolicyRequest(Authorize.Always, "bucket", BucketPolicy("{}", rules))))

    /** A request signed by `who`, or by nobody. */
    def stream(method: String, path: String, query: String, headers: Seq[(String, String)], body: ByteStream,
      who: Option[Credentials]): (HttpResponse, Array[Byte]) = send(handler, who match
        case Some(creds) => signed(method, path, query, body = body, headers = Headers(headers*), creds = creds)
        case None => HttpRequest(method, path, query, Headers((("Host" -> "localhost") +: headers)*), body))

    def request(method: String, path: String, query: String = "", headers: Seq[(String, String)] = Nil,
      body: String = "", who: Option[Credentials] = Some(Creds)): (HttpResponse, Array[Byte]) =
      val bytes = body.getBytes(UTF_8)
      stream(method, path, query, headers :+ ("Content-Length" -> bytes.length.toString), ByteStream(bytes), who)

  /** `Creds` owns `bucket`, whose ACLs are on and which is not blocked. It wrote `public`, `accounts` and `private`,
    * whose ACLs are public-read, authenticated-read and private. `Other` has no grant there, and owns `target`.
    * Requests go to the backend that `wrap` makes of the real one.
    */
  protected class AclWorld(wrap: InMemoryBackend => StorageBackend = identity) extends BucketWorld(wrap):
    waitFor(backend.createBucket(CreateBucketRequest("bucket", Creds.account, ObjectOwnership.ObjectWriter)))
    waitFor(backend.createBucket(CreateBucketRequest("target", Other.account)))
    block(PublicAccessBlock())
    for (key, acl) <- Seq("public" -> "public-read", "accounts" -> "authenticated-read", "private" -> "private") do
      val (r, body) = request("PUT", s"/bucket/$key", headers = Seq("x-amz-acl" -> acl), body = s"at $key")
      assert(r.status == 200, String(body, UTF_8))

    def setBucketAcl(acl: CannedAcl): Unit =
      waitFor(backend.putBucketAcl(PutBucketAclRequest(Authorize.Always, "bucket", acl)))

    def grant(permissions: Permission*): Unit =
      waitFor(backend.setGrants("bucket", Map(Other.account -> permissions.toSet)))

    /** The object's info, `None` if there is none. */
    def info(bucket: String, key: String): Option[ObjectInfo] =
      waitFor(backend.headObject(HeadObjectRequest(Authorize.Always, bucket, key)).map(Some(_)).recover:
        case _: S3Error.NoSuchKey => None)

  /** `Creds` owns `bucket`, whose versioning was set to each of `states` in turn, whose ACLs are on and which is not
    * blocked; `Other` has no grant there.
    */
  protected class VersionedWorld(states: Seq[BucketVersioning] = Seq(BucketVersioning.Enabled))
      extends BucketWorld(identity):
    waitFor(backend.createBucket(CreateBucketRequest("bucket", Creds.account, ObjectOwnership.ObjectWriter)))
    block(PublicAccessBlock())
    states.foreach(version)

    def version(state: BucketVersioning): Unit =
      waitFor(backend.putBucketVersioning(PutBucketVersioningRequest(Authorize.Always, "bucket", state)))

    def grant(permissions: Permission*): Unit =
      waitFor(backend.setGrants("bucket", Map(Other.account -> permissions.toSet)))

    /** PUTs `body` at `key`, and answers the answer's `x-amz-version-id` */
    def put(key: String, body: String, headers: Seq[(String, String)] = Nil): Option[String] =
      val (r, answer) = request("PUT", s"/bucket/$key", headers = headers, body = body)
      assert(r.status == 200, String(answer, UTF_8))
      r.headers.get("x-amz-version-id")

    /** DELETEs `key` as the owner, and answers the answer's `x-amz-version-id` */
    def remove(key: String, query: String = ""): Option[String] =
      val (r, answer) = request("DELETE", s"/bucket/$key", query)
      assert(r.status == 204, String(answer, UTF_8))
      r.headers.get("x-amz-version-id")

  /** An id that is one, and that no version has */
  protected val NoVersion: String = "0" * 32

  /** `x-amz-delete-marker` and `x-amz-version-id` of an answer */
  protected def marked(answer: (HttpResponse, Array[Byte])): (Option[String], Option[String]) =
    (answer._1.headers.get("x-amz-delete-marker"), answer._1.headers.get("x-amz-version-id"))

  /** Who may read each key of `bucket` by its ACL alone. */
  protected val ByAcl: Seq[(String, Option[Credentials], Boolean)] = Seq(
    ("public", Some(Other), true), ("public", None, true),
    ("accounts", Some(Other), true), ("accounts", None, false),
    ("private", Some(Other), false), ("private", None, false))

  /** The owner shown for what `Other` writes to a bucket of `Creds`'s, under each Object Ownership setting: with
    * bucket-owner-full-control, and without.
    */
  protected val ShownOwners: Seq[(Option[ObjectOwnership], AccountId, AccountId)] = Seq(
    (Some(ObjectOwnership.BucketOwnerEnforced), Creds.account, Creds.account),
    (Some(ObjectOwnership.BucketOwnerPreferred), Creds.account, Other.account),
    (Some(ObjectOwnership.ObjectWriter), Other.account, Other.account),
    (None, Other.account, Other.account))

  protected val FullControl: Seq[(String, String)] = Seq("x-amz-acl" -> "bucket-owner-full-control")

  /** The answer's status and, if it has a document, the error's code in it. */
  protected def refusal(answer: (HttpResponse, Array[Byte])): (Int, Option[String]) =
    (answer._1.status, Option.when(answer._2.nonEmpty)(TestXml.child(TestXml.parse(answer._2), "Code")).flatten)
