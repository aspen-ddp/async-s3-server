package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Requester}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest}
import io.github.aspen_ddp.asyncs3.storage.*
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** The rules of a request made from values: of its key, metadata and lock, and that its check is HTTP's. */
class RequestRulesSuite extends AnyFunSuite with HandlerTesting:

  private def refused[T](answer: Either[S3Error, T]): S3Error =
    answer.fold(identity, value => fail(s"taken: $value"))

  test("a key is 1 to 1024 bytes of UTF-8"):
    assert(refused(RequestRules.checkKey("")).isInstanceOf[S3Error.InvalidArgument])
    assert(RequestRules.checkKey("k") == Right(()))
    assert(RequestRules.checkKey("a" * 1024) == Right(()))
    assert(RequestRules.checkKey("a" * 1025) == Left(S3Error.KeyTooLongError(1025, 1024)))
    assert(RequestRules.checkKey("\u20ac" * 342) == Left(S3Error.KeyTooLongError(1026, 1024)))

  test("a key with an unpaired surrogate is refused"):
    for key <- Seq("a\uD800b", "a\uDC00", "a\uD800", "\uDE00\uD83D") do
      assert(refused(RequestRules.checkKey(key)).isInstanceOf[S3Error.InvalidArgument], key)
    assert(RequestRules.checkKey("a\uD83D\uDE00") == Right(()))

  private def user(entries: (String, String)*): ObjectMetadata = ObjectMetadata(user = entries.toVector)

  test("metadata is stored as a PUT would store it"):
    assert(RequestRules.metadata(user("Owner" -> "\u00e9")) == Right(user("owner" -> "\u00e9")))
    assert(RequestRules.metadata(user("A" -> "1", "b" -> "2", "a" -> "3")) == Right(user("a" -> "1,3", "b" -> "2")))
    // The name's byte and two for each of the value's characters
    assert(RequestRules.metadata(user("ab" -> "\u00e9" * 1023)).isRight)
    assert(RequestRules.metadata(user("abc" -> "\u00e9" * 1023)) == Left(S3Error.MetadataTooLarge(2049, 2048)))
    val content = ObjectMetadata(contentType = Some("text/plain"), contentEncoding = Some("gzip"),
      contentDisposition = Some("inline"), contentLanguage = Some("de"), cacheControl = Some("no-cache"),
      expires = Some("never"))
    assert(RequestRules.metadata(content) == Right(content))
    assert(RequestRules.metadata(ObjectMetadata(contentEncoding = Some("aws-chunked,gzip"))) ==
      Right(ObjectMetadata(contentEncoding = Some("gzip"))))
    assert(RequestRules.metadata(user("!#$%&'*+-.^_`|~09az" -> "x")).isRight)

  test("metadata that no header can carry is refused"):
    def check(asked: ObjectMetadata): Unit =
      assert(refused(RequestRules.metadata(asked)).isInstanceOf[S3Error.InvalidArgument], asked)
    for name <- Seq("a b", "a:b", "", "a\r\nb", "\u00e9", "\u212a") do check(user(name -> "x"))
    val content: Seq[String => ObjectMetadata] = Seq(
      v => ObjectMetadata(contentType = Some(v)), v => ObjectMetadata(contentEncoding = Some(v)),
      v => ObjectMetadata(contentDisposition = Some(v)), v => ObjectMetadata(contentLanguage = Some(v)),
      v => ObjectMetadata(cacheControl = Some(v)), v => ObjectMetadata(expires = Some(v)))
    for character <- Seq("\r", "\n", "\u0000") do
      check(user("x" -> s"a${character}b"))
      for header <- content do check(header(s"a${character}b"))
    for header <- content do
      check(header("\u0100"))
      assert(RequestRules.metadata(header("\u00ff")).isRight)
    // What the server refuses to send, or would not send as it is
    val unsendable = Seq("a\u0001b", "a\u000bb", "a\u000cb", "a\u001fb", "a\u007fb", "\u000bb", " b", "\tb", "b ",
      "b\t", " ", "a\uD800b", "a\uDC00")
    for value <- unsendable do
      check(user("x" -> value))
      for header <- content do check(header(value))
    // Encoded as a word, a value with a surrogate pair is sent
    assert(RequestRules.metadata(user("x" -> "a\uD83D\uDE00")).isRight)
    for value <- Seq("a\tb", "a b", "") do
      assert(RequestRules.metadata(user("x" -> value)) == Right(user("x" -> value)))
      for header <- content do assert(RequestRules.metadata(header(value)).isRight, value)

  test("HTTP takes the metadata it took, whatever values may be asked"):
    val headers = Headers("x-amz-meta-" -> "a", "x-amz-meta-a:b" -> "b\u0000", "Content-Type" -> "a\nb")
    assert(ObjectHeaders.metadata(headers) ==
      Right(ObjectMetadata(contentType = Some("a\nb"), user = Vector("" -> "a", "a:b" -> "b\u0000"))))

  private def until(at: java.time.Instant): ObjectLock =
    ObjectLock(Some(ObjectRetention(RetentionMode.Governance, at)))

  test("a retention date must be after now, and before the year 10000"):
    val now = clock.instant()
    for at <- Seq(now, now.minusSeconds(1), java.time.Instant.MIN, java.time.Instant.MAX,
        java.time.Instant.parse("+10000-01-01T00:00:00Z")) do
      assert(refused(RequestRules.checkLock(until(at), now)).isInstanceOf[S3Error.InvalidArgument], at)
    assert(RequestRules.checkLock(until(now.plusMillis(1)), now) == Right(()))
    assert(RequestRules.checkLock(until(java.time.Instant.parse("9999-12-31T23:59:59.999Z")), now) == Right(()))
    assert(RequestRules.checkLock(ObjectLock.None, now) == Right(()))
    assert(RequestRules.checkLock(ObjectLock(hold = Some(LegalHold.On)), now) == Right(()))

  private val Owner = AccountId.hashOf("owner")
  private val Writer = AccountId.hashOf("writer")
  private val Reader = AccountId.hashOf("reader")
  private val Stranger = AccountId.hashOf("stranger")
  private val Grants: Map[AccountId, Set[Permission]] =
    Map(Writer -> Set(Permission.Write), Reader -> Set(Permission.Read))

  /** ACLs off and no Object Lock; then both on; then a public access block on top. */
  private val Accesses = Seq(
    BucketAccess(Owner, Grants),
    BucketAccess(Owner, Grants, ownership = Some(ObjectOwnership.ObjectWriter), objectLock = true),
    BucketAccess(Owner, Grants, ownership = Some(ObjectOwnership.ObjectWriter), objectLock = true,
      block = Some(PublicAccessBlock(blockPublicAcls = true))))

  private val Sent = java.time.Instant.parse("2027-01-01T00:00:00Z")

  /** What a write or delete was passed to the backend with, which then fails with this. */
  private final class Passed(val authorize: Authorize, val bypass: BypassGovernance) extends RuntimeException

  private class Recording(inner: InMemoryBackend) extends StorageBackend:
    export inner.{deleteObject as _, putObject as _, *}
    def putObject(request: PutObjectRequest) = Future.failed(Passed(request.authorize, _ => false))
    def deleteObject(request: DeleteObjectRequest) =
      Future.failed(Passed(request.authorize, request.bypassGovernance))

  private def passed(method: String, requester: Requester, headers: Seq[(String, String)], query: String = ""): Passed =
    val request = Router.route(HttpRequest(method, "/bucket/k", query, Headers(headers*), ByteStream.empty))
      .fold(throw _, identity)
    val context = RequestContext("id", None, requester, Some(0L), Future.never)
    val operations = ObjectOperations(Recording(InMemoryBackend(clock)), clock)
    val answered =
      if method == "PUT" then operations.putObject(request, context) else operations.deleteObject(request, context)
    intercept[Passed](Await.result(answered, 5.seconds))

  test("a put is authorized as over HTTP"):
    val retention = ObjectLock(Some(ObjectRetention(RetentionMode.Governance, Sent)))
    val public = Some(AskedAcl.Served(ObjectAcl(CannedAcl.PublicRead)))
    val tags = ObjectTags.of(Seq("a" -> "b")).fold(throw _, identity)
    type Values = (Option[WritePrecondition], Option[AskedAcl], ObjectTags, ObjectLock)
    val plain: Values = (None, None, ObjectTags.Empty, ObjectLock.None)
    val cases: Seq[(Seq[(String, String)], Values)] = Seq(
      Nil -> plain,
      Seq("If-Match" -> "\"abc\"") -> plain.copy(_1 = Some(WritePrecondition.IfMatch("abc"))),
      Seq("x-amz-acl" -> "public-read") -> plain.copy(_2 = public),
      Seq("x-amz-tagging" -> "a=b") -> plain.copy(_3 = tags),
      Seq("x-amz-object-lock-mode" -> "GOVERNANCE",
        "x-amz-object-lock-retain-until-date" -> "2027-01-01T00:00:00Z") -> plain.copy(_4 = retention),
      Seq("x-amz-object-lock-legal-hold" -> "ON") -> plain.copy(_4 = ObjectLock(hold = Some(LegalHold.On))))
    var answers = Set.empty[String]
    for
      requester <- Seq(Owner, Writer, Reader, Stranger)
      (headers, (precondition, acl, sent, lock)) <- cases
      expected <- Seq(Nil, Seq(Owner.toString), Seq(Stranger.toString))
      access <- Accesses
    do
      val sentHeaders = headers ++ expected.map("x-amz-expected-bucket-owner" -> _)
      val http = passed("PUT", requester, sentHeaders).authorize(access)
      val values =
        RequestRules.ofPut(requester, "bucket", "k", precondition, acl, sent, lock, expected)(access)
      assert(values == http, (requester, sentHeaders, access))
      answers += values.fold(_.code, _ => "OK")
    assert(answers == Set("OK", "AccessDenied", "AccessControlListNotSupported", "InvalidRequest"))

  test("a delete is authorized as over HTTP"):
    type Case = (Seq[(String, String)], Option[String], Option[DeleteCondition])
    val conditions: Seq[(Seq[(String, String)], Option[DeleteCondition])] = Seq(
      Nil -> None,
      Seq("If-Match" -> "*") -> Some(DeleteCondition(etag = Some("*"))),
      Seq("If-Match" -> "\"abc\"") -> Some(DeleteCondition(etag = Some("abc"))),
      Seq("x-amz-if-match-size" -> "3") -> Some(DeleteCondition(size = Some(3))))
    val cases: Seq[Case] =
      for (headers, condition) <- conditions; version <- Seq(None, Some("v")) yield (headers, version, condition)
    var answers = Set.empty[Boolean]
    for
      requester <- Seq(Owner, Writer, Reader, Stranger)
      (headers, version, condition) <- cases
      expected <- Seq(Nil, Seq(Stranger.toString))
      access <- Accesses
    do
      val sentHeaders = headers ++ expected.map("x-amz-expected-bucket-owner" -> _)
      val http = passed("DELETE", requester, sentHeaders, version.fold("")("versionId=" + _)).authorize(access)
      val values = RequestRules.ofDelete(requester, "bucket", "k", version, condition, expected)(access)
      assert(values == http, (requester, sentHeaders, version, access))
      answers += values.isRight
    assert(answers == Set(true, false))

  test("governance is bypassed by who asks and has the right, as over HTTP"):
    for requester <- Seq(Owner, Writer, Stranger); asked <- Seq(true, false); access <- Accesses do
      val headers = if asked then Seq("x-amz-bypass-governance-retention" -> "true") else Nil
      val values = RequestRules.bypass(requester, asked)(access)
      assert(values == (asked && requester == Owner), (requester, asked))
      assert(passed("DELETE", requester, headers).bypass(access) == values, (requester, asked))

  test("checkOntoItself"):
    def check(source: CopySource, metadata: Option[ObjectMetadata] = None) =
      RequestRules.checkOntoItself(source, "bucket", "k", metadata)
    assert(refused(check(CopySource("bucket", "k"))).isInstanceOf[S3Error.InvalidRequest])
    assert(check(CopySource("bucket", "k"), Some(ObjectMetadata())) == Right(()))
    assert(check(CopySource("bucket", "k", Some("v"))) == Right(()))
    assert(check(CopySource("other", "k")) == Right(()))
    assert(check(CopySource("bucket", "other")) == Right(()))
