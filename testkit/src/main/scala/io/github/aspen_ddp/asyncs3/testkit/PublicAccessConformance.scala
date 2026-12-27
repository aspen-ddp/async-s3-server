package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Anonymous, Requester}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success, Try}

/** A bucket's policy and its public access block: kept, replaced and deleted with their bucket, and part of the access
  * that every other call is checked on. The checks are the core's ([[Authorization.authorize]]), and the rules are
  * given as the core would parse them, so a policy's text is only text here.
  */
trait PublicAccessConformance extends ConformanceSupport:

  /** As `AccessConformance`'s. */
  protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]): Future[Unit]

  private val Under = Vector(KeyPattern("p/", prefix = true))

  /** Everyone reads `p/` and everything below it, and lists it. */
  private val Public = BucketPolicy("everyone reads and lists p/", PublicRules(read = Under, listPrefixes = Under))

  private val Other = BucketPolicy("everyone reads o", PublicRules(
    read = Vector(KeyPattern("o", prefix = false), KeyPattern("o/\u00e9", prefix = true)), listAll = true,
    location = true))

  private val Unblocked = PublicAccessBlock()

  private def policyOf(bucket: String): Future[Option[String]] =
    backend.getBucketPolicy(GetBucketPolicyRequest(Always, bucket))

  private def putPolicy(bucket: String, policy: BucketPolicy): Future[Unit] =
    backend.putBucketPolicy(PutBucketPolicyRequest(Always, bucket, policy))

  private def deletePolicy(bucket: String): Future[Unit] =
    backend.deleteBucketPolicy(DeleteBucketPolicyRequest(Always, bucket))

  private def blockOf(bucket: String): Future[Option[PublicAccessBlock]] =
    backend.getPublicAccessBlock(GetPublicAccessBlockRequest(Always, bucket))

  private def putBlock(bucket: String, block: PublicAccessBlock): Future[Unit] =
    backend.putPublicAccessBlock(PutPublicAccessBlockRequest(Always, bucket, block))

  private def deleteBlock(bucket: String): Future[Unit] =
    backend.deletePublicAccessBlock(DeletePublicAccessBlockRequest(Always, bucket))

  /** The rules and the block that a call on `bucket` is checked on. */
  private def judgedOn(bucket: String): Future[(PublicRules, Option[PublicAccessBlock])] =
    @volatile var seen = Option.empty[BucketAccess]
    val look: Authorize = access =>
      seen = Some(access)
      Right(())
    backend.headBucket(HeadBucketRequest(look, bucket)).map(_ => (seen.get.publicRules, seen.get.block))

  /** A fresh bucket that takes a policy. */
  private def unblockedBucket(): Future[String] =
    for
      bucket <- newBucket()
      _ <- deleteBlock(bucket)
    yield bucket

  /** A fresh bucket with `Public`, not blocked, that holds `k` and `p/k`. */
  private def publicBucket(): Future[String] =
    for
      bucket <- unblockedBucket()
      _ <- oneAfterAnother(Seq("k", "p/k"))(key => putBytes(bucket, key, bytes(key)))
      _ <- putPolicy(bucket, Public)
    yield bucket

  private def reading(who: Requester, bucket: String, key: String): Authorize =
    Authorization.authorize(who, S3Action.GetObject, bucket, Some(key))

  private def read(who: Requester, bucket: String, key: String): Future[String] =
    backend.getObject(GetObjectRequest(reading(who, bucket, key), bucket, key)).flatMap(bodyOf).map(String(_, UTF_8))

  private def head(who: Requester, bucket: String, key: String): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(reading(who, bucket, key), bucket, key))

  /** The keys of a listing that was sent `prefix`, if any. */
  private def list(who: Requester, bucket: String, prefix: Option[String]): Future[Vector[String]] =
    val authorize = Authorization.authorize(who, S3Action.ListBucket, bucket, None, prefix = prefix)
    backend.listObjects(ListObjectsRequest(authorize, bucket, prefix.getOrElse(""))).map(_.objects.map(_.key))

  private def denied(f: Future[?]): Future[S3Error.AccessDenied] = failure[S3Error.AccessDenied](f)

  /** `who` is refused what no policy here gives. */
  private def refusedTheRest(who: Requester, bucket: String): Future[Unit] =
    def on(action: S3Action, key: Option[String] = None) = Authorization.authorize(who, action, bucket, key)
    val data = bytes("changed")
    for
      _ <- denied(read(who, bucket, "k"))
      _ <- denied(list(who, bucket, None))
      _ <- denied(backend.putObject(PutObjectRequest(on(S3Action.PutObject, Some("p/k")), bucket, "p/k",
        data.length.toLong, ByteStream(data), Future.successful(digestsOf(data)), ObjectOwner)))
      _ <- denied(backend.deleteObject(DeleteObjectRequest(on(S3Action.DeleteObject, Some("p/k")), bucket, "p/k")))
      _ <- denied(backend.headBucket(HeadBucketRequest(on(S3Action.ListBucket), bucket)))
    yield ()

  conformance("a new bucket is blocked and has no policy, also under the name of a public one"):
    val bucket = uniqueBucket()
    def assertNew() =
      for
        policy <- policyOf(bucket)
        block <- blockOf(bucket)
        judged <- judgedOn(bucket)
      yield
        assert(policy.isEmpty)
        assert(block.contains(PublicAccessBlock.All))
        assert(judged == (PublicRules.None, Some(PublicAccessBlock.All)))
    for
      owner <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      _ <- assertNew()
      _ <- denied(putPolicy(bucket, Public))
      _ <- deleteBlock(bucket)
      _ <- putPolicy(bucket, Public)
      _ <- list(Anonymous, bucket, Some("p/"))
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, bucket))
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      _ <- denied(list(Anonymous, bucket, Some("p/")))
      result <- assertNew()
    yield result

  conformance("a policy's text is kept as given, replaced and deleted"):
    val start = "{\n  \"Sid\": \"\u00e9t\u00e9 \ud83d\ude00\",\r\n\t"
    val largest = BucketPolicy(start + "x" * (20480 - bytes(start).length - 1) + "\n", Public.rules)
    for
      bucket <- unblockedBucket()
      before <- policyOf(bucket)
      _ <- putPolicy(bucket, largest)
      first <- policyOf(bucket)
      firstJudged <- judgedOn(bucket)
      _ <- putPolicy(bucket, Other)
      replaced <- policyOf(bucket)
      replacedJudged <- judgedOn(bucket)
      _ <- deletePolicy(bucket)
      deleted <- policyOf(bucket)
      deletedJudged <- judgedOn(bucket)
      _ <- deletePolicy(bucket)
      _ <- putPolicy(bucket, largest)
      again <- policyOf(bucket)
    yield
      assert(bytes(largest.text).length == 20480)
      assert(before.isEmpty)
      assert(first.contains(largest.text) && firstJudged == (largest.rules, None))
      assert(replaced.contains(Other.text) && replacedJudged == (Other.rules, None))
      assert(deleted.isEmpty && deletedJudged == (PublicRules.None, None))
      assert(again.contains(largest.text))

  conformance("a block is kept as given, replaced and deleted"):
    val values = Seq(false, true)
    val blocks = for a <- values; b <- values; c <- values; d <- values yield PublicAccessBlock(a, b, c, d)
    for
      bucket <- newBucket()
      kept <- oneAfterAnother(blocks): block =>
        for
          _ <- putBlock(bucket, block)
          got <- blockOf(bucket)
          (_, judged) <- judgedOn(bucket)
        yield (got, judged)
      _ <- deleteBlock(bucket)
      deleted <- blockOf(bucket)
      (_, deletedJudged) <- judgedOn(bucket)
      _ <- deleteBlock(bucket)
      _ <- putBlock(bucket, PublicAccessBlock.All)
      again <- blockOf(bucket)
    yield
      assert(kept == blocks.map(block => (Some(block), Some(block))))
      assert(deleted.isEmpty && deletedJudged.isEmpty)
      assert(again.contains(PublicAccessBlock.All))

  conformance("a blocked bucket takes no policy, and keeps the one it has"):
    for
      bucket <- publicBucket()
      _ <- putBlock(bucket, PublicAccessBlock(blockPublicPolicy = true))
      _ <- denied(putPolicy(bucket, Other))
      // The one it has is refused as any other
      _ <- denied(putPolicy(bucket, Public))
      kept <- policyOf(bucket)
      got <- read(Anonymous, bucket, "p/k")
      _ <- denied(read(Anonymous, bucket, "o"))
    yield
      assert(kept.contains(Public.text))
      assert(got == "p/k")

  conformance("everyone may do what the rules give, and nothing else"):
    for
      bucket <- publicBucket()
      account <- newAccount()
      got <- oneAfterAnother(Seq(Anonymous, account)): who =>
        for
          text <- read(who, bucket, "p/k")
          info <- head(who, bucket, "p/k")
          keys <- list(who, bucket, Some("p/"))
          _ <- refusedTheRest(who, bucket)
        yield (text, info.key, keys)
      stored <- content(bucket, "p/k")
    yield
      assert(got == Vector.fill(2)(("p/k", "p/k", Vector("p/k"))))
      assert(stored == "p/k")

  conformance("without a policy everyone may do nothing"):
    for
      bucket <- unblockedBucket()
      _ <- oneAfterAnother(Seq("k", "p/k"))(key => putBytes(bucket, key, bytes(key)))
      account <- newAccount()
      _ <- oneAfterAnother(Seq(Anonymous, account)): who =>
        for
          _ <- denied(read(who, bucket, "p/k"))
          _ <- denied(head(who, bucket, "p/k"))
          _ <- denied(list(who, bucket, Some("p/")))
          _ <- refusedTheRest(who, bucket)
        yield ()
    yield succeed

  conformance("deleting the policy, or restricting the bucket, refuses the next read; lifting it allows it again"):
    for
      bucket <- publicBucket()
      granted <- newAccount()
      _ <- setGrants(bucket, Map(granted -> Set(Permission.Read)))
      _ <- read(Anonymous, bucket, "p/k")
      _ <- putBlock(bucket, PublicAccessBlock(restrictPublicBuckets = true))
      _ <- denied(read(Anonymous, bucket, "p/k"))
      _ <- denied(list(Anonymous, bucket, Some("p/")))
      restricted <- read(granted, bucket, "k")
      _ <- putBlock(bucket, Unblocked)
      lifted <- read(Anonymous, bucket, "p/k")
      _ <- deletePolicy(bucket)
      _ <- denied(read(Anonymous, bucket, "p/k"))
      _ <- putPolicy(bucket, Public)
      again <- read(Anonymous, bucket, "p/k")
      still <- read(granted, bucket, "k")
    yield assert((restricted, lifted, again, still) == ("k", "p/k", "p/k", "k"))

  conformance("a public object is copied into another account's bucket"):
    val target = uniqueBucket()
    for
      bucket <- publicBucket()
      account <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(target, account))
      writing = Authorization.authorize(account, S3Action.PutObject, target, Some("copy"))
      copy = (key: String) => backend.copyObject(CopyObjectRequest(writing, reading(account, bucket, key), target,
        "copy", CopySource(bucket, key), account))
      upload <- backend.createMultipartUpload(CreateUploadRequest(writing, target, "copy", account))
      copyPart = (key: String) => backend.uploadPartCopy(UploadPartCopyRequest(writing, reading(account, bucket, key),
        target, "copy", upload.uploadId, 1, CopySource(bucket, key)))
      _ <- denied(copy("k"))
      _ <- denied(copyPart("k"))
      _ <- copy("p/k")
      copied <- content(target, "copy")
      part <- copyPart("p/k")
    yield
      assert(copied == "p/k")
      assert(part.etag == digestsOf(bytes("p/k")).md5Hex)

  conformance("each call on a policy or a block is checked before it does anything"):
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    for
      bucket <- publicBucket()
      _ <- putBlock(bucket, Unblocked)
      _ <- denied(backend.getBucketPolicy(GetBucketPolicyRequest(refuse, bucket)))
      _ <- denied(backend.putBucketPolicy(PutBucketPolicyRequest(refuse, bucket, Other)))
      _ <- denied(backend.deleteBucketPolicy(DeleteBucketPolicyRequest(refuse, bucket)))
      _ <- denied(backend.getPublicAccessBlock(GetPublicAccessBlockRequest(refuse, bucket)))
      _ <- denied(backend.putPublicAccessBlock(PutPublicAccessBlockRequest(refuse, bucket, PublicAccessBlock.All)))
      _ <- denied(backend.deletePublicAccessBlock(DeletePublicAccessBlockRequest(refuse, bucket)))
      policy <- policyOf(bucket)
      block <- blockOf(bucket)
      judged <- judgedOn(bucket)
    yield
      assert(policy.contains(Public.text))
      assert(block.contains(Unblocked))
      assert(judged == (Public.rules, Some(Unblocked)))

  conformance("the policy and the block of a missing bucket are NoSuchBucket"):
    val bucket = uniqueBucket()
    for
      _ <- failure[S3Error.NoSuchBucket](policyOf(bucket))
      _ <- failure[S3Error.NoSuchBucket](putPolicy(bucket, Public))
      _ <- failure[S3Error.NoSuchBucket](deletePolicy(bucket))
      _ <- failure[S3Error.NoSuchBucket](blockOf(bucket))
      _ <- failure[S3Error.NoSuchBucket](putBlock(bucket, Unblocked))
      _ <- failure[S3Error.NoSuchBucket](deleteBlock(bucket))
    yield succeed

  conformance("a policy put while the block is set at once never lands in a bucket that is blocked"):
    val blocking = PublicAccessBlock(blockPublicPolicy = true)
    def round(): Future[Unit] =
      val (started, set) = (AtomicBoolean(), Promise[Try[Unit]]())
      def startBlock(bucket: String): Unit =
        if started.compareAndSet(false, true) then
          // Scheduled, not called here: a backend may call `authorize` while it holds a lock.
          set.completeWith(Future.delegate(putBlock(bucket, blocking)).transform(Success(_)))
      for
        bucket <- unblockedBucket()
        // The block's put starts once the policy's put has read the bucket, unblocked, and before it commits.
        authorize = (_: BucketAccess) =>
          startBlock(bucket)
          Right(())
        put = backend.putBucketPolicy(PutBucketPolicyRequest(authorize, bucket, Public)).transform: result =>
          startBlock(bucket)
          Success(result)
        // Read as soon as the block is set, without waiting for the policy's put.
        observed = set.future.flatMap(blocked => policyOf(bucket).map(blocked -> _))
        (blocked, first) <- observed
        taken <- put
        // Whatever the race answered, the bucket is blocked from here on.
        _ <- blocked.fold(_ => putBlock(bucket, blocking), Future.successful)
        _ <- denied(putPolicy(bucket, Other))
        _ <- settle()
        last <- policyOf(bucket)
        judged <- judgedOn(bucket)
      yield
        val clue = s"block: $blocked, then the policy was $first; its put: $taken; at the end it was $last"
        if blocked.isSuccess && first.isEmpty then assert(last.isEmpty, clue)
        taken match
          case Success(_) => assert(last.contains(Public.text), clue)
          case Failure(_: S3Error.AccessDenied) => assert(last.isEmpty, clue)
          // The put may have committed or not.
          case Failure(_: (S3Error.ServiceUnavailable | S3Error.InternalError)) =>
            assert(last.forall(_ == Public.text), clue)
          case Failure(e) => fail(clue, e)
        val rules = if last.isDefined then Public.rules else PublicRules.None
        assert(judged == (rules, Some(blocking)), clue)
    oneAfterAnother(1 to 20)(_ => round()).map(_ => succeed)
