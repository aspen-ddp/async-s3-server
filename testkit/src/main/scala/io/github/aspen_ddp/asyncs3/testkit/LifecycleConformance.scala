package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.concurrent.{Future, Promise}

/** A bucket's lifecycle rules: kept, replaced and deleted with their bucket, each call checked before anything; what a
  * run deletes and aborts by them, and what it leaves; and the expiration that writes and reads answer.
  *
  * A run is asked for through `runLifecycle`, as of a given time. Without it, the tests that need one are cancelled.
  */
trait LifecycleConformance extends MultipartConformance:
  import LifecycleExpiration.{Date, Days, ExpiredDeleteMarker}

  private val Rules = LifecycleConfiguration(Vector(
    LifecycleRule("logs & more", enabled = true,
      LifecycleFilter(Some("logs/é"), Vector("b" -> "2", "a" -> ""), Some(10), Some(5L << 30)), Some(Days(30)), None,
      Some(NoncurrentExpiration(5, Some(3)))),
    LifecycleRule("a", enabled = false, LifecycleFilter(Some("tmp/"), inRule = true),
      Some(Date(Instant.parse("2030-01-01T00:00:00Z"))), Some(7)),
    LifecycleRule("marker", enabled = true, LifecycleFilter(), Some(ExpiredDeleteMarker(true)), None,
      Some(NoncurrentExpiration(1, None)))))

  private def expiring(prefix: String, expiration: LifecycleExpiration = Days(1)): LifecycleConfiguration =
    ruleOf(LifecycleFilter(prefix = Some(prefix)), expiration)

  private def ruleOf(filter: LifecycleFilter, expiration: LifecycleExpiration = Days(1),
    enabled: Boolean = true): LifecycleConfiguration =
    LifecycleConfiguration(Vector(LifecycleRule("rule", enabled, filter, Some(expiration))))

  private def rulesOf(bucket: String): Future[Option[LifecycleConfiguration]] =
    backend.getBucketLifecycle(GetBucketLifecycleRequest(Always, bucket))

  private def putRules(bucket: String, rules: LifecycleConfiguration): Future[Unit] =
    backend.putBucketLifecycle(PutBucketLifecycleRequest(Always, bucket, rules))

  private def deleteRules(bucket: String): Future[Unit] =
    backend.deleteBucketLifecycle(DeleteBucketLifecycleRequest(Always, bucket))

  /** A run of `bucket`, `days` days after now; the test is cancelled if the backend has no way to do one. */
  private def runIn(days: Int, bucket: String): Future[Unit] =
    runLifecycle(bucket, Instant.now().plus(days, ChronoUnit.DAYS))
      .getOrElse(cancel("this backend does no lifecycle run on demand"))

  private def put(bucket: String, key: String, data: String = "data",
    tags: ObjectTags = ObjectTags.Empty): Future[ObjectInfo] =
    val content = bytes(data)
    backend.putObject(PutObjectRequest(Always, bucket, key, content.length.toLong, ByteStream(content),
      Future.successful(digestsOf(content)), ObjectOwner, tags = tags))

  private def head(bucket: String, key: String): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(Always, bucket, key))

  private def copy(bucket: String, from: String, to: String,
    metadata: Option[ObjectMetadata] = None): Future[ObjectInfo] =
    backend.copyObject(CopyObjectRequest(Always, Always, bucket, to, CopySource(bucket, from), ObjectOwner, metadata))

  private def keysOf(bucket: String): Future[Vector[String]] =
    backend.listObjects(ListObjectsRequest(Always, bucket)).map(_.objects.map(_.key))

  /** Lets 5 ms pass, so that what is written next is later. It blocks no thread. */
  private def later(): Future[Unit] =
    val passed = Promise[Unit]()
    CompletableFuture.delayedExecutor(5, TimeUnit.MILLISECONDS).execute(() => passed.success(()))
    passed.future

  conformance("lifecycle rules are kept as given, replaced and deleted"):
    for
      bucket <- newBucket()
      before <- rulesOf(bucket)
      _ <- putRules(bucket, Rules)
      first <- rulesOf(bucket)
      _ <- putRules(bucket, expiring("a/"))
      replaced <- rulesOf(bucket)
      _ <- deleteRules(bucket)
      deleted <- rulesOf(bucket)
      _ <- deleteRules(bucket)
      _ <- putRules(bucket, Rules)
      again <- rulesOf(bucket)
    yield
      assert(before.isEmpty)
      assert(first.contains(Rules))
      assert(replaced.contains(expiring("a/")))
      assert(deleted.isEmpty)
      assert(again.contains(Rules))

  conformance("1000 lifecycle rules are kept, in their order"):
    val rules = LifecycleConfiguration(Vector.tabulate(1000): n =>
      LifecycleRule(s"${(n * 7) % 1000}", enabled = true, LifecycleFilter(Some(s"$n/")), Some(Days(n + 1))))
    for
      bucket <- newBucket()
      _ <- putRules(bucket, rules)
      kept <- rulesOf(bucket)
    yield assert(kept.contains(rules))

  conformance("the lifecycle rules of a missing bucket are NoSuchBucket"):
    val bucket = uniqueBucket()
    for
      _ <- failure[S3Error.NoSuchBucket](rulesOf(bucket))
      _ <- failure[S3Error.NoSuchBucket](putRules(bucket, Rules))
      _ <- failure[S3Error.NoSuchBucket](deleteRules(bucket))
    yield succeed

  conformance("each lifecycle call is checked before it does anything"):
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    for
      bucket <- newBucket()
      _ <- putRules(bucket, Rules)
      _ <- failure[S3Error.AccessDenied](backend.getBucketLifecycle(GetBucketLifecycleRequest(refuse, bucket)))
      _ <- failure[S3Error.AccessDenied](
        backend.putBucketLifecycle(PutBucketLifecycleRequest(refuse, bucket, expiring("a/"))))
      _ <- failure[S3Error.AccessDenied](backend.deleteBucketLifecycle(DeleteBucketLifecycleRequest(refuse, bucket)))
      kept <- rulesOf(bucket)
    yield assert(kept.contains(Rules))

  conformance("a new bucket of the name has no lifecycle rules"):
    val bucket = uniqueBucket()
    for
      owner <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      _ <- putRules(bucket, expiring(""))
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, bucket))
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      rules <- rulesOf(bucket)
      info <- put(bucket, "k")
    yield assert(rules.isEmpty && info.expiration.isEmpty)

  conformance("a run deletes what has expired by then, and nothing else"):
    for
      bucket <- newBucket()
      _ <- putRules(bucket, expiring("a/"))
      _ <- oneAfterAnother(Seq("a/1", "a", "b/1"))(put(bucket, _))
      _ <- runIn(0, bucket)
      now <- keysOf(bucket)
      _ <- runIn(3, bucket)
      after <- keysOf(bucket)
      _ <- failure[S3Error.NoSuchKey](head(bucket, "a/1"))
      kept <- content(bucket, "b/1")
    yield
      assert(now == Vector("a", "a/1", "b/1"))
      assert(after == Vector("a", "b/1"))
      assert(kept == "data")

  conformance("a run goes by tags, sizes, dates and whether a rule is enabled"):
    val tagged = ObjectTags.of(Seq("t" -> "v", "u" -> "w")).fold(throw _, identity)
    val otherValue = ObjectTags.of(Seq("t" -> "other")).fold(throw _, identity)
    val all = Vector("long", "other", "short", "tagged")
    val past = Date(Instant.parse("2020-01-01T00:00:00Z"))
    val future = Date(Instant.parse("2120-01-01T00:00:00Z"))
    // Each with the days after now of its run, and the keys it leaves
    val cases = Seq(
      ("a tag", ruleOf(LifecycleFilter(tags = Vector("t" -> "v"))), 3, Vector("long", "other", "short")),
      ("a size above", ruleOf(LifecycleFilter(sizeGreaterThan = Some(4))), 3, Vector("other", "short", "tagged")),
      ("a size below", ruleOf(LifecycleFilter(sizeLessThan = Some(10))), 3, Vector("long")),
      ("sizes at the bounds", ruleOf(LifecycleFilter(sizeGreaterThan = Some(4), sizeLessThan = Some(10))), 3, all),
      ("a tag and a size", ruleOf(LifecycleFilter(tags = Vector("t" -> "v"), sizeGreaterThan = Some(4))), 3, all),
      ("a date passed", ruleOf(LifecycleFilter(), past), 0, Vector.empty),
      ("a date to come", ruleOf(LifecycleFilter(), future), 3, all),
      ("a disabled rule", ruleOf(LifecycleFilter(), enabled = false), 3, all),
      ("a delete marker rule", ruleOf(LifecycleFilter(), ExpiredDeleteMarker(true)), 3, all))
    oneAfterAnother(cases): (name, rules, days, left) =>
      for
        bucket <- newBucket()
        _ <- putRules(bucket, rules)
        _ <- put(bucket, "short", "1234")
        _ <- put(bucket, "long", "1234567890")
        _ <- put(bucket, "tagged", "1234", tagged)
        _ <- put(bucket, "other", "1234", otherValue)
        _ <- runIn(days, bucket)
        keys <- keysOf(bucket)
      yield assert(keys == left, name)
    .map(_ => succeed)

  conformance("a run goes by the rules in force, and deletes nothing once they are gone"):
    for
      bucket <- newBucket()
      _ <- putRules(bucket, expiring(""))
      _ <- oneAfterAnother(Seq("a", "b"))(put(bucket, _))
      _ <- putRules(bucket, expiring("a"))
      _ <- runIn(3, bucket)
      replaced <- keysOf(bucket)
      _ <- deleteRules(bucket)
      _ <- runIn(3, bucket)
      deleted <- keysOf(bucket)
    yield assert(replaced == Vector("b") && deleted == Vector("b"))

  conformance("250 objects expire in one run, after which their bucket can be deleted"):
    val keys = (1 to 250).map(n => f"logs/$n%03d")
    for
      bucket <- newBucket()
      _ <- putRules(bucket, expiring("logs/"))
      _ <- oneAfterAnother(keys.grouped(25).toSeq)(group => Future.sequence(group.map(put(bucket, _))))
      before <- keysOf(bucket)
      _ <- runIn(3, bucket)
      after <- keysOf(bucket)
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, bucket))
      _ <- failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, bucket)))
    yield assert(before == keys && after.isEmpty)

  conformance("an object overwritten, or copied onto itself, expires by its new time"):
    val rules = expiring("")
    def expected(info: ObjectInfo) = rules.expirationOf(info.key, info.size, info.tags, info.lastModified)
    for
      bucket <- newBucket()
      _ <- putRules(bucket, rules)
      first <- put(bucket, "k")
      _ <- later()
      overwritten <- put(bucket, "k")
      _ <- later()
      copied <- copy(bucket, "k", "k", Some(ObjectMetadata(user = Vector("a" -> "1"))))
      stored <- head(bucket, "k")
    yield
      for (before, after) <- Seq(first -> overwritten, overwritten -> copied) do
        assert(after.lastModified.isAfter(before.lastModified))
        assert(!after.expiration.get.at.isBefore(before.expiration.get.at))
      for info <- Seq(first, overwritten, copied) do assert(info.expiration == expected(info))
      assert(stored == copied)

  conformance("a run aborts the uploads that a rule names, and leaves others and completed objects"):
    val rules = LifecycleConfiguration(Vector(LifecycleRule("abort", enabled = true, LifecycleFilter(Some("a/")),
      abortUploadsAfterDays = Some(1))))
    for
      bucket <- newBucket()
      _ <- putRules(bucket, rules)
      aborted <- upload(bucket, "a/begun")
      _ <- part(bucket, "a/begun", aborted.uploadId, 1, bytes("part"))
      other <- upload(bucket, "b/begun")
      done <- upload(bucket, "a/done")
      sent <- part(bucket, "a/done", done.uploadId, 1, bytes("whole"))
      completed <- completeUpload(bucket, "a/done", done.uploadId, sent)
      _ <- runIn(0, bucket)
      _ <- part(bucket, "a/begun", aborted.uploadId, 2, bytes("more"))
      _ <- runIn(3, bucket)
      _ <- failure[S3Error.NoSuchUpload](part(bucket, "a/begun", aborted.uploadId, 1, bytes("part")))
      _ <- part(bucket, "b/begun", other.uploadId, 1, bytes("part"))
      left <- backend.listMultipartUploads(ListUploadsRequest(Always, bucket))
      whole <- content(bucket, "a/done")
    yield
      assert(completed.expiration.isEmpty)
      assert(left.uploads.map(_.uploadId) == Vector(other.uploadId))
      assert(whole == "whole")

  conformance("a run leaves an upload in progress under a rule that only expires objects"):
    for
      bucket <- newBucket()
      _ <- putRules(bucket, expiring(""))
      begun <- upload(bucket, "k")
      sent <- part(bucket, "k", begun.uploadId, 1, bytes("part"))
      _ <- runIn(3, bucket)
      _ <- completeUpload(bucket, "k", begun.uploadId, sent)
      whole <- content(bucket, "k")
    yield assert(whole == "part")

  conformance("a run leaves an upload under a disabled abort rule"):
    val rules = LifecycleConfiguration(Vector(LifecycleRule("abort", enabled = false, LifecycleFilter(),
      abortUploadsAfterDays = Some(1))))
    for
      bucket <- newBucket()
      _ <- putRules(bucket, rules)
      begun <- upload(bucket, "k")
      sent <- part(bucket, "k", begun.uploadId, 1, bytes("part"))
      _ <- runIn(3, bucket)
      _ <- completeUpload(bucket, "k", begun.uploadId, sent)
      whole <- content(bucket, "k")
    yield assert(whole == "part")

  conformance("a copy outlives the expired object it was copied from"):
    val sources = Seq("inline content" -> bytes("data"), "content of several MiB" -> (mib(5, 1) ++ mib(3, 2)))
    oneAfterAnother(sources): (name, data) =>
      for
        bucket <- newBucket()
        _ <- putRules(bucket, expiring("a/"))
        _ <- putBytes(bucket, "a/source", data)
        _ <- copy(bucket, "a/source", "kept")
        _ <- runIn(3, bucket)
        keys <- keysOf(bucket)
        read <- readObject(bucket, "kept")
      yield
        assert(keys == Vector("kept"), name)
        assert(read.sameElements(data), name)
    .map(_ => succeed)

  conformance("each write and read answers the object's expiration, a listing none"):
    val rules = expiring("a/")
    for
      bucket <- newBucket()
      early <- put(bucket, "a/early")
      _ <- putRules(bucket, rules)
      earlyRead <- head(bucket, "a/early")
      written <- put(bucket, "a/put")
      unmatched <- put(bucket, "b/put")
      copied <- copy(bucket, "b/put", "a/copy")
      copiedOut <- copy(bucket, "a/put", "b/copy")
      begun <- upload(bucket, "a/up")
      sent <- part(bucket, "a/up", begun.uploadId, 1, bytes("part"))
      completed <- completeUpload(bucket, "a/up", begun.uploadId, sent)
      again <- completeUpload(bucket, "a/up", begun.uploadId, sent)
      reads <- oneAfterAnother(Seq(written, copied, completed)): info =>
        for
          headed <- head(bucket, info.key)
          got <- backend.getObject(GetObjectRequest(Always, bucket, info.key))
          _ = got.body.cancel()
        yield (info, headed, got.info)
      listed <- backend.listObjects(ListObjectsRequest(Always, bucket))
      _ <- deleteRules(bucket)
      after <- head(bucket, "a/put")
    yield
      assert(early.expiration.isEmpty)
      for info <- Seq(earlyRead, written, copied, completed, again) do
        val expected = rules.expirationOf(info.key, info.size, info.tags, info.lastModified)
        assert(expected.isDefined && info.expiration == expected, info.key)
      for (info, headed, got) <- reads do assert(headed == info && got == info, info.key)
      assert(unmatched.expiration.isEmpty && copiedOut.expiration.isEmpty)
      assert(listed.objects.size == 6 && listed.objects.forall(_.expiration.isEmpty))
      assert(after.expiration.isEmpty)
