package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.{CompletableFuture, TimeUnit}
import org.scalatest.Assertion
import scala.concurrent.{Future, Promise}

/** A bucket's lifecycle rules: kept, replaced and deleted with their bucket, each call checked before anything; what a
  * run deletes and aborts by them, and what it leaves; and the expiration that writes and reads answer.
  *
  * A run is asked for through `runLifecycle`, as of a given time. Without it, the tests that need one are cancelled,
  * as are those of old versions and delete markers without `keepsVersions`.
  *
  * A run may be as of any time, and a backend may stamp what it writes in a run with that time or with its clock's, so
  * the tests assume neither. All they write is new, so they cannot show that a noncurrent version's age counts from
  * when it stopped being current, not from when it was written, nor a marker's from when it was made. A backend needs a
  * test of its own for that, over a clock it can set.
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

  private def versioned(name: String)(body: => Future[Assertion]): Unit =
    conformance(name):
      assume(keepsVersions, "The backend keeps no versions")
      body

  private def versioning(bucket: String, state: BucketVersioning): Future[Unit] =
    backend.putBucketVersioning(PutBucketVersioningRequest(Always, bucket, state))

  private def enabledBucket(): Future[String] =
    newBucket().flatMap(b => versioning(b, BucketVersioning.Enabled).map(_ => b))

  /** The id of a PUT in a bucket whose versioning is Enabled */
  private def putId(bucket: String, key: String, data: String = "data",
    tags: ObjectTags = ObjectTags.Empty): Future[String] =
    put(bucket, key, data, tags).map(_.versionId.getOrElse(fail("a PUT answered no version id")))

  private def putIds(bucket: String, key: String, count: Int): Future[Vector[String]] =
    oneAfterAnother(1 to count)(_ => putId(bucket, key))

  /** The id of the delete marker that a DELETE makes */
  private def mark(bucket: String, key: String): Future[String] =
    backend.deleteObject(DeleteObjectRequest(Always, bucket, key)).map:
      case DeleteResult(Some(id), true) => id
      case other => fail(s"no delete marker: $other")

  /** A version as listed: its key, its id and whether it is a delete marker */
  private type Listed = (String, String, Boolean)

  private def objectAt(key: String, id: String): Listed = (key, id, false)

  private def markerAt(key: String, id: String): Listed = (key, id, true)

  /** Every version of the bucket, by key and then newest first, so the first of a key is its current one */
  private def versionsOf(bucket: String): Future[Vector[Listed]] =
    backend.listObjectVersions(ListObjectVersionsRequest(Always, bucket)).map: page =>
      assert(!page.truncated)
      page.versions.map:
        case ListedVersion.Object(info, _) => objectAt(info.key, info.versionId.getOrElse(fail("no version id")))
        case ListedVersion.Marker(key, id, _, _, _) => markerAt(key, id)

  private def noncurrent(days: Int = 1, newer: Option[Int] = None,
    filter: LifecycleFilter = LifecycleFilter(Some("a/"))): LifecycleRule =
    LifecycleRule("noncurrent", enabled = true, filter, noncurrentExpiration = Some(NoncurrentExpiration(days, newer)))

  versioned("a run puts a marker over an expired versioned object, and keeps the version"):
    val name = uniqueBucket()
    val rules = expiring("a/")
    for
      owner <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(name, owner))
      _ <- versioning(name, BucketVersioning.Enabled)
      _ <- putRules(name, rules)
      old <- putId(name, "a/k", "old")
      current <- putId(name, "a/k", "new")
      other <- putId(name, "b/k")
      archived <- backend.headObject(HeadObjectRequest(Always, name, "a/k", Some(old)))
      named <- backend.headObject(HeadObjectRequest(Always, name, "a/k", Some(current)))
      got <- backend.getObject(GetObjectRequest(Always, name, "a/k", versionId = Some(old)))
      _ = got.body.cancel()
      _ <- runIn(0, name)
      early <- versionsOf(name)
      _ <- runIn(3, name)
      after <- versionsOf(name)
      listed <- backend.listObjectVersions(ListObjectVersionsRequest(Always, name))
      gone <- failure[S3Error.NoSuchKey](head(name, "a/k"))
      kept <- backend.headObject(HeadObjectRequest(Always, name, "a/k", Some(current)))
      // A marker over versions is not expired, and gets no other marker over it
      _ <- runIn(3, name)
      again <- versionsOf(name)
    yield
      assert(archived.expiration.isEmpty && got.info.expiration.isEmpty)
      assert(named.expiration == rules.expirationOf("a/k", named.size, named.tags, named.lastModified))
      assert(named.expiration.isDefined && kept.expiration.isEmpty)
      assert(early == Vector(objectAt("a/k", current), objectAt("a/k", old), objectAt("b/k", other)))
      val made = gone.marker.getOrElse(fail("the missing key names no marker"))
      assert(made != VersionIds.Null)
      assert(after == markerAt("a/k", made) +: early)
      assert(again == after)
      val owners = listed.versions.collect { case m: ListedVersion.Marker => m.owner }
      assert(owners == Vector(owner))

  versioned("what a run expires is noncurrent, and then a marker alone, only for later runs"):
    val rules = LifecycleConfiguration(Vector(expiring("a/").rules.head, noncurrent()))
    for
      b <- enabledBucket()
      _ <- putRules(b, rules)
      old <- putId(b, "a/k")
      _ <- runIn(3, b)
      first <- versionsOf(b)
      _ <- runIn(6, b)
      second <- versionsOf(b)
    yield
      assert(first.size == 2 && first.head._3 && first(1) == objectAt("a/k", old))
      assert(second.isEmpty)

  versioned("noncurrent expiry keeps the current version and the newest NewerNoncurrentVersions of the others"):
    // Each version of one key its own content, some too large to be kept inline
    val contents = Vector.tabulate(5)(n => Array.fill(if n % 2 == 0 then 300 * 1024 else 10 + n)((n + 1).toByte))
    for
      b <- newBucket()
      // The null version, oldest of one key and newest noncurrent one of another
      _ <- put(b, "a/old-null")
      _ <- versioning(b, BucketVersioning.Enabled)
      oldNull <- putIds(b, "a/old-null", 3)
      older <- putIds(b, "a/new-null", 2)
      _ <- versioning(b, BucketVersioning.Suspended)
      _ <- put(b, "a/new-null")
      _ <- versioning(b, BucketVersioning.Enabled)
      newest <- putId(b, "a/new-null")
      five <- oneAfterAnother(contents)(data => putBytes(b, "a/five", data).map(_.versionId.getOrElse(fail("no id"))))
      under <- putIds(b, "a/marker-under", 2)
      among <- mark(b, "a/marker-under")
      over <- putIds(b, "a/marker-under", 2)
      marked <- putIds(b, "a/marked", 3)
      top <- mark(b, "a/marked")
      other <- putIds(b, "b/five", 5)
      _ <- putRules(b, LifecycleConfiguration(Vector(noncurrent(newer = Some(2)))))
      before <- versionsOf(b)
      _ <- runIn(0, b)
      early <- versionsOf(b)
      _ <- runIn(3, b)
      _ <- settle()
      after <- versionsOf(b)
      // What is kept reads as it was written, and what is gone is not there
      read <- oneAfterAnother(five.drop(2)): id =>
        backend.getObject(GetObjectRequest(Always, b, "a/five", versionId = Some(id))).flatMap(bodyOf)
      _ <- oneAfterAnother(five.take(2)): id =>
        failure[S3Error.NoSuchVersion](backend.headObject(HeadObjectRequest(Always, b, "a/five", Some(id))))
      _ <- runIn(3, b)
      again <- versionsOf(b)
    yield
      assert(read.zip(contents.drop(2)).forall(_.sameElements(_)))
      def objects(key: String, ids: String*) = ids.toVector.map(objectAt(key, _))
      assert(early == before && before.size == 27)
      assert(after ==
        objects("a/five", five(4), five(3), five(2)) ++
          (markerAt("a/marked", top) +: objects("a/marked", marked(2), marked(1))) ++
          (objects("a/marker-under", over(1), over(0)) :+ markerAt("a/marker-under", among)) ++
          objects("a/new-null", newest, VersionIds.Null, older(1)) ++
          objects("a/old-null", oldNull(2), oldNull(1), oldNull(0)) ++
          objects("b/five", other.reverse*))
      assert(again == after)
      assert(under.forall(id => !after.exists(_._2 == id)))

  versioned("noncurrent expiry without NewerNoncurrentVersions removes every noncurrent version, markers too"):
    for
      b <- newBucket()
      _ <- put(b, "a/null")
      _ <- versioning(b, BucketVersioning.Enabled)
      current <- putId(b, "a/null")
      _ <- putId(b, "a/under")
      _ <- mark(b, "a/under")
      over <- putId(b, "a/under")
      _ <- putIds(b, "a/marked", 2)
      top <- mark(b, "a/marked")
      kept <- putIds(b, "b/two", 2)
      _ <- putRules(b, LifecycleConfiguration(Vector(noncurrent())))
      _ <- runIn(3, b)
      after <- versionsOf(b)
    yield assert(after == Vector(markerAt("a/marked", top), objectAt("a/null", current), objectAt("a/under", over),
      objectAt("b/two", kept(1)), objectAt("b/two", kept(0))))

  versioned("noncurrent expiry goes by each version's tags and size, and counts as newer those it does not match"):
    val tagged = ObjectTags.stored(Seq("t" -> "v"))
    val filters = Seq(
      "a tag" -> LifecycleFilter(tags = Vector("t" -> "v")),
      "a size" -> LifecycleFilter(sizeGreaterThan = Some(4)))
    oneAfterAnother(filters): (name, filter) =>
      def matching(b: String, key: String) = putId(b, key, "1234567890", tagged)
      def unmatched(b: String, key: String) = putId(b, key, "1234")
      for
        b <- enabledBucket()
        _ <- matching(b, "k")
        second <- unmatched(b, "k")
        third <- matching(b, "k")
        current <- matching(b, "k")
        // A marker has no tags and no size, so it stays, and counts as newer
        _ <- matching(b, "marked")
        among <- mark(b, "marked")
        over <- unmatched(b, "marked")
        _ <- putRules(b, LifecycleConfiguration(Vector(noncurrent(newer = Some(1), filter = filter))))
        _ <- runIn(3, b)
        after <- versionsOf(b)
      yield assert(after == Vector(objectAt("k", current), objectAt("k", third), objectAt("k", second),
        objectAt("marked", over), markerAt("marked", among)), name)
    .map(_ => succeed)

  versioned("noncurrent expiry counts the newer versions as they were before the run removed any"):
    val rules = LifecycleConfiguration(Vector(
      noncurrent(filter = LifecycleFilter(sizeGreaterThan = Some(4))).copy(id = "large"),
      noncurrent(newer = Some(2), filter = LifecycleFilter()).copy(id = "all but two")))
    for
      b <- enabledBucket()
      _ <- putId(b, "k", "1")
      middle <- putId(b, "k", "2")
      _ <- putId(b, "k", "large one")
      current <- putId(b, "k", "4")
      _ <- putRules(b, rules)
      _ <- runIn(3, b)
      after <- versionsOf(b)
    // The oldest has two newer ones when the run begins, though one of them goes in it
    yield assert(after == Vector(objectAt("k", current), objectAt("k", middle)))

  versioned("a current marker goes in the same run as the last version under it"):
    val rules = LifecycleConfiguration(Vector(noncurrent(),
      LifecycleRule("marker", enabled = true, LifecycleFilter(Some("a/")), Some(ExpiredDeleteMarker(true)))))
    for
      b <- newBucket()
      _ <- put(b, "a/null")
      _ <- versioning(b, BucketVersioning.Enabled)
      nullMarker <- mark(b, "a/null")
      version <- putId(b, "a/gone")
      over <- mark(b, "a/gone")
      _ <- mark(b, "a/lone")
      _ <- putId(b, "a/object")
      current <- putId(b, "a/object")
      other <- putId(b, "b/marked")
      top <- mark(b, "b/marked")
      lone <- mark(b, "b/lone")
      _ <- putRules(b, rules)
      // ExpiredObjectDeleteMarker removes a marker alone at once
      _ <- runIn(0, b)
      early <- versionsOf(b)
      _ <- runIn(3, b)
      after <- versionsOf(b)
    yield
      val others = Vector(markerAt("b/lone", lone), markerAt("b/marked", top), objectAt("b/marked", other))
      assert(early.filter(_._1 != "a/object") ==
        Vector(markerAt("a/gone", over), objectAt("a/gone", version), markerAt("a/null", nullMarker),
          objectAt("a/null", VersionIds.Null)) ++ others)
      assert(after == objectAt("a/object", current) +: others)

  versioned("Days, Date and ExpiredObjectDeleteMarker remove a marker alone, and leave one over a version"):
    val past = Date(Instant.parse("2020-01-01T00:00:00Z"))
    val everything = LifecycleFilter(Some("a/"))
    // Each with whether the marker alone is there after a run now, and after one in 3 days
    val cases = Seq(
      ("days", everything, Days(1), true, false),
      ("a date passed", everything, past, false, false),
      ("expired markers", everything, ExpiredDeleteMarker(true), false, false),
      ("markers not expired", everything, ExpiredDeleteMarker(false), true, true),
      ("a tag", LifecycleFilter(Some("a/"), tags = Vector("t" -> "v")), Days(1), true, true),
      ("a size", LifecycleFilter(Some("a/"), sizeLessThan = Some(10)), past, true, true))
    oneAfterAnother(cases): (name, filter, expiration, early, late) =>
      for
        b <- enabledBucket()
        version <- putId(b, "a/over")
        over <- mark(b, "a/over")
        lone <- mark(b, "a/lone")
        // A marker over a marker: the older one is a version left under it
        first <- mark(b, "a/two")
        second <- mark(b, "a/two")
        other <- mark(b, "b/lone")
        _ <- putRules(b, ruleOf(filter, expiration))
        _ <- runIn(0, b)
        now <- versionsOf(b)
        _ <- runIn(3, b)
        after <- versionsOf(b)
      yield
        def left(there: Boolean) = Vector(markerAt("a/lone", lone)).filter(_ => there) ++
          Vector(markerAt("a/over", over), objectAt("a/over", version), markerAt("a/two", second),
            markerAt("a/two", first), markerAt("b/lone", other))
        assert(now == left(early), name)
        assert(after == left(late), name)
    .map(_ => succeed)

  versioned("when Suspended a run replaces the null version with a null marker, and keeps those with an id"):
    for
      b <- newBucket()
      _ <- put(b, "a/null")
      _ <- put(b, "a/over-null")
      _ <- put(b, "b/null")
      _ <- versioning(b, BucketVersioning.Enabled)
      // Over this one an archived null version, which a delete when Suspended removes
      id <- putId(b, "a/over-null")
      under <- putId(b, "a/under-null")
      _ <- versioning(b, BucketVersioning.Suspended)
      _ <- put(b, "a/under-null")
      _ <- putRules(b, expiring("a/"))
      _ <- runIn(3, b)
      after <- versionsOf(b)
      _ <- failure[S3Error.DeleteMarkerRead](
        backend.headObject(HeadObjectRequest(Always, b, "a/null", Some(VersionIds.Null))))
    yield assert(after == Vector(markerAt("a/null", VersionIds.Null), markerAt("a/over-null", VersionIds.Null),
      objectAt("a/over-null", id), markerAt("a/under-null", VersionIds.Null), objectAt("a/under-null", under),
      objectAt("b/null", VersionIds.Null)))
