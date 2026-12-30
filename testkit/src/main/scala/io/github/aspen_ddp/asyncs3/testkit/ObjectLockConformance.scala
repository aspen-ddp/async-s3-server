package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.time.{Duration as JavaDuration, Instant, ZoneOffset}
import java.time.temporal.ChronoUnit
import java.util.concurrent.{CompletableFuture, TimeUnit}
import org.scalatest.Assertion
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success}

/** Object Lock: a bucket's configuration, the retention and legal hold of each version, and that no delete and no
  * lifecycle run destroys a version against them. A backend that keeps no locks has `keepsLocks` false, which cancels
  * these tests and runs, instead, those that it refuses every request that asks for one.
  *
  * The backend may judge a lock by a clock of its own, whatever time a lifecycle run is given: what a run must keep is
  * locked for years, beyond any time a run here is given.
  */
trait ObjectLockConformance extends CopyConformance:
  import RetentionMode.{Compliance, Governance}

  private def locking(name: String)(body: => Future[Assertion]): Unit =
    conformance(name):
      assume(keepsLocks, "The backend keeps no locks")
      body

  /** A test of a backend that keeps no locks */
  private def unlocking(name: String)(body: => Future[Assertion]): Unit =
    conformance(name):
      assume(!keepsLocks, "The backend keeps locks")
      body

  private val Bypassing: BypassGovernance = _ => true
  private val Not: BypassGovernance = _ => false

  private def inDays(days: Int): Instant =
    Instant.now().truncatedTo(ChronoUnit.MILLIS).plus(days, ChronoUnit.DAYS)

  private val OnHold = ObjectLock(hold = Some(LegalHold.On))

  private def retained(mode: RetentionMode, until: Instant = inDays(3650)): ObjectLock =
    ObjectLock(Some(ObjectRetention(mode, until)))

  /** Completes once `time` is past by a tenth of a second. It blocks no thread. */
  private def past(time: Instant): Future[Unit] =
    val passed = Promise[Unit]()
    val wait = math.max(JavaDuration.between(Instant.now(), time).toMillis, 0) + 100
    CompletableFuture.delayedExecutor(wait, TimeUnit.MILLISECONDS).execute(() => passed.success(()))
    passed.future

  /** A fresh bucket of `owner` with Object Lock */
  private def lockBucketOf(owner: AccountId): Future[String] =
    val name = uniqueBucket()
    backend.createBucket(CreateBucketRequest(name, owner, objectLock = true)).map(_ => name)

  private def lockBucket(): Future[String] = newAccount().flatMap(lockBucketOf)

  private def versioning(bucket: String): Future[Option[BucketVersioning]] =
    backend.getBucketVersioning(GetBucketVersioningRequest(Always, bucket))

  private def version(bucket: String, state: BucketVersioning): Future[Unit] =
    backend.putBucketVersioning(PutBucketVersioningRequest(Always, bucket, state))

  private def configured(bucket: String): Future[Option[ObjectLockConfiguration]] =
    backend.getObjectLockConfiguration(GetObjectLockConfigurationRequest(Always, bucket))

  private def configure(bucket: String, default: Option[DefaultRetention]): Future[Unit] =
    backend.putObjectLockConfiguration(
      PutObjectLockConfigurationRequest(Always, bucket, ObjectLockConfiguration(default)))

  /** The access that the backend shows a check */
  private def access(bucket: String): Future[BucketAccess] =
    @volatile var seen = Option.empty[BucketAccess]
    val authorize: Authorize = access =>
      seen = Some(access)
      Right(())
    backend.headBucket(HeadBucketRequest(authorize, bucket)).map(_ => seen.getOrElse(fail("no check was asked")))

  private def putLocked(bucket: String, key: String, lock: ObjectLock = ObjectLock.None,
    text: String = "data"): Future[ObjectInfo] =
    val data = bytes(text)
    backend.putObject(PutObjectRequest(Always, bucket, key, data.length.toLong, ByteStream(data),
      Future.successful(digestsOf(data)), ObjectOwner, lock = lock))

  private def idOf(info: ObjectInfo): String = info.versionId.getOrElse(fail("a write answered no version id"))

  private def putId(bucket: String, key: String, lock: ObjectLock = ObjectLock.None): Future[String] =
    putLocked(bucket, key, lock).map(idOf)

  private def copy(bucket: String, from: String, to: String, lock: ObjectLock = ObjectLock.None,
    id: Option[String] = None): Future[ObjectInfo] =
    backend.copyObject(CopyObjectRequest(Always, Always, bucket, to, CopySource(bucket, from, id), ObjectOwner,
      lock = lock))

  /** An upload of one part, begun with `lock`; `before` runs before it is completed */
  private def uploaded(bucket: String, key: String, lock: ObjectLock = ObjectLock.None)(
    before: => Future[Unit]): Future[ObjectInfo] =
    for
      begun <- backend.createMultipartUpload(CreateUploadRequest(Always, bucket, key, ObjectOwner, lock = lock))
      sent <- part(bucket, key, begun.uploadId, 1, bytes("part"))
      listed <- backend.listParts(ListPartsRequest(Always, bucket, key, begun.uploadId))
      _ <- before
      done <- completeUpload(bucket, key, begun.uploadId, sent)
    yield
      assert(begun.lock == lock && listed.upload.lock == lock)
      done

  private def head(bucket: String, key: String, id: Option[String] = None): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(Always, bucket, key, id))

  private def lockOf(bucket: String, key: String, id: Option[String] = None): Future[ObjectLock] =
    head(bucket, key, id).map(_.lock)

  private def retain(bucket: String, key: String, mode: RetentionMode, until: Instant, bypass: BypassGovernance = Not,
    id: Option[String] = None, authorize: Authorize = Always): Future[Option[String]] =
    backend.putObjectRetention(
      PutObjectRetentionRequest(authorize, bucket, key, ObjectRetention(mode, until), bypass, id))

  private def hold(bucket: String, key: String, hold: LegalHold, id: Option[String] = None,
    authorize: Authorize = Always): Future[Option[String]] =
    backend.putObjectLegalHold(PutObjectLegalHoldRequest(authorize, bucket, key, hold, id))

  private def delete(bucket: String, key: String, id: Option[String] = None, bypass: BypassGovernance = Not,
    condition: Option[DeleteCondition] = None): Future[DeleteResult] =
    backend.deleteObject(DeleteObjectRequest(Always, bucket, key, id, condition, bypass))

  private def deleteMany(bucket: String, bypass: BypassGovernance, ids: ObjectIdentifier*)
    : Future[Vector[Either[S3Error, DeleteResult]]] =
    backend.deleteObjects(DeleteObjectsRequest(_ => Always, bucket, ids.toVector, bypass)).map: results =>
      assert(results.map(_._1) == ids.toVector)
      results.map(_._2)

  private def denied(result: Either[S3Error, DeleteResult]): Boolean = result match
    case Left(_: S3Error.AccessDenied) => true
    case _ => false

  private def refused(f: Future[?]): Future[S3Error.AccessDenied] = failure[S3Error.AccessDenied](f)

  /** The ids of the versions of `key`, newest first */
  private def versionsOf(bucket: String, key: String): Future[Vector[String]] =
    backend.listObjectVersions(ListObjectVersionsRequest(Always, bucket, prefix = key)).map: page =>
      page.versions.collect:
        case ListedVersion.Object(info, _) if info.key == key => idOf(info)
        case ListedVersion.Marker(`key`, id, _, _, _) => id

  // The bucket

  locking("a bucket created with Object Lock has it and keeps versions, and every check is shown so"):
    for
      b <- lockBucket()
      config <- configured(b)
      state <- versioning(b)
      seen <- access(b)
      other <- newBucket()
      none <- configured(other)
      unseen <- access(other)
      never <- versioning(other)
    yield
      assert(config.contains(ObjectLockConfiguration()) && state.contains(BucketVersioning.Enabled) && seen.objectLock)
      assert(none.isEmpty && never.isEmpty && !unseen.objectLock)

  locking("Object Lock is turned on, its default replaced and removed, and it is never off again"):
    val defaults = Seq(DefaultRetention(Governance, RetentionPeriod.Days(1)),
      DefaultRetention(Compliance, RetentionPeriod.Years(100)),
      DefaultRetention(Compliance, RetentionPeriod.Days(36500)))
    for
      b <- newBucket()
      _ <- version(b, BucketVersioning.Enabled)
      before <- configured(b)
      _ <- oneAfterAnother(defaults.map(Some(_)) :+ None): default =>
        for
          _ <- configure(b, default)
          config <- configured(b)
          seen <- access(b)
        yield assert(config.contains(ObjectLockConfiguration(default)) && seen.objectLock)
    yield assert(before.isEmpty)

  locking("Object Lock needs versioning Enabled, and versioning is not suspended after it"):
    def refusedOn(b: String) =
      for
        _ <- failure[S3Error.InvalidBucketState](configure(b, None))
        config <- configured(b)
        seen <- access(b)
      yield assert(config.isEmpty && !seen.objectLock)
    for
      b <- newBucket()
      _ <- refusedOn(b)
      _ <- version(b, BucketVersioning.Suspended)
      _ <- refusedOn(b)
      _ <- version(b, BucketVersioning.Enabled)
      _ <- configure(b, None)
      _ <- failure[S3Error.InvalidBucketState](version(b, BucketVersioning.Suspended))
      state <- versioning(b)
      _ <- version(b, BucketVersioning.Enabled)
    yield assert(state.contains(BucketVersioning.Enabled))

  locking("Object Lock turned on and versioning suspended at once: one of the two is refused"):
    oneAfterAnother(1 to 5): _ =>
      for
        b <- newBucket()
        _ <- version(b, BucketVersioning.Enabled)
        both = Seq(configure(b, None), version(b, BucketVersioning.Suspended)).map(_.transform(Success(_)))
        outcomes <- Future.sequence(both)
        config <- configured(b)
        state <- versioning(b)
      yield
        val refusals = outcomes.count:
          case Failure(_: S3Error.InvalidBucketState) => true
          case _ => false
        assert(outcomes.count(_.isSuccess) == 1 && refusals == 1, outcomes)
        assert(config.isDefined == state.contains(BucketVersioning.Enabled))
    .map(_ => succeed)

  locking("the configuration of a missing bucket is NoSuchBucket, and a refused call changes nothing"):
    val no: Authorize = _ => Left(S3Error.AccessDenied())
    val missing = uniqueBucket()
    for
      _ <- failure[S3Error.NoSuchBucket](configured(missing))
      _ <- failure[S3Error.NoSuchBucket](configure(missing, None))
      b <- lockBucket()
      _ <- refused(backend.getObjectLockConfiguration(GetObjectLockConfigurationRequest(no, b)))
      _ <- refused(backend.putObjectLockConfiguration(PutObjectLockConfigurationRequest(no, b,
        ObjectLockConfiguration(Some(DefaultRetention(Governance, RetentionPeriod.Days(1)))))))
      config <- configured(b)
    yield assert(config.contains(ObjectLockConfiguration()))

  // What a new version gets

  locking("a PUT, a copy and a Complete give their version the lock asked for"):
    val locks = Seq(ObjectLock.None, OnHold, ObjectLock(hold = Some(LegalHold.Off)), retained(Governance),
      retained(Compliance).copy(hold = Some(LegalHold.On)))
    for
      b <- lockBucket()
      _ <- putLocked(b, "source")
      _ <- oneAfterAnother(locks): lock =>
        for
          put <- putLocked(b, "put", lock)
          copied <- copy(b, "source", "copy", lock)
          completed <- uploaded(b, "upload", lock)(Future.unit)
          stored <- oneAfterAnother(Seq("put", "copy", "upload"))(lockOf(b, _))
          got <- backend.getObject(GetObjectRequest(Always, b, "put"))
          _ = got.body.cancel()
        yield
          assert((Seq(put, copied, completed).map(_.lock) ++ stored).forall(_ == lock), lock)
          assert(got.info.lock == lock)
    yield succeed

  locking("the bucket's default is counted from each new version, unless its write names a retention"):
    val days = DefaultRetention(Governance, RetentionPeriod.Days(3))
    val years = DefaultRetention(Compliance, RetentionPeriod.Years(1))
    val named = retained(Governance, inDays(1))
    def defaulted(info: ObjectInfo, mode: RetentionMode, until: Instant) =
      assert(info.lock.retention.contains(ObjectRetention(mode, until)))
    for
      b <- lockBucket()
      old <- putId(b, "k")
      _ <- configure(b, Some(days))
      put <- putLocked(b, "k")
      copied <- copy(b, "k", "copy")
      held <- putLocked(b, "held", OnHold)
      own <- putLocked(b, "own", named)
      // The default at the Complete is the one that counts
      completed <- uploaded(b, "upload")(configure(b, Some(years)))
      ownUpload <- uploaded(b, "own-upload", named)(Future.unit)
      stored <- lockOf(b, "upload")
      _ <- configure(b, None)
      after <- putLocked(b, "k")
      before <- lockOf(b, "k", Some(old))
      kept <- lockOf(b, "k", put.versionId)
    yield
      for info <- Seq(put, copied, held) do defaulted(info, Governance, info.lastModified.plus(3, ChronoUnit.DAYS))
      assert(held.lock.hold.contains(LegalHold.On) && put.lock.hold.isEmpty)
      defaulted(completed, Compliance, completed.lastModified.atOffset(ZoneOffset.UTC).plusYears(1).toInstant)
      assert(stored == completed.lock)
      assert(own.lock == named && ownUpload.lock == named)
      assert(before == ObjectLock.None && after.lock == ObjectLock.None && kept == put.lock)

  locking("a copy never takes its source's lock, onto itself and of an old version neither"):
    val lock = retained(Compliance).copy(hold = Some(LegalHold.On))
    for
      b <- lockBucket()
      id <- putId(b, "k", lock)
      other <- copy(b, "k", "copy")
      restored <- copy(b, "k", "k", id = Some(id))
      source <- lockOf(b, "k", Some(id))
    yield assert(other.lock == ObjectLock.None && restored.lock == ObjectLock.None && source == lock)

  // Changes of a version's lock

  locking("a version's retention changes by the rules, for who may bypass governance and who may not"):
    val (sooner, at, later) = (inDays(3000), inDays(3300), inDays(3600))
    /** What a version has, what is asked, and whether that is taken without the bypass, and with it */
    val rows = Seq(
      (None, Governance, sooner, true, true),
      (None, Compliance, sooner, true, true),
      (Some(Governance), Governance, at, true, true),
      (Some(Governance), Governance, later, true, true),
      (Some(Compliance), Compliance, at, true, true),
      (Some(Compliance), Compliance, later, true, true),
      (Some(Governance), Governance, sooner, false, true),
      (Some(Governance), Compliance, sooner, false, true),
      (Some(Governance), Compliance, later, false, true),
      (Some(Compliance), Compliance, sooner, false, false),
      (Some(Compliance), Governance, sooner, false, false),
      (Some(Compliance), Governance, later, false, false))
    for
      b <- lockBucket()
      _ <- oneAfterAnother(for row <- rows; bypass <- Seq(false, true) yield (row, bypass)): (row, bypass) =>
        val (has, mode, until, plain, bypassing) = row
        val before = has.fold(ObjectLock.None)(retained(_, at))
        val asked = ObjectRetention(mode, until)
        for
          id <- putId(b, "k", before)
          change = retain(b, "k", mode, until, if bypass then Bypassing else Not)
          _ <- if (if bypass then bypassing else plain) then change.map(changed => assert(changed.contains(id), row))
            else refused(change)
          after <- lockOf(b, "k")
        yield
          assert(after == (if (if bypass then bypassing else plain) then ObjectLock(Some(asked)) else before),
            (row, bypass))
    yield succeed

  locking("a retention's date must be in the future, whatever the version has"):
    for
      b <- lockBucket()
      _ <- putLocked(b, "k")
      _ <- failure[S3Error.InvalidArgument](retain(b, "k", Governance, inDays(-1), Bypassing))
      none <- lockOf(b, "k")
      _ <- retain(b, "k", Governance, inDays(9))
      _ <- failure[S3Error.InvalidArgument](retain(b, "k", Governance, inDays(-1), Bypassing))
      kept <- lockOf(b, "k")
    yield assert(none == ObjectLock.None && kept.retention.isDefined)

  locking("a hold is set and lifted whatever the retention, and each change leaves all else of the version"):
    for
      b <- lockBucket()
      _ <- putLocked(b, "k", text = "one")
      made <- putLocked(b, "k", retained(Compliance), "two")
      _ <- putLocked(b, "k", text = "three")
      _ <- oneAfterAnother(Seq(LegalHold.Off, LegalHold.On, LegalHold.Off)): status =>
        for
          changed <- hold(b, "k", status, made.versionId)
          now <- head(b, "k", made.versionId)
        yield assert(changed == made.versionId && now == made.copy(lock = made.lock.copy(hold = Some(status))))
      later = inDays(3651)
      _ <- retain(b, "k", Compliance, later, id = made.versionId)
      now <- head(b, "k", made.versionId)
      ids <- versionsOf(b, "k")
      current <- content(b, "k")
      untouched <- lockOf(b, "k")
    yield
      assert(now == made.copy(lock = ObjectLock(Some(ObjectRetention(Compliance, later)), Some(LegalHold.Off))))
      assert(ids.size == 3 && made.versionId.contains(ids(1)) && current == "three" && untouched == ObjectLock.None)

  locking("changes of a lock fail as those of the tags: no bucket, key or version, a marker, no id, a refusal"):
    val until = inDays(10)
    def changes(b: String, key: String, id: Option[String], authorize: Authorize = Always) = Seq(
      () => retain(b, key, Governance, until, id = id, authorize = authorize),
      () => hold(b, key, LegalHold.On, id, authorize))
    def each[E <: S3Error : scala.reflect.ClassTag](b: String, key: String, id: Option[String] = None,
      authorize: Authorize = Always) =
      oneAfterAnother(changes(b, key, id, authorize))(call => failure[E](call()))
    for
      _ <- each[S3Error.NoSuchBucket](uniqueBucket(), "k")
      b <- lockBucket()
      _ <- each[S3Error.NoSuchKey](b, "k")
      made <- putId(b, "k")
      _ <- each[S3Error.AccessDenied](b, "k", authorize = _ => Left(S3Error.AccessDenied()))
      _ <- each[S3Error.NoSuchVersion](b, "k", Some("0" * 32))
      _ <- each[S3Error.InvalidArgument](b, "k", Some("x"))
      marker <- delete(b, "k")
      _ <- each[S3Error.NoSuchKey](b, "k")
      _ <- each[S3Error.DeleteMarkerRead](b, "k", marker.versionId)
      lock <- lockOf(b, "k", Some(made))
    yield assert(lock == ObjectLock.None)

  // Deletes

  locking("a version is destroyed by its id only if its lock lets it, by either delete call"):
    /** A lock, and whether it lets a delete pass without the bypass, and with it */
    val cases = Seq(
      (ObjectLock.None, true, true),
      (ObjectLock(hold = Some(LegalHold.Off)), true, true),
      (retained(Governance), false, true),
      (retained(Governance).copy(hold = Some(LegalHold.Off)), false, true),
      (retained(Compliance), false, false),
      (OnHold, false, false),
      (retained(Governance).copy(hold = Some(LegalHold.On)), false, false))
    for
      b <- lockBucket()
      each = for c <- cases; bypass <- Seq(false, true); many <- Seq(false, true) yield (c, bypass, many)
      _ <- oneAfterAnother(each):
        case ((lock, plain, bypassing), bypass, many) =>
          val clue = (lock, bypass, many)
          val passes = if bypass then bypassing else plain
          val asked = if bypass then Bypassing else Not
          for
            id <- putId(b, "k", lock)
            _ <-
              if many then
                deleteMany(b, asked, ObjectIdentifier("k", Some(id))).map: results =>
                  assert(if passes then results.head == Right(DeleteResult(Some(id))) else denied(results.head), clue)
              else if passes then delete(b, "k", Some(id), asked).map(r => assert(r == DeleteResult(Some(id)), clue))
              else refused(delete(b, "k", Some(id), asked))
            left <- versionsOf(b, "k")
          yield assert(left.contains(id) != passes, clue)
    yield succeed

  locking("whether governance is bypassed is asked of the bucket's access"):
    for
      owner <- newAccount()
      b <- lockBucketOf(owner)
      ids <- oneAfterAnother(1 to 2)(_ => putId(b, "k", retained(Governance)))
      other: BypassGovernance = _.owner != owner
      owners: BypassGovernance = access => access.owner == owner && access.objectLock
      _ <- refused(delete(b, "k", Some(ids(0)), other))
      single <- deleteMany(b, other, ObjectIdentifier("k", Some(ids(0))))
      _ <- refused(retain(b, "k", Governance, inDays(1), other))
      _ <- retain(b, "k", Governance, inDays(1), owners)
      _ <- delete(b, "k", Some(ids(0)), owners)
      many <- deleteMany(b, owners, ObjectIdentifier("k", Some(ids(1))))
      left <- versionsOf(b, "k")
    yield assert(denied(single.head) && many.head.isRight && left.isEmpty)

  locking("once its date has passed a retention protects no more, is still kept, and any other may follow"):
    val until = Instant.now().truncatedTo(ChronoUnit.MILLIS).plusMillis(retentionMargin.toMillis)
    for
      b <- lockBucket()
      ids <- oneAfterAnother(RetentionMode.values.toSeq)(mode => putId(b, "k", retained(mode, until)))
      _ <- oneAfterAnother(ids)(id => refused(delete(b, "k", Some(id))))
      _ <- past(until)
      lock <- lockOf(b, "k", Some(ids(1)))
      _ <- retain(b, "k", Governance, inDays(1), id = Some(ids(1)))
      changed <- lockOf(b, "k", Some(ids(1)))
      _ <- refused(delete(b, "k", Some(ids(1))))
      _ <- delete(b, "k", Some(ids(0)))
      left <- versionsOf(b, "k")
    yield
      assert(lock == retained(Compliance, until) && changed.retention.exists(_.mode == Governance))
      assert(left == Vector(ids(1)))

  locking("a plain delete puts a marker over a locked version, and removing that brings it back, lock and all"):
    val lock = retained(Compliance).copy(hold = Some(LegalHold.On))
    for
      b <- lockBucket()
      id <- putId(b, "k", lock)
      single <- delete(b, "k")
      many <- deleteMany(b, Not, ObjectIdentifier("k"))
      _ <- failure[S3Error.NoSuchKey](head(b, "k"))
      under <- lockOf(b, "k", Some(id))
      markers = Vector(many.head.fold(throw _, identity), single)
      _ <- oneAfterAnother(markers): marker =>
        assert(marker.deleteMarker)
        delete(b, "k", marker.versionId)
      back <- head(b, "k")
      _ <- failure[S3Error.BucketNotEmpty](backend.deleteBucket(DeleteBucketRequest(Always, b)))
    yield assert(under == lock && back.lock == lock && back.versionId.contains(id))

  locking("deleteObjects refuses each locked version alone, the current one or an old one, and deletes the others"):
    for
      b <- lockBucket()
      locked <- putId(b, "a", OnHold)
      free <- putId(b, "b")
      old <- oneAfterAnother(Seq(ObjectLock.None, retained(Compliance), ObjectLock.None))(putId(b, "c", _))
      current <- oneAfterAnother(Seq(ObjectLock.None, ObjectLock.None, OnHold))(putId(b, "d", _))
      ids = ObjectIdentifier("a", Some(locked)) +: ObjectIdentifier("b", Some(free)) +:
        (old.map(id => ObjectIdentifier("c", Some(id))) ++ current.map(id => ObjectIdentifier("d", Some(id))))
      results <- deleteMany(b, Bypassing, ids*)
      left <- oneAfterAnother(Seq("a", "b", "c", "d"))(versionsOf(b, _))
      // An old version that was kept is the current one, once those newer are gone
      promoted <- head(b, "c")
    yield
      assert(results.map(denied) == Vector(true, false, false, true, false, false, false, true), results)
      assert(results.zip(ids).forall((r, id) => denied(r) || r == Right(DeleteResult(id.versionId))))
      assert(left == Vector(Vector(locked), Vector(), Vector(old(1)), Vector(current(2))))
      assert(promoted.versionId.contains(old(1)) && promoted.lock.retention.exists(_.mode == Compliance))

  locking("a delete's condition is judged before the lock"):
    for
      b <- lockBucket()
      made <- putLocked(b, "k", OnHold)
      id = made.versionId
      (no, yes) = (Some(DeleteCondition(etag = Some("no"))), Some(DeleteCondition(etag = Some(made.etag))))
      _ <- failure[S3Error.PreconditionFailed](delete(b, "k", id, condition = no))
      _ <- refused(delete(b, "k", id, condition = yes))
      results <- deleteMany(b, Not, ObjectIdentifier("k", id, no), ObjectIdentifier("k", id, yes))
      _ <- head(b, "k")
    yield
      assert(results.head.left.toOption.exists(_.isInstanceOf[S3Error.PreconditionFailed]))
      assert(denied(results(1)))

  locking("a lock put on and a delete of the version at once: the version is locked or gone, never both"):
    for
      b <- lockBucket()
      _ <- oneAfterAnother(1 to 10): n =>
        for
          id <- putId(b, s"k$n")
          locked = hold(b, s"k$n", LegalHold.On, Some(id)).transform(Success(_))
          deleted = delete(b, s"k$n", Some(id)).transform(Success(_))
          l <- locked
          d <- deleted
          left <- versionsOf(b, s"k$n")
        yield
          val asOneAfterTheOther = (l, d) match
            case (Success(_), Failure(_: S3Error.AccessDenied)) => true
            case (Failure(_: (S3Error.NoSuchKey | S3Error.NoSuchVersion)), Success(_)) => true
            case _ => false
          assert(asOneAfterTheOther, (l, d))
          assert(left.contains(id) == l.isSuccess)
    yield succeed

  // Lifecycle runs

  locking("a lifecycle run keeps the old versions that are locked, and counts them among the newer ones"):
    val expire = LifecycleRule("old", enabled = true, LifecycleFilter(),
      noncurrentExpiration = Some(NoncurrentExpiration(1, Some(1))))
    for
      b <- lockBucket()
      // From the oldest: the last one is current, and the one before it the newest noncurrent one, kept by the rule
      a <- oneAfterAnother(
        Seq(ObjectLock.None, retained(Governance), ObjectLock.None, OnHold, ObjectLock.None, ObjectLock.None))(
        putId(b, "a", _))
      c <- oneAfterAnother(Seq(ObjectLock.None, OnHold, ObjectLock.None))(putId(b, "c", _))
      _ <- backend.putBucketLifecycle(PutBucketLifecycleRequest(Always, b, LifecycleConfiguration(Vector(expire))))
      run = () => runLifecycle(b, inDays(30)).getOrElse(cancel("The backend does no run"))
      _ <- run()
      _ <- settle()
      left <- oneAfterAnother(Seq("a", "c"))(versionsOf(b, _))
      _ <- hold(b, "a", LegalHold.Off, Some(a(3)))
      _ <- run()
      _ <- settle()
      after <- versionsOf(b, "a")
    yield
      assert(left == Vector(Vector(a(5), a(4), a(3), a(1)), Vector(c(2), c(1))))
      assert(after == Vector(a(5), a(4), a(1)))

  locking("a lifecycle run puts a marker over an expired current version that is locked"):
    val expire = LifecycleRule("all", enabled = true, LifecycleFilter(), Some(LifecycleExpiration.Days(1)))
    for
      b <- lockBucket()
      id <- putId(b, "k", retained(Compliance))
      _ <- backend.putBucketLifecycle(PutBucketLifecycleRequest(Always, b, LifecycleConfiguration(Vector(expire))))
      _ <- runLifecycle(b, inDays(30)).getOrElse(cancel("The backend does no run"))
      _ <- settle()
      _ <- failure[S3Error.NoSuchKey](head(b, "k"))
      lock <- lockOf(b, "k", Some(id))
    yield assert(lock.retention.isDefined)

  // A backend that keeps no locks

  unlocking("whatever asks for a lock is NotImplemented, and stores nothing"):
    val name = uniqueBucket()
    for
      owner <- newAccount()
      _ <- failure[S3Error.NotImplemented](backend.createBucket(CreateBucketRequest(name, owner, objectLock = true)))
      _ <- failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, name)))
      b <- newBucket()
      _ <- putLocked(b, "source")
      _ <- oneAfterAnother(Seq(OnHold, ObjectLock(hold = Some(LegalHold.Off)), retained(Governance))): lock =>
        val data = bytes("data")
        val body = RecordingStream(data)
        for
          _ <- failure[S3Error.NotImplemented](backend.putObject(PutObjectRequest(Always, b, "k", data.length.toLong,
            body, Future.successful(digestsOf(data)), ObjectOwner, lock = lock)))
          _ <- failure[S3Error.NotImplemented](copy(b, "source", "k", lock))
          _ <- failure[S3Error.NotImplemented](
            backend.createMultipartUpload(CreateUploadRequest(Always, b, "k", ObjectOwner, lock = lock)))
        yield assert(body.reads == 0 && body.cancelled)
      _ <- failure[S3Error.NotImplemented](configure(b, None))
      _ <- failure[S3Error.NotImplemented](retain(b, "source", Governance, inDays(1)))
      _ <- failure[S3Error.NotImplemented](hold(b, "source", LegalHold.On))
      config <- configured(b)
      _ <- failure[S3Error.NoSuchKey](head(b, "k"))
      uploads <- backend.listMultipartUploads(ListUploadsRequest(Always, b))
    yield assert(config.isEmpty && uploads.uploads.isEmpty)
