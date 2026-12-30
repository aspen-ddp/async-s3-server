package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

class ObjectLockSuite extends AnyFunSuite:
  import ObjectLockRules.{onWrite, protects, takesConfiguration, takesRetention, takesVersioning}
  import RetentionMode.{Compliance, Governance}

  private val Now = Instant.parse("2030-06-01T12:00:00Z")
  private val Before = Now.minusMillis(1)
  private val After = Now.plusMillis(1)
  private val Later = Now.plusSeconds(3600)
  private val Sooner = Now.plusSeconds(60)

  private val Holds = Seq(None, Some(LegalHold.On), Some(LegalHold.Off))

  test("the names of modes and holds are S3's"):
    assert(RetentionMode.values.map(_.name).toSeq == Seq("GOVERNANCE", "COMPLIANCE"))
    assert(LegalHold.values.map(_.name).toSeq == Seq("ON", "OFF"))

  test("a version is protected by a hold that is on, or by a date still to come in its mode"):
    for until <- Seq(After, Now, Before); mode <- RetentionMode.values; bypass <- Seq(false, true); hold <- Holds do
      val lock = ObjectLock(Some(ObjectRetention(mode, until)), hold)
      val expected = hold.contains(LegalHold.On) || (until == After && (mode == Compliance || !bypass))
      assert(protects(lock, Now, bypass) == expected, (lock, bypass))

  test("without a retention only a hold that is on protects"):
    for bypass <- Seq(false, true); hold <- Holds do
      assert(protects(ObjectLock(hold = hold), Now, bypass) == hold.contains(LegalHold.On), (hold, bypass))
    assert(!protects(ObjectLock.None, Now, bypass = false))

  private def takes(held: Option[ObjectRetention], mode: RetentionMode, until: Instant, bypass: Boolean) =
    takesRetention(held, ObjectRetention(mode, until), Now, bypass)

  private val Denied = Left(S3Error.AccessDenied())

  test("any retention is taken where there is none, or one whose date has passed"):
    val passed = for mode <- RetentionMode.values.toSeq; until <- Seq(Now, Before) yield
      Some(ObjectRetention(mode, until))
    for held <- None +: passed; mode <- RetentionMode.values; bypass <- Seq(false, true) do
      assert(takes(held, mode, After, bypass) == Right(()), (held, mode, bypass))

  test("the same mode with the same date or a later one is always taken"):
    for mode <- RetentionMode.values; bypass <- Seq(false, true); until <- Seq(Sooner, Later) do
      assert(takes(Some(ObjectRetention(mode, Sooner)), mode, until, bypass) == Right(()), (mode, bypass, until))

  test("governance is shortened or made compliance only with bypass"):
    val held = Some(ObjectRetention(Governance, Sooner))
    for (mode, until) <- Seq(Governance -> After, Compliance -> After, Compliance -> Sooner, Compliance -> Later) do
      assert(takes(held, mode, until, bypass = false) == Denied, (mode, until))
      assert(takes(held, mode, until, bypass = true) == Right(()), (mode, until))

  test("compliance is never shortened nor made governance"):
    val held = Some(ObjectRetention(Compliance, Sooner))
    for bypass <- Seq(false, true);
        (mode, until) <- Seq(Compliance -> After, Governance -> After, Governance -> Sooner, Governance -> Later) do
      assert(takes(held, mode, until, bypass) == Denied, (mode, until, bypass))

  test("a date that is not after now is InvalidArgument whatever is held"):
    val helds = None +: (for mode <- RetentionMode.values.toSeq; until <- Seq(Before, Later) yield
      Some(ObjectRetention(mode, until)))
    for held <- helds; mode <- RetentionMode.values; bypass <- Seq(false, true); until <- Seq(Now, Before) do
      takes(held, mode, until, bypass) match
        case Left(_: S3Error.InvalidArgument) =>
        case other => fail(s"$held, $mode, $until, $bypass: $other")

  test("a default retention counts 24-hour days and calendar years in UTC"):
    val created = Instant.parse("2028-02-29T10:00:00Z")
    def from(period: RetentionPeriod) = DefaultRetention(Governance, period).from(created)
    assert(from(RetentionPeriod.Years(1)) == ObjectRetention(Governance, Instant.parse("2029-02-28T10:00:00Z")))
    assert(from(RetentionPeriod.Years(4)) == ObjectRetention(Governance, Instant.parse("2032-02-29T10:00:00Z")))
    assert(from(RetentionPeriod.Days(1)) == ObjectRetention(Governance, Instant.parse("2028-03-01T10:00:00Z")))
    assert(from(RetentionPeriod.Days(365)) == ObjectRetention(Governance, Instant.parse("2029-02-28T10:00:00Z")))

  test("a default retention's date is in whole milliseconds"):
    val created = Instant.parse("2030-01-01T00:00:00.123456789Z")
    val retention = DefaultRetention(Compliance, RetentionPeriod.Days(1)).from(created)
    assert(retention.until == Instant.parse("2030-01-02T00:00:00.123Z"))

  private val Default = DefaultRetention(Governance, RetentionPeriod.Days(2))
  private val Configured = Some(ObjectLockConfiguration(Some(Default)))

  test("a write gets the retention it asks for, else the bucket's default, and the hold it asks for"):
    val asked = Some(ObjectRetention(Compliance, Sooner))
    for hold <- Holds do
      assert(onWrite(ObjectLock(asked, hold), Configured, Now) == ObjectLock(asked, hold), hold)
      assert(onWrite(ObjectLock(hold = hold), Configured, Now) == ObjectLock(Some(Default.from(Now)), hold), hold)

  test("without a default a write gets only what it asks for"):
    for bucket <- Seq(None, Some(ObjectLockConfiguration())) do
      assert(onWrite(ObjectLock.None, bucket, Now) == ObjectLock.None, bucket)
      val held = ObjectLock(hold = Some(LegalHold.On))
      assert(onWrite(held, bucket, Now) == held, bucket)

  test("Object Lock is taken only where versioning is Enabled, and keeps it so"):
    def refused(result: Either[S3Error, Unit]) = result.left.toOption.exists(_.isInstanceOf[S3Error.InvalidBucketState])
    assert(takesConfiguration(Some(BucketVersioning.Enabled)) == Right(()))
    for versioning <- Seq(None, Some(BucketVersioning.Suspended)) do
      assert(refused(takesConfiguration(versioning)), versioning)
    for versioning <- BucketVersioning.values do
      assert(takesVersioning(objectLock = false, versioning) == Right(()), versioning)
    assert(takesVersioning(objectLock = true, BucketVersioning.Enabled) == Right(()))
    assert(refused(takesVersioning(objectLock = true, BucketVersioning.Suspended)))
