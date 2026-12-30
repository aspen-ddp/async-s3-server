package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.time.{Duration, Instant, ZoneOffset}
import java.time.temporal.ChronoUnit

/** How a retention holds: governance may be bypassed by who has the right, compliance by no one. */
enum RetentionMode(val name: String):
  case Governance extends RetentionMode("GOVERNANCE")
  case Compliance extends RetentionMode("COMPLIANCE")

/** A version is kept until `until`, in whole milliseconds. */
final case class ObjectRetention(mode: RetentionMode, until: Instant)

/** A hold without an end, which keeps a version while it is on. */
enum LegalHold(val name: String):
  case On extends LegalHold("ON")
  case Off extends LegalHold("OFF")

/** The lock of a version, or the one a write asks for. A `hold` of `None` was never set. */
final case class ObjectLock(retention: Option[ObjectRetention] = scala.None, hold: Option[LegalHold] = scala.None)

object ObjectLock:
  /** No retention, and no hold ever set. */
  val None: ObjectLock = ObjectLock()

/** How long a default retention lasts. */
enum RetentionPeriod:
  case Days(count: Int)
  case Years(count: Int)

/** The retention a bucket gives each new version that asks for none. */
final case class DefaultRetention(mode: RetentionMode, period: RetentionPeriod):
  /** That of a version made at `created`: a day is 24 hours, a year a calendar year in UTC. */
  def from(created: Instant): ObjectRetention =
    val until = period match
      case RetentionPeriod.Days(count) => created.plus(Duration.ofDays(count))
      case RetentionPeriod.Years(count) => created.atOffset(ZoneOffset.UTC).plusYears(count).toInstant
    ObjectRetention(mode, until.truncatedTo(ChronoUnit.MILLIS))

/** The Object Lock settings of a bucket that has it on. */
final case class ObjectLockConfiguration(default: Option[DefaultRetention] = None)

/** Whether the caller may bypass governance and asked to, by the bucket's access. */
type BypassGovernance = BucketAccess => Boolean

/** The rules of Object Lock, the same for every backend. */
object ObjectLockRules:

  /** Whether a version with `lock` may not be destroyed at `now`, by a request that bypasses governance or not. */
  def protects(lock: ObjectLock, now: Instant, bypass: Boolean): Boolean =
    lock.hold.contains(LegalHold.On) || lock.retention.exists: r =>
      r.until.isAfter(now) && (r.mode == RetentionMode.Compliance || !bypass)

  /** Whether a version that has the retention `held` may be given `asked`: `InvalidArgument` if the date asked for is
    * not after `now`; `AccessDenied` if a retention in force would be shortened, or change its mode, without the right
    * to. Governance may with `bypass`, compliance never.
    */
  def takesRetention(held: Option[ObjectRetention], asked: ObjectRetention, now: Instant,
    bypass: Boolean): Either[S3Error, Unit] =
    if !asked.until.isAfter(now) then
      Left(S3Error.InvalidArgument("The retain until date must be in the future"))
    else
      val taken = held.filter(_.until.isAfter(now)).forall: h =>
        (asked.mode == h.mode && !asked.until.isBefore(h.until)) || (h.mode == RetentionMode.Governance && bypass)
      Either.cond(taken, (), S3Error.AccessDenied())

  /** The lock of a version made at `created` by a write that asks for `asked`, in a bucket with the settings `bucket`:
    * the retention asked for, else the bucket's default, and the hold asked for.
    */
  def onWrite(asked: ObjectLock, bucket: Option[ObjectLockConfiguration], created: Instant): ObjectLock =
    asked.copy(retention = asked.retention.orElse(bucket.flatMap(_.default).map(_.from(created))))
