package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Requester
import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{BypassGovernance, LegalHold, ObjectLock, ObjectRetention, RetentionMode}
import java.time.Instant

/** The headers of Object Lock: whether a new bucket has it, the lock a write asks for and a read shows, and the bypass
  * of governance.
  */
object ObjectLockHeaders:
  private val BucketEnabled = "x-amz-bucket-object-lock-enabled"
  private val Mode = "x-amz-object-lock-mode"
  private val RetainUntil = "x-amz-object-lock-retain-until-date"
  private val Hold = "x-amz-object-lock-legal-hold"
  private val Bypass = "x-amz-bypass-governance-retention"

  /** Whether a new bucket is to have Object Lock: not without the header. A value that is neither `true` nor `false`,
    * in any case, is `InvalidArgument`: whoever sends it may take the bucket for one that locks.
    */
  def onNewBucket(headers: Headers): Either[S3Error, Boolean] =
    single(headers, BucketEnabled, _.toBooleanOption).map(_.getOrElse(false))

  /** The lock that a write asks for, `ObjectLock.None` without any of the headers. A mode without a date or a date
    * without a mode, a value that is none, two different ones, or a date that is not after `now` is `InvalidArgument`.
    */
  def asked(headers: Headers, now: Instant): Either[S3Error, ObjectLock] =
    for
      mode <- single(headers, Mode, text => RetentionMode.values.find(_.name == text))
      until <- single(headers, RetainUntil, LockDates.parse)
      hold <- single(headers, Hold, text => LegalHold.values.find(_.name == text))
      retention <- (mode, until) match
        case (Some(m), Some(at)) if at.isAfter(now) => Right(Some(ObjectRetention(m, at)))
        case (Some(_), Some(at)) =>
          Left(S3Error.InvalidArgument("The retain until date must be in the future",
            Some(RetainUntil -> LockDates.render(at))))
        case (None, None) => Right(None)
        case _ => Left(S3Error.InvalidArgument(s"$RetainUntil and $Mode must both be supplied"))
    yield ObjectLock(retention, hold)

  /** Whether `headers` ask to bypass governance and `requester` has the right to. From one without it the header counts
    * as not sent, as tools send it with plain deletes too.
    */
  def bypass(headers: Headers, requester: Requester): BypassGovernance =
    val asks = headers.get(Bypass).exists(_.trim.equalsIgnoreCase("true"))
    access => asks && Authorization.allows(requester, S3Action.BypassGovernanceRetention, access)

  /** The headers that show `lock`: none for what a version never had. */
  private[s3] def shown(lock: ObjectLock): Seq[(String, String)] =
    lock.retention.toSeq.flatMap(r => Seq(Mode -> r.mode.name, RetainUntil -> LockDates.render(r.until))) ++
      lock.hold.map(h => Hold -> h.name)

  private def single[A](headers: Headers, name: String, parse: String => Option[A]): Either[S3Error, Option[A]] =
    headers.getAll(name).map(_.trim).distinct match
      case Seq() => Right(None)
      case Seq(value) =>
        parse(value).map(Some(_)).toRight(S3Error.InvalidArgument(s"Invalid value for $name", Some(name -> value)))
      case values =>
        Left(S3Error.InvalidArgument(s"Different values of $name", Some(name -> values.mkString(", "))))
