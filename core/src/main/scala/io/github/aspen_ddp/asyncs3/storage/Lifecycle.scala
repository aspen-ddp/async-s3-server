package io.github.aspen_ddp.asyncs3.storage

import java.time.Instant
import scala.concurrent.duration.*

/** A bucket's lifecycle rules, in the order given. What they say of an object or upload is judged here alone, for every
  * backend.
  *
  * `day` is how long a day of a rule lasts, one day but in tests, and at least 1 ms. Midnight is then a multiple of it
  * since the epoch.
  *
  * An action of less than a day, which no request can ask for, does nothing: a stored record that lost its number reads
  * as 0, and must not delete data.
  */
final case class LifecycleConfiguration(rules: Vector[LifecycleRule]):

  /** The earliest expiry of an object, by the enabled rules that match it; of equal ones the first rule's */
  def expirationOf(key: String, size: Long, tags: ObjectTags, lastModified: Instant,
                   day: FiniteDuration = 1.day): Option[ObjectExpiration] =
    earliest:
      for
        rule <- rules
        if rule.enabled && rule.filter.matches(key, size, tags)
        at <- rule.expiration.flatMap:
          case LifecycleExpiration.Days(days) if days >= 1 => Some(midnightAfter(lastModified, days, day))
          case LifecycleExpiration.Date(date) => Some(date)
          case _ => None
      yield ObjectExpiration(at, rule.id)

  /** When an upload begun at `initiated` is to be aborted */
  def abortOf(key: String, initiated: Instant, day: FiniteDuration = 1.day): Option[ObjectExpiration] =
    earliest:
      for
        rule <- rules
        if rule.enabled && rule.filter.matchesUpload(key)
        days <- rule.abortUploadsAfterDays
        if days >= 1
      yield ObjectExpiration(midnightAfter(initiated, days, day), rule.id)

  /** The prefixes of the enabled rules with Days or Date, none being a prefix of another; `Vector("")`: every key */
  def expiringPrefixes: Vector[String] =
    outermost:
      for
        rule <- rules
        if rule.enabled && rule.expiration.exists:
          case LifecycleExpiration.Days(days) => days >= 1
          case LifecycleExpiration.Date(_) => true
          case LifecycleExpiration.ExpiredDeleteMarker(_) => false
      yield rule.filter.prefix.getOrElse("")

  /** The same of the enabled rules that abort uploads */
  def abortingPrefixes: Vector[String] =
    outermost:
      for
        rule <- rules
        if rule.enabled && rule.abortUploadsAfterDays.exists(_ >= 1) && rule.filter.holdsForUploads
      yield rule.filter.prefix.getOrElse("")

  /** `time` plus the days, rounded up to the next midnight; exactly midnight is rounded up too */
  private def midnightAfter(time: Instant, days: Int, day: FiniteDuration): Instant =
    val length = day.toMillis
    Instant.ofEpochMilli((Math.floorDiv(time.toEpochMilli, length) + 1 + days) * length)

  private def earliest(expirations: Vector[ObjectExpiration]): Option[ObjectExpiration] =
    expirations.minByOption(_.at)

  private def outermost(prefixes: Vector[String]): Vector[String] =
    prefixes.distinct.sorted(using Listing.Utf8Order).foldLeft(Vector.empty[String]): (kept, prefix) =>
      if kept.lastOption.exists(prefix.startsWith) then kept else kept :+ prefix

/** One lifecycle rule. */
final case class LifecycleRule(
  id: String,
  enabled: Boolean,
  filter: LifecycleFilter,
  expiration: Option[LifecycleExpiration] = None,
  abortUploadsAfterDays: Option[Int] = None,
  noncurrentExpiration: Option[NoncurrentExpiration] = None)

/** What a rule applies to: every condition given must hold, and the sizes are exclusive bounds.
  *
  * `inRule`: the prefix was given in the rule itself, the old form, and is shown there
  */
final case class LifecycleFilter(
  prefix: Option[String] = None,
  tags: Vector[(String, String)] = Vector.empty,
  sizeGreaterThan: Option[Long] = None,
  sizeLessThan: Option[Long] = None,
  inRule: Boolean = false):

  private[storage] def matches(key: String, size: Long, objectTags: ObjectTags): Boolean =
    matchesPrefix(key) && tags.forall(objectTags.entries.contains) &&
      sizeGreaterThan.forall(size > _) && sizeLessThan.forall(size < _)

  /** False with a condition on tags or size, which cannot be judged of an upload: what it cannot judge it leaves */
  private[storage] def holdsForUploads: Boolean =
    tags.isEmpty && sizeGreaterThan.isEmpty && sizeLessThan.isEmpty

  private[storage] def matchesUpload(key: String): Boolean = holdsForUploads && matchesPrefix(key)

  private def matchesPrefix(key: String): Boolean = prefix.forall(key.startsWith)

enum LifecycleExpiration:
  case Days(days: Int)
  case Date(date: Instant)
  case ExpiredDeleteMarker(value: Boolean)

/** What a rule says of versions that are no longer current, which expires no object. */
final case class NoncurrentExpiration(days: Int, newerVersions: Option[Int])

/** When an object expires or an upload is aborted, and the id of the rule that says so */
final case class ObjectExpiration(at: Instant, ruleId: String)
