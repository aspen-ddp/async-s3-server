package io.github.aspen_ddp.asyncs3.storage

import java.time.Instant
import scala.concurrent.duration.*

/** A bucket's lifecycle rules, in the order given. What they say of an object, an old version, a delete marker or an
  * upload is judged here alone, for every backend.
  *
  * `day` is how long a day of a rule lasts, one day but in tests, and at least 1 ms. Midnight is then a multiple of it
  * since the epoch.
  *
  * An action of less than a day, or keeping fewer than one newer version, which no request can ask for, does nothing: a
  * stored record that lost its number reads as 0, and must not delete data.
  */
final case class LifecycleConfiguration(rules: Vector[LifecycleRule]):

  /** The earliest expiry of an object, by the enabled rules that match it; of equal ones the first rule's */
  def expirationOf(key: String, size: Long, tags: ObjectTags, lastModified: Instant,
                   day: FiniteDuration = 1.day): Option[ObjectExpiration] =
    earliest:
      for
        rule <- rules
        if rule.enabled && rule.filter.matches(key, size, tags)
        at <- expiryByTime(rule, lastModified, day)
      yield ObjectExpiration(at, rule.id)

  /** When a current delete marker without older versions is removed: at once by ExpiredDeleteMarker(true), by Days and
    * Date as an object. A rule with a condition on tags or size never matches a marker */
  def markerExpirationOf(key: String, lastModified: Instant, day: FiniteDuration = 1.day): Option[ObjectExpiration] =
    earliest:
      for
        rule <- rules
        if rule.enabled && rule.filter.matchesByKey(key)
        at <- rule.expiration match
          case Some(LifecycleExpiration.ExpiredDeleteMarker(true)) => Some(lastModified)
          case _ => expiryByTime(rule, lastModified, day)
      yield ObjectExpiration(at, rule.id)

  /** When a version that stopped being current at `since`, `newer` noncurrent ones being newer, is removed. `content`:
    * size and tags, None for a marker */
  def noncurrentExpirationOf(key: String, content: Option[(Long, ObjectTags)], since: Instant, newer: Int,
                             day: FiniteDuration = 1.day): Option[ObjectExpiration] =
    earliest:
      for
        rule <- rules
        if rule.enabled && content.fold(rule.filter.matchesByKey(key))(rule.filter.matches(key, _, _))
        action <- rule.noncurrentExpiration
        if acts(action) && action.newerVersions.forall(newer >= _)
      yield ObjectExpiration(midnightAfter(since, action.days, day), rule.id)

  /** When an upload begun at `initiated` is to be aborted */
  def abortOf(key: String, initiated: Instant, day: FiniteDuration = 1.day): Option[ObjectExpiration] =
    earliest:
      for
        rule <- rules
        if rule.enabled && rule.filter.matchesByKey(key)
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
        if rule.enabled && rule.abortUploadsAfterDays.exists(_ >= 1) && rule.filter.holdsByKey
      yield rule.filter.prefix.getOrElse("")

  /** The prefixes of the enabled rules that remove delete markers */
  def markerPrefixes: Vector[String] =
    outermost:
      for
        rule <- rules
        if rule.enabled && rule.filter.holdsByKey && rule.expiration.exists:
          case LifecycleExpiration.Days(days) => days >= 1
          case LifecycleExpiration.Date(_) => true
          case LifecycleExpiration.ExpiredDeleteMarker(value) => value
      yield rule.filter.prefix.getOrElse("")

  /** The prefixes of the enabled rules that remove noncurrent versions */
  def noncurrentPrefixes: Vector[String] =
    outermost:
      for
        rule <- rules
        if rule.enabled && rule.noncurrentExpiration.exists(acts)
      yield rule.filter.prefix.getOrElse("")

  /** The largest `newerVersions` of the enabled rules, 0 without any */
  def mostNewerVersions: Int =
    rules.filter(_.enabled).flatMap(_.noncurrentExpiration).filter(acts).flatMap(_.newerVersions).maxOption.getOrElse(0)

  private def acts(action: NoncurrentExpiration): Boolean =
    action.days >= 1 && action.newerVersions.forall(_ >= 1)

  /** When the rule's Days or Date expire what was written at `written` */
  private def expiryByTime(rule: LifecycleRule, written: Instant, day: FiniteDuration): Option[Instant] =
    rule.expiration.flatMap:
      case LifecycleExpiration.Days(days) if days >= 1 => Some(midnightAfter(written, days, day))
      case LifecycleExpiration.Date(date) => Some(date)
      case _ => None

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

  /** False with a condition on tags or size, which cannot be judged of an upload or a delete marker, as neither has
    * any: what it cannot judge it leaves
    */
  private[storage] def holdsByKey: Boolean =
    tags.isEmpty && sizeGreaterThan.isEmpty && sizeLessThan.isEmpty

  /** Whether an upload or delete marker of `key` matches */
  private[storage] def matchesByKey(key: String): Boolean = holdsByKey && matchesPrefix(key)

  private def matchesPrefix(key: String): Boolean = prefix.forall(key.startsWith)

enum LifecycleExpiration:
  case Days(days: Int)
  case Date(date: Instant)
  case ExpiredDeleteMarker(value: Boolean)

/** What a rule says of versions that are no longer current, which expires no object. */
final case class NoncurrentExpiration(days: Int, newerVersions: Option[Int])

/** When an object expires or an upload is aborted, and the id of the rule that says so */
final case class ObjectExpiration(at: Instant, ruleId: String)
