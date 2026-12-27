package io.github.aspen_ddp.asyncs3.storage

import java.time.{Instant, ZoneOffset}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*

class LifecycleSuite extends AnyFunSuite:
  import LifecycleExpiration.{Date, Days, ExpiredDeleteMarker}

  private def instant(s: String): Instant = Instant.parse(s)

  private val Modified = instant("2014-01-15T10:30:00Z")

  private def rule(id: String = "r", enabled: Boolean = true, filter: LifecycleFilter = LifecycleFilter(),
                   expiration: Option[LifecycleExpiration] = Some(Days(1)), abortAfter: Option[Int] = None,
                   noncurrent: Option[NoncurrentExpiration] = None): LifecycleRule =
    LifecycleRule(id, enabled, filter, expiration, abortAfter, noncurrent)

  private def tagged(entries: (String, String)*): ObjectTags = ObjectTags.stored(entries)

  private def expiration(r: LifecycleRule, key: String = "k", size: Long = 1, tags: ObjectTags = ObjectTags.Empty,
                         modified: Instant = Modified, day: FiniteDuration = 1.day): Option[ObjectExpiration] =
    LifecycleConfiguration(Vector(r)).expirationOf(key, size, tags, modified, day)

  private def at(time: String, id: String = "r"): Option[ObjectExpiration] = Some(ObjectExpiration(instant(time), id))

  test("Days: the next midnight after the last modification plus the days"):
    assert(expiration(rule(expiration = Some(Days(3)))) == at("2014-01-19T00:00:00Z"))

  test("Days: a time of exactly midnight is rounded up"):
    val modified = instant("2014-01-15T00:00:00Z")
    assert(expiration(rule(), modified = modified) == at("2014-01-17T00:00:00Z"))

  test("Days: the last moment before midnight and the first after it"):
    assert(expiration(rule(), modified = instant("2014-01-14T23:59:59.999999999Z")) == at("2014-01-16T00:00:00Z"))
    assert(expiration(rule(), modified = instant("2014-01-15T00:00:00.000000001Z")) == at("2014-01-17T00:00:00Z"))

  test("Days: a time before 1970 is rounded up as any other"):
    assert(expiration(rule(), modified = instant("1969-12-30T12:00:00Z")) == at("1970-01-01T00:00:00Z"))

  test("Days: a shorter day has its midnights at its multiples since the epoch"):
    assert(expiration(rule(), modified = Instant.ofEpochSecond(1003), day = 10.seconds) ==
      Some(ObjectExpiration(Instant.ofEpochSecond(1020), "r")))

  test("Date: that instant for every object, whatever the day is"):
    val r = rule(expiration = Some(Date(instant("2015-01-01T00:00:00Z"))))
    for
      modified <- Seq(instant("2014-03-01T12:00:00Z"), instant("2020-03-01T12:00:00Z"))
      day <- Seq(1.day, 10.seconds)
    do assert(expiration(r, modified = modified, day = day) == at("2015-01-01T00:00:00Z"))

  test("Days of Int.MaxValue do not overflow"):
    val expires = expiration(rule(expiration = Some(Days(Int.MaxValue)))).get.at
    assert(expires.atZone(ZoneOffset.UTC).getYear > 5000000)
    assert(expires.isAfter(Modified))
    val upload = LifecycleConfiguration(Vector(rule(abortAfter = Some(Int.MaxValue)))).abortOf("k", Modified)
    assert(upload.get.at == expires)

  private def matches(filter: LifecycleFilter, key: String = "k", size: Long = 1,
                      tags: ObjectTags = ObjectTags.Empty): Boolean =
    expiration(rule(filter = filter), key, size, tags).isDefined

  test("a prefix"):
    val filter = LifecycleFilter(prefix = Some("logs/"))
    assert(matches(filter, key = "logs/") && matches(filter, key = "logs/a"))
    for key <- Seq("logs", "Logs/a", "a/logs/") do assert(!matches(filter, key = key), key)
    assert(matches(LifecycleFilter(prefix = Some(""))))

  test("a tag matches in key and value"):
    val filter = LifecycleFilter(tags = Vector("a" -> "1"))
    assert(matches(filter, tags = tagged("a" -> "1")) && matches(filter, tags = tagged("a" -> "1", "b" -> "2")))
    for tags <- Seq(ObjectTags.Empty, tagged("a" -> "2"), tagged("b" -> "1"), tagged("A" -> "1")) do
      assert(!matches(filter, tags = tags), tags)

  test("every tag of a filter must be there"):
    val filter = LifecycleFilter(tags = Vector("a" -> "1", "b" -> "2"))
    assert(matches(filter, tags = tagged("a" -> "1", "b" -> "2")))
    assert(!matches(filter, tags = tagged("a" -> "1")) && !matches(filter, tags = tagged("b" -> "2")))

  test("sizes are exclusive bounds"):
    val greater = LifecycleFilter(sizeGreaterThan = Some(2000))
    assert(matches(greater, size = 2001) && !matches(greater, size = 2000) && !matches(greater, size = 1999))
    val less = LifecycleFilter(sizeLessThan = Some(2000))
    assert(matches(less, size = 1999) && !matches(less, size = 2000) && !matches(less, size = 2001))

  test("the conditions of a filter must all hold"):
    val filter = LifecycleFilter(Some("a/"), Vector("t" -> "v"), Some(10), Some(20))
    val tags = tagged("t" -> "v")
    assert(matches(filter, "a/k", 15, tags))
    assert(!matches(filter, "b/k", 15, tags))
    assert(!matches(filter, "a/k", 15, ObjectTags.Empty))
    assert(!matches(filter, "a/k", 10, tags))
    assert(!matches(filter, "a/k", 20, tags))

  test("a disabled rule, ExpiredDeleteMarker and noncurrent versions expire nothing"):
    assert(expiration(rule(enabled = false)).isEmpty)
    for value <- Seq(true, false) do
      assert(expiration(rule(expiration = Some(ExpiredDeleteMarker(value)))).isEmpty)
    val noncurrent = rule(expiration = None, noncurrent = Some(NoncurrentExpiration(1, None)))
    assert(expiration(noncurrent).isEmpty)
    assert(expiration(rule(expiration = None, abortAfter = Some(1))).isEmpty)
    assert(expiration(rule(expiration = None)).isEmpty)
    assert(LifecycleConfiguration(Vector.empty).expirationOf("k", 1, ObjectTags.Empty, Modified).isEmpty)

  test("the earliest expiry counts, and of equal ones the first rule's"):
    val rules = Vector(rule("five", expiration = Some(Days(5))), rule("one"), rule("again"))
    assert(LifecycleConfiguration(rules).expirationOf("k", 1, ObjectTags.Empty, Modified) ==
      at("2014-01-17T00:00:00Z", "one"))

  test("abortOf counts from the upload's start, and ignores expiration"):
    val rules = Vector(
      rule("expires", expiration = Some(Days(1))),
      rule("five", expiration = None, abortAfter = Some(5)),
      rule("three", expiration = Some(Date(Modified)), abortAfter = Some(3)),
      rule("again", abortAfter = Some(3)),
      rule("off", enabled = false, abortAfter = Some(1)))
    val configuration = LifecycleConfiguration(rules)
    assert(configuration.abortOf("k", Modified) == at("2014-01-19T00:00:00Z", "three"))
    assert(configuration.abortOf("k", instant("2014-01-15T00:00:00Z")) == at("2014-01-19T00:00:00Z", "three"))
    assert(configuration.abortOf("k", Instant.ofEpochSecond(1003), 10.seconds) ==
      Some(ObjectExpiration(Instant.ofEpochSecond(1040), "three")))
    assert(LifecycleConfiguration(rules.take(1)).abortOf("k", Modified).isEmpty)

  test("an action of less than a day, as a stored record that lost its number, does nothing and adds no prefix"):
    for days <- Seq(0, -1, Int.MinValue) do
      val broken = rule("broken", expiration = Some(Days(days)), abortAfter = Some(days))
      val alone = LifecycleConfiguration(Vector(broken))
      assert(expiration(broken).isEmpty && alone.abortOf("k", Modified).isEmpty, days)
      assert(alone.expiringPrefixes.isEmpty && alone.abortingPrefixes.isEmpty, days)
      val both = LifecycleConfiguration(Vector(broken, rule("sound", abortAfter = Some(1))))
      assert(both.expirationOf("k", 1, ObjectTags.Empty, Modified) == at("2014-01-17T00:00:00Z", "sound"), days)
      assert(both.abortOf("k", Modified) == at("2014-01-17T00:00:00Z", "sound"), days)

  test("abortOf matches the prefix"):
    val configuration =
      LifecycleConfiguration(Vector(rule(filter = LifecycleFilter(prefix = Some("a/")), abortAfter = Some(1))))
    assert(configuration.abortOf("a/k", Modified).isDefined && configuration.abortOf("b/k", Modified).isEmpty)

  test("a rule with a tag or size condition aborts no upload, as neither can be judged of one"):
    for filter <- Seq(LifecycleFilter(tags = Vector("t" -> "v")), LifecycleFilter(sizeGreaterThan = Some(0)),
        LifecycleFilter(sizeLessThan = Some(10))) do
      val configuration = LifecycleConfiguration(Vector(rule(filter = filter, abortAfter = Some(1))))
      assert(configuration.abortOf("k", Modified).isEmpty, filter)
      assert(configuration.abortingPrefixes.isEmpty, filter)

  private def prefixed(prefix: String, enabled: Boolean = true,
                       expiration: Option[LifecycleExpiration] = Some(Days(1)),
                       abortAfter: Option[Int] = None): LifecycleRule =
    rule(enabled = enabled, filter = LifecycleFilter(prefix = Some(prefix)), expiration = expiration,
      abortAfter = abortAfter)

  test("expiringPrefixes: those of the enabled rules with Days or Date, none a prefix of another"):
    val rules = Vector(
      prefixed("a/b/"), prefixed("c", expiration = Some(Date(Modified))), prefixed("a/"), prefixed("a/"),
      prefixed("d", enabled = false), prefixed("e", expiration = Some(ExpiredDeleteMarker(true))),
      prefixed("f", expiration = None, abortAfter = Some(1)))
    assert(LifecycleConfiguration(rules).expiringPrefixes == Vector("a/", "c"))
    assert(LifecycleConfiguration(rules :+ rule()).expiringPrefixes == Vector(""))
    assert(LifecycleConfiguration(Vector.empty).expiringPrefixes.isEmpty)

  test("abortingPrefixes: those of the enabled rules that abort uploads"):
    val rules = Vector(
      prefixed("a/b/", abortAfter = Some(1)), prefixed("a/", expiration = None, abortAfter = Some(2)),
      prefixed("c"), prefixed("d", enabled = false, abortAfter = Some(1)))
    assert(LifecycleConfiguration(rules).abortingPrefixes == Vector("a/"))
    assert(LifecycleConfiguration(rules :+ rule(abortAfter = Some(1))).abortingPrefixes == Vector(""))
