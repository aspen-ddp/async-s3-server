package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{DefaultRetention, LegalHold, ObjectLockConfiguration, ObjectRetention,
  RetentionMode, RetentionPeriod}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

class ObjectLockDocumentSuite extends AnyFunSuite:

  private val First = Instant.parse("2030-01-01T00:00:00Z")

  private val Namespace = """xmlns="http://s3.amazonaws.com/doc/2006-03-01/""""

  private def configuration(body: String) = ObjectLockConfigurationDocument.parse(body.getBytes(UTF_8))
  private def retention(body: String) = RetentionDocument.parse(body.getBytes(UTF_8))
  private def legalHold(body: String) = LegalHoldDocument.parse(body.getBytes(UTF_8))

  private val Enabled = "<ObjectLockEnabled>Enabled</ObjectLockEnabled>"

  private def locking(body: String) = s"<ObjectLockConfiguration $Namespace>$body</ObjectLockConfiguration>"

  private def withDefault(default: String) =
    locking(s"$Enabled<Rule><DefaultRetention>$default</DefaultRetention></Rule>")

  private val Governance = "<Mode>GOVERNANCE</Mode>"

  private def malformed(result: Either[S3Error, Any], clue: String): Unit = result match
    case Left(_: S3Error.MalformedXML) =>
    case other => fail(s"$clue: $other")

  test("a configuration without a Rule has no default"):
    assert(configuration(locking(Enabled)) == Right(ObjectLockConfiguration()))

  test("a configuration's default is a mode and days or years"):
    for mode <- RetentionMode.values;
        (element, period) <- Seq("<Days>1</Days>" -> RetentionPeriod.Days(1),
          "<Days>36500</Days>" -> RetentionPeriod.Days(36500), "<Years>1</Years>" -> RetentionPeriod.Years(1),
          "<Years>100</Years>" -> RetentionPeriod.Years(100)) do
      val expected = ObjectLockConfiguration(Some(DefaultRetention(mode, period)))
      assert(configuration(withDefault(s"<Mode>${mode.name}</Mode>$element")) == Right(expected))

  test("a period out of range is InvalidRetentionPeriod"):
    for period <- Seq("<Days>0</Days>", "<Days>-1</Days>", "<Days>36501</Days>", "<Years>0</Years>",
        "<Years>101</Years>", "<Days>99999999999999999999</Days>") do
      configuration(withDefault(Governance + period)) match
        case Left(_: S3Error.InvalidRetentionPeriod) =>
        case other => fail(s"$period: $other")

  test("any other configuration is MalformedXML"):
    for body <- Seq(
        "", "not XML", "<Other/>", locking(""), locking("<ObjectLockEnabled>Disabled</ObjectLockEnabled>"),
        locking("<ObjectLockEnabled/>"), locking("<Rule><DefaultRetention>" + Governance +
          "<Days>1</Days></DefaultRetention></Rule>"), locking(Enabled + Enabled), locking(Enabled + "<Rule/>"),
        locking(Enabled + "text"), locking(Enabled + "<Other/>"),
        withDefault(""), withDefault(Governance), withDefault("<Days>1</Days>"),
        withDefault(Governance + "<Days>1</Days><Years>1</Years>"),
        withDefault(Governance + "<Days>0</Days><Years>1</Years>"),
        withDefault(Governance + "<Days>1</Days><Days>1</Days>"),
        withDefault("<Mode>governance</Mode><Days>1</Days>"), withDefault("<Mode>governance</Mode><Days>0</Days>"),
        withDefault(Governance + "<Days>one</Days>"), withDefault(Governance + "<Days>1.5</Days>"),
        withDefault(Governance + "<Days/>"), withDefault(Governance + "<Days>1</Days><Other/>")) do
      malformed(configuration(body), body)

  test("a configuration is rendered as it parses"):
    val days = ObjectLockConfiguration(Some(DefaultRetention(RetentionMode.Compliance, RetentionPeriod.Days(7))))
    val years = ObjectLockConfiguration(Some(DefaultRetention(RetentionMode.Governance, RetentionPeriod.Years(2))))
    for c <- Seq(ObjectLockConfiguration(), days, years) do
      assert(ObjectLockConfigurationDocument.parse(ObjectLockConfigurationDocument.render(c)) == Right(c))
    val rendered = String(ObjectLockConfigurationDocument.render(days), UTF_8)
    assert(rendered.endsWith(withDefault("<Mode>COMPLIANCE</Mode><Days>7</Days>")), rendered)

  private def retaining(body: String) = s"<Retention $Namespace>$body</Retention>"

  private val Until = "<RetainUntilDate>2030-01-01T00:00:00Z</RetainUntilDate>"

  test("a retention is a mode and a date"):
    for mode <- RetentionMode.values do
      val body = retaining(s"<Mode>${mode.name}</Mode>$Until")
      assert(retention(body) == Right(ObjectRetention(mode, First)))
    // the date is not judged against the time here
    assert(retention(retaining(Governance + "<RetainUntilDate>2000-01-01T00:00:00Z</RetainUntilDate>")) ==
      Right(ObjectRetention(RetentionMode.Governance, Instant.parse("2000-01-01T00:00:00Z"))))

  test("any other retention is MalformedXML"):
    for body <- Seq("", "<Retention/>", retaining(""), retaining(Governance), retaining(Until),
        retaining("<Mode>governance</Mode>" + Until), retaining(Governance + Governance + Until),
        retaining(Governance + Until + "<Other/>"), retaining(Governance + Until + "text"),
        retaining(Governance + "<RetainUntilDate>2030-01-01</RetainUntilDate>"),
        retaining(Governance + "<RetainUntilDate/>"), s"<Other>$Governance$Until</Other>") do
      malformed(retention(body), body)

  test("a retention is rendered as it parses"):
    val r = ObjectRetention(RetentionMode.Compliance, Instant.parse("2030-01-01T00:00:00.123Z"))
    assert(RetentionDocument.parse(RetentionDocument.render(r)) == Right(r))
    val rendered = String(RetentionDocument.render(r), UTF_8)
    assert(rendered.endsWith(
      retaining("<Mode>COMPLIANCE</Mode><RetainUntilDate>2030-01-01T00:00:00.123Z</RetainUntilDate>")), rendered)

  private def holding(body: String) = s"<LegalHold $Namespace>$body</LegalHold>"

  test("a legal hold is ON or OFF"):
    assert(legalHold(holding("<Status>ON</Status>")) == Right(LegalHold.On))
    assert(legalHold(holding("<Status>OFF</Status>")) == Right(LegalHold.Off))

  test("any other legal hold is MalformedXML"):
    for body <- Seq("", "<LegalHold/>", holding(""), holding("<Status>abc</Status>"), holding("<Status>on</Status>"),
        holding("<Status/>"), holding("<Status>ON</Status><Status>ON</Status>"),
        holding("<Status>ON</Status><Other/>"), "<Other><Status>ON</Status></Other>") do
      malformed(legalHold(body), body)

  test("a legal hold is rendered as it parses"):
    for hold <- LegalHold.values do
      assert(LegalHoldDocument.parse(LegalHoldDocument.render(hold)) == Right(hold))
    val rendered = String(LegalHoldDocument.render(LegalHold.On), UTF_8)
    assert(rendered.endsWith(holding("<Status>ON</Status>")), rendered)

  test("dates are ISO 8601, truncated to milliseconds"):
    assert(LockDates.parse("2030-01-01T00:00:00Z") == Some(First))
    assert(LockDates.parse("2030-01-01T00:00:00.123456Z") == Some(First.plusMillis(123)))
    assert(LockDates.parse("2030-01-01T02:00:00+02:00") == Some(First))
    assert(LockDates.parse("2140-01-01T00:00:00Z") == Some(Instant.parse("2140-01-01T00:00:00Z")))
    assert(LockDates.parse("9999-12-31T23:59:59.999Z").isDefined)

  test("what is no such date, or is past year 9999, is none"):
    for text <- Seq("10000-01-01T00:00:00Z", "+10000-01-01T00:00:00Z", "9999-12-31T23:00:00-02:00",
        "0000-01-01T00:00:00Z", "2030-01-01", "2030-01-01T00:00:00", "2030-02-30T00:00:00Z", "1893456000", "", "+999999999-12-31T23:00:00-18:00",
        "-999999999-01-01T00:00:00+18:00") do
      assert(LockDates.parse(text).isEmpty, text)

  test("a date is rendered as it parses"):
    for text <- Seq("0001-01-01T00:00:00Z", "1969-12-31T23:59:59.999Z", "2030-01-01T00:00:00Z",
        "2030-01-01T00:00:00.001Z", "9999-12-31T23:59:59.999Z") do
      val at = Instant.parse(text)
      assert(LockDates.parse(LockDates.render(at)) == Some(at), text)
