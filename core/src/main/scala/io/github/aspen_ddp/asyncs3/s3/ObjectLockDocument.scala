package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{DefaultRetention, LegalHold, ObjectLockConfiguration, ObjectRetention,
  RetentionMode, RetentionPeriod}
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}
import java.time.{Instant, OffsetDateTime}
import java.time.format.{DateTimeFormatter, DateTimeParseException}
import java.time.temporal.ChronoUnit

/** The `ObjectLockConfiguration` document of PutObjectLockConfiguration and GetObjectLockConfiguration. */
private[s3] object ObjectLockConfigurationDocument:
  import ObjectLockElements.*

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  private val Root = "ObjectLockConfiguration"
  private val ObjectLockEnabled = "ObjectLockEnabled"
  private val Enabled = "Enabled"
  private val Rule = "Rule"
  private val Default = "DefaultRetention"
  private val Days = "Days"
  private val Years = "Years"
  private val MaxDays = 36500
  private val MaxYears = 100

  /** The settings of a document. Its shape and values are judged first (`MalformedXML`), then the length of the period
    * (`InvalidRetentionPeriod`).
    */
  def parse(body: Array[Byte]): Either[S3Error, ObjectLockConfiguration] =
    for
      root <- XmlReader.parse(body)
      _ <- wellFormed(root.name == Root && holdsOnly(root, ObjectLockEnabled, Rule))
      enabled <- root.leafText(ObjectLockEnabled)
      _ <- wellFormed(enabled.contains(Enabled))
      default <- root.child(Rule) match
        case Some(rule) => parseRule(rule).map(Some(_))
        case None => Right(None)
    yield ObjectLockConfiguration(default)

  def render(configuration: ObjectLockConfiguration): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace).leaf(ObjectLockEnabled, Enabled)
    for default <- configuration.default do
      w.open(Rule).open(Default).leaf(Mode, default.mode.name)
      default.period match
        case RetentionPeriod.Days(count) => w.leaf(Days, count.toString)
        case RetentionPeriod.Years(count) => w.leaf(Years, count.toString)
      w.close().close()
    w.close()
    w.toBytes

  private def parseRule(rule: XmlElement): Either[S3Error, DefaultRetention] =
    for
      _ <- wellFormed(holdsOnly(rule, Default))
      default <- rule.child(Default).toRight(S3Error.MalformedXML())
      _ <- wellFormed(holdsOnly(default, Mode, Days, Years))
      mode <- parseMode(default)
      days <- default.leafText(Days)
      years <- default.leafText(Years)
      period <- (days, years) match
        case (Some(text), None) => parseCount(text, MaxDays).map(_.map(RetentionPeriod.Days(_)))
        case (None, Some(text)) => parseCount(text, MaxYears).map(_.map(RetentionPeriod.Years(_)))
        case _ => Left(S3Error.MalformedXML())
      inRange <- period.toRight(S3Error.InvalidRetentionPeriod())
    yield DefaultRetention(mode, inRange)

  /** A whole number: `None` if it is not from 1 to `max`. */
  private def parseCount(text: String, max: Int): Either[S3Error, Option[Int]] =
    if text.matches("-?[0-9]+") then
      val count = BigInt(text)
      Right(Option.when(count >= 1 && count <= max)(count.toInt))
    else
      Left(S3Error.MalformedXML())

/** The `Retention` document of PutObjectRetention and GetObjectRetention. */
private[s3] object RetentionDocument:
  import ObjectLockElements.*

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  private val Root = "Retention"
  private val RetainUntilDate = "RetainUntilDate"

  /** A mode and a date, both required; the date is not judged against the time here. */
  def parse(body: Array[Byte]): Either[S3Error, ObjectRetention] =
    for
      root <- XmlReader.parse(body)
      _ <- wellFormed(root.name == Root && holdsOnly(root, Mode, RetainUntilDate))
      mode <- parseMode(root)
      date <- root.leafText(RetainUntilDate)
      until <- date.flatMap(LockDates.parse).toRight(S3Error.MalformedXML())
    yield ObjectRetention(mode, until)

  def render(retention: ObjectRetention): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace).leaf(Mode, retention.mode.name)
      .leaf(RetainUntilDate, LockDates.render(retention.until)).close()
    w.toBytes

/** The `LegalHold` document of PutObjectLegalHold and GetObjectLegalHold. */
private[s3] object LegalHoldDocument:
  import ObjectLockElements.*

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  private val Root = "LegalHold"
  private val Status = "Status"

  def parse(body: Array[Byte]): Either[S3Error, LegalHold] =
    for
      root <- XmlReader.parse(body)
      _ <- wellFormed(root.name == Root && holdsOnly(root, Status))
      status <- root.leafText(Status)
      hold <- status.flatMap(text => LegalHold.values.find(_.name == text)).toRight(S3Error.MalformedXML())
    yield hold

  def render(hold: LegalHold): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace).leaf(Status, hold.name).close()
    w.toBytes

/** The dates of Object Lock, in documents and headers: ISO 8601 with a time and an offset, in the years 1 to 9999 of
  * UTC, to the millisecond.
  */
private[s3] object LockDates:

  /** The years that have a calendar: from `First`, before `End`. */
  val First: Instant = Instant.parse("0001-01-01T00:00:00Z")
  val End: Instant = Instant.parse("+10000-01-01T00:00:00Z")

  def parse(text: String): Option[Instant] =
    val parsed =
      try Some(OffsetDateTime.parse(text, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant)
      catch case _: DateTimeParseException => None
    // by instants, as an offset can carry a date past the years that have a calendar
    parsed.filter(at => !at.isBefore(First) && at.isBefore(End)).map(_.truncatedTo(ChronoUnit.MILLIS))

  def render(at: Instant): String = BucketOperations.IsoDate.format(at)

/** What the documents of Object Lock share. */
private object ObjectLockElements:
  val Mode = "Mode"

  /** Whether `e` holds elements alone, of `names`, each at most once, and neither it nor they have attributes. */
  def holdsOnly(e: XmlElement, names: String*): Boolean =
    val held = e.children.map(_.name)
    !e.hasAttributes && e.text.isBlank && held.forall(names.contains) && held.distinct.size == held.size &&
      !e.children.exists(_.hasAttributes)

  def parseMode(e: XmlElement): Either[S3Error, RetentionMode] =
    e.leafText(Mode).flatMap: mode =>
      mode.flatMap(text => RetentionMode.values.find(_.name == text)).toRight(S3Error.MalformedXML())

  def wellFormed(condition: Boolean): Either[S3Error, Unit] =
    Either.cond(condition, (), S3Error.MalformedXML())
