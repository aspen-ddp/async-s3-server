package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{LifecycleConfiguration, LifecycleExpiration, LifecycleFilter,
  LifecycleRule, NoncurrentExpiration}
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}
import java.time.temporal.ChronoUnit
import java.time.{Instant, LocalDate, OffsetDateTime, ZoneOffset}
import scala.annotation.tailrec
import scala.util.Try

/** The `LifecycleConfiguration` document of PutBucketLifecycleConfiguration and GetBucketLifecycleConfiguration.
  *
  * What could make a rule match more than its writer meant is refused, never passed over: text beside the elements, an
  * element that is not known, an `And` without conditions, an attribute (`<Prefix value="logs/"/>` would otherwise be
  * the empty prefix). Ids, prefixes and tags are taken untrimmed.
  */
private[s3] object LifecycleDocument:

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 512 * 1024

  private val MaxRules = 1000
  private val MaxIdCharacters = 255
  private val MaxNewerVersions = 100

  private val Root = "LifecycleConfiguration"
  private val Rule = "Rule"
  private val Id = "ID"
  private val Status = "Status"
  private val Enabled = "Enabled"
  private val Disabled = "Disabled"
  private val Filter = "Filter"
  private val And = "And"
  private val Prefix = "Prefix"
  private val Tag = "Tag"
  private val SizeGreaterThan = "ObjectSizeGreaterThan"
  private val SizeLessThan = "ObjectSizeLessThan"
  private val Expiration = "Expiration"
  private val Days = "Days"
  private val Date = "Date"
  private val DeleteMarker = "ExpiredObjectDeleteMarker"
  private val AbortUploads = "AbortIncompleteMultipartUpload"
  private val DaysAfterInitiation = "DaysAfterInitiation"
  private val Noncurrent = "NoncurrentVersionExpiration"
  private val NoncurrentDays = "NoncurrentDays"
  private val NewerVersions = "NewerNoncurrentVersions"

  private val RuleElements = Set(Id, Status, Filter, Prefix, Expiration, AbortUploads, Noncurrent)
  /** A rule may have several of each. */
  private val Transitions = Set("Transition", "NoncurrentVersionTransition")
  private val Conditions = Set(Prefix, SizeGreaterThan, SizeLessThan)

  /** A rule as its elements say it, its values not yet judged. `id`: none if it has none, or an empty one. */
  private final case class Given(id: Option[String], transitions: Boolean, rule: LifecycleRule)

  /** The rules of a document, one without an id getting the first of `newId` that no other rule has. All of its
    * structure is judged first (`MalformedXML`), then the number of rules (`InvalidRequest`), then their values.
    */
  def parse(body: Array[Byte], newId: () => String): Either[S3Error, LifecycleConfiguration] =
    for
      root <- XmlReader.parse(body)
      _ <- wellFormed(!hasAttributes(List(root)))
      _ <- wellFormed(root.name == Root && root.children.nonEmpty)
      _ <- checkContent(root, Set.empty, repeated = Set(Rule))
      rules <- each(root.children)(parseRule)
      _ <- Either.cond(rules.size <= MaxRules, (),
        S3Error.InvalidRequest(s"A lifecycle configuration has at most $MaxRules rules"))
      _ <- each(rules)(checkValues)
      ids = rules.flatMap(_.id)
      _ <- Either.cond(ids.distinct.size == ids.size, (), S3Error.InvalidArgument("Two rules have the same ID"))
    yield LifecycleConfiguration(withIds(rules, newId))

  def render(c: LifecycleConfiguration): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace)
    for rule <- c.rules do
      w.open(Rule).leaf(Id, rule.id)
      renderFilter(w, rule.filter)
      w.leaf(Status, if rule.enabled then Enabled else Disabled)
      rule.expiration.foreach: expiration =>
        w.open(Expiration)
        expiration match
          case LifecycleExpiration.Days(days) => w.leaf(Days, days.toString)
          case LifecycleExpiration.Date(date) => w.leaf(Date, BucketOperations.IsoDate.format(date))
          case LifecycleExpiration.ExpiredDeleteMarker(value) => w.leaf(DeleteMarker, value.toString)
        w.close()
      rule.abortUploadsAfterDays.foreach: days =>
        w.open(AbortUploads).leaf(DaysAfterInitiation, days.toString).close()
      rule.noncurrentExpiration.foreach: noncurrent =>
        w.open(Noncurrent).leaf(NoncurrentDays, noncurrent.days.toString)
        noncurrent.newerVersions.foreach(n => w.leaf(NewerVersions, n.toString))
        w.close()
      w.close()
    w.close()
    w.toBytes

  private def renderFilter(w: XmlWriter, filter: LifecycleFilter): Unit =
    if filter.inRule then w.leaf(Prefix, filter.prefix.getOrElse(""))
    else
      val conditions =
        filter.prefix.size + filter.tags.size + filter.sizeGreaterThan.size + filter.sizeLessThan.size
      w.open(Filter)
      if conditions > 1 then w.open(And)
      filter.prefix.foreach(w.leaf(Prefix, _))
      for (key, value) <- filter.tags do TagDocument.renderTag(w, key, value)
      filter.sizeGreaterThan.foreach(size => w.leaf(SizeGreaterThan, size.toString))
      filter.sizeLessThan.foreach(size => w.leaf(SizeLessThan, size.toString))
      if conditions > 1 then w.close()
      w.close()

  private def parseRule(e: XmlElement): Either[S3Error, Given] =
    for
      _ <- checkContent(e, RuleElements, repeated = Transitions)
      id <- e.leafText(Id)
      status <- e.leafText(Status)
      _ <- wellFormed(status.contains(Enabled) || status.contains(Disabled))
      prefix <- e.leafText(Prefix)
      filter <- (prefix, e.child(Filter)) match
        case (Some(_), None) => Right(LifecycleFilter(prefix, inRule = true))
        case (None, Some(filter)) => parseFilter(filter)
        case _ => malformed
      expiration <- optional(e.child(Expiration))(parseExpiration)
      abort <- optional(e.child(AbortUploads)): abort =>
        checkContent(abort, Set(DaysAfterInitiation)).flatMap(_ => required(value(abort, DaysAfterInitiation)(number)))
      noncurrent <- optional(e.child(Noncurrent))(parseNoncurrent)
      transitions = e.children.exists(c => Transitions(c.name))
      _ <- wellFormed(expiration.isDefined || abort.isDefined || noncurrent.isDefined || transitions)
    yield Given(id.filter(_.nonEmpty), transitions,
      LifecycleRule(id.getOrElse(""), status.contains(Enabled), filter, expiration, abort, noncurrent))

  private def parseFilter(e: XmlElement): Either[S3Error, LifecycleFilter] =
    for
      _ <- checkContent(e, Conditions + Tag + And)
      _ <- wellFormed(e.children.size <= 1)
      filter <- e.child(And) match
        case None => parseConditions(e)
        case Some(and) =>
          for
            _ <- checkContent(and, Conditions, repeated = Set(Tag))
            _ <- wellFormed(and.children.nonEmpty)
            filter <- parseConditions(and)
          yield filter
    yield filter

  private def parseConditions(e: XmlElement): Either[S3Error, LifecycleFilter] =
    for
      prefix <- e.leafText(Prefix)
      tags <- each(e.childrenNamed(Tag))(TagDocument.parseTag)
      greaterThan <- value(e, SizeGreaterThan)(size)
      lessThan <- value(e, SizeLessThan)(size)
    yield LifecycleFilter(prefix, tags, greaterThan, lessThan)

  private def parseExpiration(e: XmlElement): Either[S3Error, LifecycleExpiration] =
    for
      _ <- checkContent(e, Set(Days, Date, DeleteMarker))
      _ <- wellFormed(e.children.size == 1)
      days <- value(e, Days)(number)
      date <- value(e, Date)(date)
      marker <- value(e, DeleteMarker)(_.toBooleanOption)
      expiration <- required(Right(days.map(LifecycleExpiration.Days(_))
        .orElse(date.map(LifecycleExpiration.Date(_)))
        .orElse(marker.map(LifecycleExpiration.ExpiredDeleteMarker(_)))))
    yield expiration

  private def parseNoncurrent(e: XmlElement): Either[S3Error, NoncurrentExpiration] =
    for
      _ <- checkContent(e, Set(NoncurrentDays, NewerVersions))
      days <- required(value(e, NoncurrentDays)(number))
      newerVersions <- value(e, NewerVersions)(number)
    yield NoncurrentExpiration(days, newerVersions)

  /** Whether any of `elements`, or any element below one of them, has an attribute */
  @tailrec
  private def hasAttributes(elements: List[XmlElement]): Boolean =
    elements match
      case Nil => false
      case e :: rest => e.hasAttributes || hasAttributes(e.children.toList ::: rest)

  /** `e` holds elements alone: each of `once` at most once, and any number of `repeated`. */
  private def checkContent(e: XmlElement, once: Set[String], repeated: Set[String] = Set.empty): Either[S3Error, Unit] =
    val names = e.children.map(_.name).filterNot(repeated)
    wellFormed(e.text.isBlank && names.forall(once) && names.distinct.size == names.size)

  /** The value of the child `name`, if there is one; `MalformedXML` if `read` does not take its text. */
  private def value[T](e: XmlElement, name: String)(read: String => Option[T]): Either[S3Error, Option[T]] =
    e.leafText(name).flatMap(text => optional(text)(t => read(t.trim).toRight(S3Error.MalformedXML())))

  private def optional[A, B](value: Option[A])(f: A => Either[S3Error, B]): Either[S3Error, Option[B]] =
    value match
      case None => Right(None)
      case Some(a) => f(a).map(Some(_))

  private def required[T](value: Either[S3Error, Option[T]]): Either[S3Error, T] =
    value.flatMap(_.toRight(S3Error.MalformedXML()))

  private def number(text: String): Option[Int] = text.toIntOption

  private def size(text: String): Option[Long] = text.toLongOption.filter(_ >= 0)

  /** A date, or a time with its offset, of the years 1 to 9999, which the document's form can show. */
  private def date(text: String): Option[Instant] =
    Try(OffsetDateTime.parse(text).toInstant)
      .orElse(Try(LocalDate.parse(text).atStartOfDay(ZoneOffset.UTC).toInstant))
      .toOption
      .filter: instant =>
        val year = instant.atOffset(ZoneOffset.UTC).getYear
        year >= 1 && year <= 9999

  private def wellFormed(condition: Boolean): Either[S3Error, Unit] =
    Either.cond(condition, (), S3Error.MalformedXML())

  private def malformed: Left[S3Error, Nothing] = Left(S3Error.MalformedXML())

  private def checkValues(g: Given): Either[S3Error, Unit] =
    import g.rule.{abortUploadsAfterDays, expiration, filter, noncurrentExpiration}
    def valid(condition: Boolean, message: String) = Either.cond(condition, (), S3Error.InvalidRequest(message))
    def argument(condition: Boolean, message: String) = Either.cond(condition, (), S3Error.InvalidArgument(message))
    val texts = g.id ++ filter.prefix ++ filter.tags.flatMap((key, value) => Seq(key, value))
    val keys = filter.tags.map(_._1)
    val marksDeletes = expiration.exists:
      case LifecycleExpiration.ExpiredDeleteMarker(_) => true
      case _ => false
    val days = abortUploadsAfterDays ++ noncurrentExpiration.map(_.days) ++ expiration.collect:
      case LifecycleExpiration.Days(days) => days
    for
      _ <- Either.cond(!g.transitions, (),
        S3Error.NotImplemented("Transitions are not implemented: there is one storage class"))
      // An XML 1.1 document can say what the answer to a GET, in XML 1.0, cannot.
      _ <- valid(texts.forall(XmlWriter.isXmlSafe), "A lifecycle rule has a character that XML 1.0 does not allow")
      _ <- valid(keys.distinct.size == keys.size, "Two tags of a filter have the same key")
      _ <- valid(filter.sizeGreaterThan.forall(greater => filter.sizeLessThan.forall(greater < _)),
        s"$SizeGreaterThan must be less than $SizeLessThan")
      _ <- valid(abortUploadsAfterDays.isEmpty || filter.tags.isEmpty, s"$AbortUploads cannot be used with a tag")
      _ <- valid(abortUploadsAfterDays.isEmpty || (filter.sizeGreaterThan.isEmpty && filter.sizeLessThan.isEmpty),
        s"$AbortUploads cannot be used with an object size")
      _ <- valid(!marksDeletes || filter.tags.isEmpty, s"$DeleteMarker cannot be used with a tag")
      _ <- argument(g.id.forall(id => id.codePointCount(0, id.length) <= MaxIdCharacters),
        s"The ID of a rule has at most $MaxIdCharacters characters")
      _ <- argument(days.forall(_ >= 1), "The days of a lifecycle action must be at least 1")
      _ <- argument(noncurrentExpiration.flatMap(_.newerVersions).forall(n => n >= 1 && n <= MaxNewerVersions),
        s"$NewerVersions must be from 1 to $MaxNewerVersions")
      _ <- argument(expiration.forall:
        case LifecycleExpiration.Date(date) => date == date.truncatedTo(ChronoUnit.DAYS)
        case _ => true
      , "The Date of an expiration must be midnight UTC")
    yield ()

  private def withIds(rules: Vector[Given], newId: () => String): Vector[LifecycleRule] =
    val used = rules.flatMap(_.id).to(scala.collection.mutable.Set)
    rules.map: g =>
      if g.id.isDefined then g.rule
      else g.rule.copy(id = Iterator.continually(newId()).find(used.add).get)
