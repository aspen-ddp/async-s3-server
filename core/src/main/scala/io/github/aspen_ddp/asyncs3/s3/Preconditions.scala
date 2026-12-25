package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.ObjectInfo
import java.time.{DateTimeException, Instant, LocalDateTime, ZoneOffset, ZonedDateTime}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

/** The conditional headers of a read (a GET or HEAD, or a copy's of its source), in S3's documented order (that of
  * RFC 9110).
  */
object Preconditions:

  /** `If-Match` false → `412`; else, when `If-Match` is absent, `If-Unmodified-Since` false → `412`. Then
    * `If-None-Match` matching → `304`; else, when `If-None-Match` is absent, `If-Modified-Since` not modified →
    * `304`. ETag lists are comma-separated, quoted or not; `*` matches any object. Dates are read in any of HTTP's
    * three forms; an unparsable date is ignored.
    * Dates compare at whole seconds, as `Last-Modified` shows them.
    */
  def check(headers: Headers, info: ObjectInfo): Either[S3Error, Unit] =
    judge(headers, info, ReadHeaders, _ => S3Error.NotModified(info.etag, info.lastModified))

  /** The `x-amz-copy-source-if-*` headers of a copy, judged on its source `info` as [[check]] judges a GET's, but
    * every false condition is `412`, never `304`.
    */
  def checkCopySource(headers: Headers, info: ObjectInfo): Either[S3Error, Unit] =
    judge(headers, info, CopySourceHeaders, S3Error.PreconditionFailed(_))

  /** The names of the four conditions' headers. */
  private case class Names(ifMatch: String, ifUnmodifiedSince: String, ifNoneMatch: String, ifModifiedSince: String)

  private val ReadHeaders = Names("If-Match", "If-Unmodified-Since", "If-None-Match", "If-Modified-Since")
  private val CopySourceHeaders = Names("x-amz-copy-source-if-match", "x-amz-copy-source-if-unmodified-since",
    "x-amz-copy-source-if-none-match", "x-amz-copy-source-if-modified-since")

  /** The conditions under the header `names`. `unchanged` is the failure of the two that ask for a changed object,
    * given the header's name.
    */
  private def judge(headers: Headers, info: ObjectInfo, names: Names, unchanged: String => S3Error)
    : Either[S3Error, Unit] =
    val modified = info.lastModified.truncatedTo(ChronoUnit.SECONDS)
    def date(name: String): Option[Instant] = headers.get(name).flatMap(parseDate)
    val ifMatch = headers.get(names.ifMatch)
    val ifNoneMatch = headers.get(names.ifNoneMatch)
    if ifMatch.exists(!matches(_, info.etag)) then Left(S3Error.PreconditionFailed(names.ifMatch))
    else if ifMatch.isEmpty && date(names.ifUnmodifiedSince).exists(modified.isAfter) then
      Left(S3Error.PreconditionFailed(names.ifUnmodifiedSince))
    else if ifNoneMatch.exists(matches(_, info.etag)) then Left(unchanged(names.ifNoneMatch))
    else if ifNoneMatch.isEmpty && date(names.ifModifiedSince).exists(d => !modified.isAfter(d)) then
      Left(unchanged(names.ifModifiedSince))
    else Right(())

  /** Whether a comma-separated ETag list (each quoted or not, or `*`) names `etag`. */
  private[s3] def matches(list: String, etag: String): Boolean =
    list.split(',').iterator.map(_.trim).exists(t => t == "*" || unquote(t) == etag)

  private[s3] def unquote(t: String): String =
    if t.length >= 2 && t.startsWith("\"") && t.endsWith("\"") then t.substring(1, t.length - 1) else t

  private[s3] def parseDate(v: String): Option[Instant] =
    parseDate(v, ZonedDateTime.now(ZoneOffset.UTC).getYear)

  private val Rfc850 = """[A-Za-z]+, (\d{2})-([A-Za-z]{3})-(\d{2}) (\d{2}):(\d{2}):(\d{2}) GMT""".r
  private val Asctime = """[A-Za-z]{3} ([A-Za-z]{3}) ([ \d]\d) (\d{2}):(\d{2}):(\d{2}) (\d{4})""".r
  private val Months = Seq("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

  /** An HTTP date in any of RFC 9110's three forms (section 5.6.7): IMF-fixdate, and the obsolete RFC 850 and asctime
    * forms that a recipient must also accept. An RFC 850 two-digit year that would be more than 50 years after
    * `thisYear` is the most recent past year with those digits.
    */
  private[s3] def parseDate(v: String, thisYear: Int): Option[Instant] =
    def at(year: Int, month: String, day: String, h: String, m: String, sec: String): Option[Instant] =
      val mon = Months.indexWhere(_.equalsIgnoreCase(month)) + 1
      if mon == 0 then None
      else
        try Some(LocalDateTime.of(year, mon, day.trim.toInt, h.toInt, m.toInt, sec.toInt).toInstant(ZoneOffset.UTC))
        catch case _: DateTimeException => None
    v.trim match
      case Rfc850(day, month, yy, h, m, sec) =>
        val sameCentury = thisYear - thisYear % 100 + yy.toInt
        at(if sameCentury > thisYear + 50 then sameCentury - 100 else sameCentury, month, day, h, m, sec)
      case Asctime(month, day, h, m, sec, year) => at(year.toInt, month, day, h, m, sec)
      case t =>
        try Some(ZonedDateTime.parse(t, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant)
        catch case _: DateTimeException => None
