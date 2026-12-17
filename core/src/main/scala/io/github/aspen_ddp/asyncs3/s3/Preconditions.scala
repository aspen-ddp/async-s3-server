package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.ObjectInfo
import java.time.{Instant, ZonedDateTime}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

/** The conditional headers of a GET or HEAD, in S3's documented order (that of RFC 9110). */
object Preconditions:

  /** `If-Match` false → `412`; else, when `If-Match` is absent, `If-Unmodified-Since` false → `412`. Then
    * `If-None-Match` matching → `304`; else, when `If-None-Match` is absent, `If-Modified-Since` not modified →
    * `304`. ETag lists are comma-separated, quoted or not; `*` matches any object. An unparsable date is ignored.
    * Dates compare at whole seconds, as `Last-Modified` shows them.
    */
  def check(headers: Headers, info: ObjectInfo): Either[S3Error, Unit] =
    val modified = info.lastModified.truncatedTo(ChronoUnit.SECONDS)
    def date(name: String): Option[Instant] = headers.get(name).flatMap(parseDate)
    val ifMatch = headers.get("If-Match")
    val ifNoneMatch = headers.get("If-None-Match")
    if ifMatch.exists(!matches(_, info.etag)) then Left(S3Error.PreconditionFailed("If-Match"))
    else if ifMatch.isEmpty && date("If-Unmodified-Since").exists(modified.isAfter) then
      Left(S3Error.PreconditionFailed("If-Unmodified-Since"))
    else if ifNoneMatch.exists(matches(_, info.etag)) then Left(S3Error.NotModified(info.etag, info.lastModified))
    else if ifNoneMatch.isEmpty && date("If-Modified-Since").exists(d => !modified.isAfter(d)) then
      Left(S3Error.NotModified(info.etag, info.lastModified))
    else Right(())

  /** Whether a comma-separated ETag list (each quoted or not, or `*`) names `etag`. */
  private[s3] def matches(list: String, etag: String): Boolean =
    list.split(',').iterator.map(_.trim).exists(t => t == "*" || unquote(t) == etag)

  private[s3] def unquote(t: String): String =
    if t.length >= 2 && t.startsWith("\"") && t.endsWith("\"") then t.substring(1, t.length - 1) else t

  private def parseDate(v: String): Option[Instant] =
    try Some(ZonedDateTime.parse(v.trim, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant)
    catch case _: java.time.format.DateTimeParseException => None
