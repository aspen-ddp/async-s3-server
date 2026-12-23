package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.DeleteCondition
import io.github.aspen_ddp.asyncs3.xml.XmlElement
import java.time.{DateTimeException, Instant}

/** The conditions of a delete, from DeleteObject's headers or an `Object` of a DeleteObjects body. An ETag is
  * trimmed and unquoted, and an empty one is kept: a condition no object meets. A time is an HTTP date or ISO-8601,
  * a size a non-negative integer.
  */
private[s3] object DeleteConditions:
  /** `If-Match`, `x-amz-if-match-last-modified-time` and `x-amz-if-match-size`; `None` when none is sent.
    * InvalidArgument for a time or size that does not parse; NotImplemented for `If-None-Match` or
    * `If-Unmodified-Since`.
    */
  def fromHeaders(headers: Headers): Either[S3Error, Option[DeleteCondition]] =
    def parsed[A](name: String, parse: String => Option[A]): Either[S3Error, Option[A]] =
      ObjectHeaders.combined(headers, name) match
        case None => Right(None)
        case Some(v) =>
          parse(v).map(Some(_)).toRight(S3Error.InvalidArgument(s"Invalid value for $name", Some(name -> v)))
    for
      _ <- ObjectHeaders.unsupportedCondition(headers, "If-None-Match", "If-Unmodified-Since").toLeft(())
      lastModified <- parsed("x-amz-if-match-last-modified-time", time)
      size <- parsed("x-amz-if-match-size", size)
    yield condition(ObjectHeaders.combined(headers, "If-Match"), lastModified, size)

  /** The `ETag`, `LastModifiedTime` and `Size` elements of `obj`; `None` when it has none. MalformedXML for a time
    * or size that does not parse, or an element given twice or holding elements.
    */
  def fromXml(obj: XmlElement): Either[S3Error, Option[DeleteCondition]] =
    def parsed[A](name: String, parse: String => Option[A]): Either[S3Error, Option[A]] =
      obj.leafText(name).flatMap:
        case None => Right(None)
        case Some(v) => parse(v).map(Some(_)).toRight(S3Error.MalformedXML())
    for
      etag <- obj.leafText("ETag")
      lastModified <- parsed("LastModifiedTime", time)
      size <- parsed("Size", size)
    yield condition(etag, lastModified, size)

  private def condition(etag: Option[String], lastModified: Option[Instant], size: Option[Long])
    : Option[DeleteCondition] =
    Option.when(etag.isDefined || lastModified.isDefined || size.isDefined):
      DeleteCondition(etag.map(e => Preconditions.unquote(e.trim)), lastModified, size)

  private def time(v: String): Option[Instant] =
    Preconditions.parseDate(v).orElse:
      try Some(Instant.parse(v.trim))
      catch case _: DateTimeException => None

  private def size(v: String): Option[Long] = v.trim.toLongOption.filter(_ >= 0)
