package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.ByteRange
import java.util.Locale

/** A GET's `Range` header: one byte range, from `first` (to `last`, or the end), or the last `length` bytes. */
enum RangeRequest:
  case FromTo(first: Long, last: Option[Long])
  case Suffix(length: Long)

  /** The bytes of an object of `size` this range selects: `last` is clipped to the end and a suffix longer than
    * the object is all of it. A range starting at or past the end, a suffix of `0`, or any range of an empty object
    * is `InvalidRange` (`requested` is the header as sent).
    */
  def resolve(size: Long, requested: String): Either[S3Error.InvalidRange, ByteRange] =
    def invalid = Left(S3Error.InvalidRange(requested, size))
    this match
      case FromTo(first, last) =>
        if first >= size then invalid
        else Right(ByteRange(first, math.min(last.getOrElse(size - 1), size - 1)))
      case Suffix(length) =>
        if length == 0 || size == 0 then invalid
        else Right(ByteRange(math.max(size - length, 0), size - 1))

object RangeRequest:
  private val Digits = "[0-9]+".r
  private val CopySourceRange = "bytes=([0-9]+)-([0-9]+)".r

  /** Parses `x-amz-copy-source-range`: exactly `bytes=first-last`, `None` for anything else, which here is an error and
    * not ignored: none of a `Range` header's leniency, no `last < first`, and no numbers that overflow a `Long`.
    */
  def parseCopySource(header: String): Option[ByteRange] = header match
    case CopySourceRange(a, b) =>
      for first <- a.toLongOption; last <- b.toLongOption if first <= last yield ByteRange(first, last)
    case _ => None

  /** Parses `bytes=first-[last]` or `bytes=-suffix` (unit case-insensitive, spaces around the parts allowed).
    * `None` for anything else, which RFC 9110 says to ignore: another unit, several ranges, `last < first`,
    * numbers that overflow a `Long`.
    */
  def parse(header: String): Option[RangeRequest] =
    val eq = header.indexOf('=')
    if eq < 0 || header.substring(0, eq).trim.toLowerCase(Locale.ROOT) != "bytes" then None
    else
      val spec = header.substring(eq + 1)
      val dash = spec.indexOf('-')
      if dash < 0 || spec.contains(',') then None
      else
        def number(s: String): Option[Option[Long]] =
          val t = s.trim
          if t.isEmpty then Some(None)
          else if Digits.matches(t) then t.toLongOption.map(Some(_))
          else None
        (number(spec.substring(0, dash)), number(spec.substring(dash + 1))) match
          case (Some(Some(first)), Some(last)) if last.forall(_ >= first) => Some(FromTo(first, last))
          case (Some(None), Some(Some(length))) => Some(Suffix(length))
          case _ => None
