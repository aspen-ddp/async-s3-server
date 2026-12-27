package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale

/** An object's tags, sorted by key in `Listing.Utf8Order`. Only `ObjectTags.of`, which judges them, and
  * `ObjectTags.stored` make one.
  */
final case class ObjectTags private (entries: Vector[(String, String)]):
  def isEmpty: Boolean = entries.isEmpty
  def size: Int = entries.size

object ObjectTags:
  val MaxTags = 10
  val MaxKeyBytes = 128
  val MaxValueBytes = 256

  private val ReservedPrefix = "aws:"

  val Empty: ObjectTags = ObjectTags(Vector.empty)

  /** The tags a client sent, in any order, else `InvalidTag`. The limits count UTF-8 bytes, where AWS counts
    * characters. Any character is taken but control characters and those XML 1.0 cannot hold.
    */
  def of(entries: Seq[(String, String)]): Either[S3Error, ObjectTags] =
    val keys = entries.map(_._1)
    for
      _ <- check(entries.size <= MaxTags, s"An object has at most $MaxTags tags")
      _ <- check(keys.forall(k => k.nonEmpty && utf8Length(k) <= MaxKeyBytes),
        s"A tag's key is 1 to $MaxKeyBytes bytes of UTF-8")
      _ <- check(entries.forall((_, value) => utf8Length(value) <= MaxValueBytes),
        s"A tag's value is at most $MaxValueBytes bytes of UTF-8")
      _ <- check(entries.forall((key, value) => isText(key) && isText(value)),
        "A tag holds a character that is not allowed")
      _ <- check(!keys.exists(isReserved), s"A tag's key cannot start with $ReservedPrefix")
      _ <- check(keys.distinct.size == keys.size, "Two tags have the same key")
    yield ObjectTags(entries.sortBy(_._1)(using Listing.Utf8Order).toVector)

  /** What a backend had stored, taken as it is: neither judged nor sorted again. */
  def stored(entries: Seq[(String, String)]): ObjectTags = ObjectTags(entries.toVector)

  private def check(condition: Boolean, message: => String): Either[S3Error, Unit] =
    Either.cond(condition, (), S3Error.InvalidTag(message))

  private def utf8Length(s: String): Int = s.getBytes(UTF_8).length

  /** False for a lone surrogate too, which `utf8Length` counts as one byte. */
  private def isText(s: String): Boolean = XmlWriter.isXmlSafe(s) && !s.exists(_.isControl)

  private def isReserved(key: String): Boolean =
    key.take(ReservedPrefix.length).toLowerCase(Locale.ROOT) == ReservedPrefix
