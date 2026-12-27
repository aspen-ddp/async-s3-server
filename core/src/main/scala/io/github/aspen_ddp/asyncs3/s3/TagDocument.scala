package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.ObjectTags
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}

/** The `Tagging` document of PutObjectTagging and GetObjectTagging. */
object TagDocument:

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  private val Root = "Tagging"
  private val TagSet = "TagSet"
  private val Tag = "Tag"
  private val Key = "Key"
  private val Value = "Value"

  /** The tags of a document, keys and values untrimmed. All of its structure is judged first (`MalformedXML`), text
    * beside the elements included, then the tags (`InvalidTag`).
    */
  def parse(body: Array[Byte]): Either[S3Error, ObjectTags] =
    for
      root <- XmlReader.parse(body)
      set <- root.children match
        case Vector(set) if root.name == Root && root.text.isBlank && set.name == TagSet && set.text.isBlank =>
          Right(set)
        case _ => malformed
      entries <- each(set.children)(parseTag)
      tags <- ObjectTags.of(entries)
    yield tags

  /** The key and value of a `Tag` element, not yet judged. */
  private[s3] def parseTag(tag: XmlElement): Either[S3Error, (String, String)] =
    if tag.name != Tag || !tag.text.isBlank || tag.children.size != 2 then
      malformed
    else
      for
        key <- tag.leafText(Key)
        value <- tag.leafText(Value)
        entry <- key.zip(value).toRight(S3Error.MalformedXML())
      yield entry

  private def malformed: Left[S3Error, Nothing] = Left(S3Error.MalformedXML())

  def render(tags: ObjectTags): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace).open(TagSet)
    for (key, value) <- tags.entries do
      renderTag(w, key, value)
    w.close().close()
    w.toBytes

  private[s3] def renderTag(w: XmlWriter, key: String, value: String): Unit =
    w.open(Tag).leaf(Key, key).leaf(Value, value).close()
