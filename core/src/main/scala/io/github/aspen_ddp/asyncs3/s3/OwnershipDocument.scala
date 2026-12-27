package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.ObjectOwnership
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}

/** The `OwnershipControls` document of PutBucketOwnershipControls and GetBucketOwnershipControls. */
private[s3] object OwnershipDocument:

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  private val Root = "OwnershipControls"
  private val Rule = "Rule"
  private val Setting = "ObjectOwnership"

  /** The setting of a document's one rule. Anything else in it, text beside the elements included, is refused. */
  def parse(body: Array[Byte]): Either[S3Error, ObjectOwnership] =
    def only(element: XmlElement, name: String): Option[XmlElement] = element.children match
      case Vector(child) if child.name == name && element.text.isBlank => Some(child)
      case _ => None
    XmlReader.parse(body).flatMap: root =>
      val ownership = for
        rule <- only(root, Rule) if root.name == Root
        setting <- only(rule, Setting) if setting.children.isEmpty
        value <- ObjectOwnership.values.find(_.name == setting.text.trim)
      yield value
      ownership.toRight(S3Error.MalformedXML())

  def render(o: ObjectOwnership): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace)
    w.open(Rule).leaf(Setting, o.name).close()
    w.close()
    w.toBytes
