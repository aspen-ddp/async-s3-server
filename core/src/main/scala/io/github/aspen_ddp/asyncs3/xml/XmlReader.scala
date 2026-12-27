package io.github.aspen_ddp.asyncs3.xml

import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.io.ByteArrayInputStream
import javax.xml.stream.{XMLInputFactory, XMLStreamConstants, XMLStreamReader}
import scala.collection.mutable
import scala.util.control.NonFatal

/** An element of a parsed request document. `name` is the local name (any namespace is ignored); `text` is the
  * element's own character data (text and CDATA directly inside it, concatenated, untrimmed). `xsiType` is its
  * `xsi:type` attribute, as given; the values of other attributes are dropped. `hasAttributes` says whether it has
  * any attribute, `xsi:type` included: namespace declarations are none, nor are the hints of where a schema is
  * (`xsi:schemaLocation`, `xsi:noNamespaceSchemaLocation`).
  */
final case class XmlElement(name: String, children: Vector[XmlElement], text: String, xsiType: Option[String] = None,
  hasAttributes: Boolean = false):
  def child(name: String): Option[XmlElement] = children.find(_.name == name)
  def childrenNamed(name: String): Vector[XmlElement] = children.filter(_.name == name)

  /** The text of the child `name`: `None` if there is none; `MalformedXML` if it is given twice or holds elements. */
  def leafText(name: String): Either[S3Error, Option[String]] =
    childrenNamed(name) match
      case Vector() => Right(None)
      case Vector(e) if e.children.isEmpty => Right(Some(e.text))
      case _ => Left(S3Error.MalformedXML())

/** Parses the small XML documents S3 requests carry, with the JDK's StAX parser. DTDs are refused, so no entity is
  * ever resolved. The tree is built without recursion, so deep nesting cannot overflow the stack.
  */
object XmlReader:
  /** The namespace of `xsi:type` */
  val XsiNamespace: String = "http://www.w3.org/2001/XMLSchema-instance"

  private val SchemaHints = Set("schemaLocation", "noNamespaceSchemaLocation")

  private val factory =
    val f = XMLInputFactory.newFactory()
    f.setProperty(XMLInputFactory.SUPPORT_DTD, false)
    f.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false)
    f.setProperty(XMLInputFactory.IS_NAMESPACE_AWARE, true)
    f.setProperty(XMLInputFactory.IS_COALESCING, true)
    f

  private final class Building(val name: String, val xsiType: Option[String], val hasAttributes: Boolean):
    val children = Vector.newBuilder[XmlElement]
    val text = new StringBuilder

  /** The document's root element, or `MalformedXML` if it is not well-formed, has a DTD or holds more than
    * `maxElements` elements (which bounds the tree's memory, many times the body's size).
    */
  def parse(bytes: Array[Byte], maxElements: Int = Int.MaxValue): Either[S3Error.MalformedXML, XmlElement] =
    val reader =
      try factory.synchronized(factory.createXMLStreamReader(new ByteArrayInputStream(bytes)))
      catch case NonFatal(_) => return Left(S3Error.MalformedXML())
    try Right(read(reader, maxElements))
    catch case NonFatal(_) => Left(S3Error.MalformedXML())
    finally
      try reader.close()
      catch case NonFatal(_) => ()

  private def read(reader: XMLStreamReader, maxElements: Int): XmlElement =
    val stack = mutable.Stack.empty[Building]
    var elements = 0
    var root: Option[XmlElement] = None
    while reader.hasNext do
      reader.next() match
        case XMLStreamConstants.START_ELEMENT =>
          if root.isDefined then throw IllegalStateException("content after the root element")
          elements += 1
          if elements > maxElements then throw IllegalStateException("too many elements")
          val xsiType = Option(reader.getAttributeValue(XsiNamespace, "type"))
          stack.push(Building(reader.getLocalName, xsiType, hasAttributes(reader)))
        case XMLStreamConstants.END_ELEMENT =>
          val b = stack.pop()
          val e = XmlElement(b.name, b.children.result(), b.text.toString, b.xsiType, b.hasAttributes)
          if stack.isEmpty then root = Some(e) else stack.top.children += e
        case XMLStreamConstants.CHARACTERS | XMLStreamConstants.CDATA | XMLStreamConstants.SPACE =>
          if stack.nonEmpty then stack.top.text.append(reader.getText)
          else if !reader.isWhiteSpace then throw IllegalStateException("text outside the root element")
        case XMLStreamConstants.DTD | XMLStreamConstants.ENTITY_REFERENCE =>
          throw IllegalStateException("DTDs are not allowed")
        case _ => ()
    root.getOrElse(throw IllegalStateException("no root element"))

  /** Of the start tag `reader` is at. Its namespace declarations are not counted among its attributes. */
  private def hasAttributes(reader: XMLStreamReader): Boolean =
    (0 until reader.getAttributeCount).exists: i =>
      reader.getAttributeNamespace(i) != XsiNamespace || !SchemaHints(reader.getAttributeLocalName(i))
