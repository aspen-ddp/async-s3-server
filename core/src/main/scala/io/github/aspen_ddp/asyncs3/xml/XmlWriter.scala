package io.github.aspen_ddp.asyncs3.xml

import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.mutable

/** A minimal streaming writer for the small XML documents S3 exchanges. Text and attribute values are escaped. */
final class XmlWriter:
  private val sb = new StringBuilder("""<?xml version="1.0" encoding="UTF-8"?>""" + "\n")
  private val stack = mutable.Stack.empty[String]

  def open(name: String, attrs: (String, String)*): XmlWriter =
    startTag(name, attrs)
    sb.append('>')
    stack.push(name)
    this

  /** Closes the innermost open element. */
  def close(): XmlWriter =
    if stack.isEmpty then throw new IllegalStateException("No open element to close")
    sb.append("</").append(stack.pop()).append('>')
    this

  /** Escaped character data inside the innermost open element. */
  def text(s: String): XmlWriter =
    sb.append(XmlWriter.escape(s))
    this

  /** `<name>text</name>`, also when `text` is empty. */
  def leaf(name: String, text: String): XmlWriter =
    sb.append('<').append(name).append('>').append(XmlWriter.escape(text)).append("</").append(name).append('>')
    this

  /** `<name a="v"/>`. */
  def empty(name: String, attrs: (String, String)*): XmlWriter =
    startTag(name, attrs)
    sb.append("/>")
    this

  /** The document as UTF-8. Throws `IllegalStateException` while an element is still open. */
  def toBytes: Array[Byte] =
    if stack.nonEmpty then throw new IllegalStateException(s"Element still open: ${stack.top}")
    sb.toString.getBytes(UTF_8)

  private def startTag(name: String, attrs: Seq[(String, String)]): Unit =
    sb.append('<').append(name)
    for (k, v) <- attrs do sb.append(' ').append(k).append("=\"").append(XmlWriter.escape(v)).append('"')

object XmlWriter:
  val S3Namespace = "http://s3.amazonaws.com/doc/2006-03-01/"

  def apply(): XmlWriter = new XmlWriter

  /** Escapes markup characters, and every character below `0x20` as `&#xH;` (as rgw does). */
  def escape(s: String): String =
    val out = new StringBuilder(s.length + 16)
    s.foreach:
      case '&' => out.append("&amp;")
      case '<' => out.append("&lt;")
      case '>' => out.append("&gt;")
      case '"' => out.append("&quot;")
      case '\'' => out.append("&apos;")
      case c if c < 0x20 => out.append("&#x").append(Integer.toHexString(c).toUpperCase).append(';')
      case c => out.append(c)
    out.toString
