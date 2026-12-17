package io.github.aspen_ddp.asyncs3.xml

import java.io.ByteArrayInputStream
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.{Element, Node}

/** Parses documents in tests with the JDK's namespace-aware DOM parser, which rejects anything not well-formed. */
object TestXml:

  def parse(bytes: Array[Byte]): Element =
    val f = DocumentBuilderFactory.newInstance()
    f.setNamespaceAware(true)
    f.newDocumentBuilder().parse(new ByteArrayInputStream(bytes)).getDocumentElement

  /** The element children of `e`, in order, as (local name, text content). */
  def children(e: Element): Vector[(String, String)] =
    val nodes = e.getChildNodes
    (0 until nodes.getLength).map(nodes.item).collect:
      case c: Element => c.getLocalName -> c.getTextContent
    .toVector

  def child(e: Element, name: String): Option[String] = children(e).collectFirst { case (`name`, v) => v }
