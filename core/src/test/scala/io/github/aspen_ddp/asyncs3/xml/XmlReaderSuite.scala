package io.github.aspen_ddp.asyncs3.xml

import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class XmlReaderSuite extends AnyFunSuite:

  private def parse(xml: String) = XmlReader.parse(xml.getBytes(UTF_8))

  test("parses nested elements by local name, with or without a namespace"):
    for xml <- Seq(
        """<?xml version="1.0" encoding="UTF-8"?><A xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><B> x </B><B>y</B></A>""",
        """<A><B> x </B><B>y</B></A>""") do
      val a = parse(xml).toOption.get
      assert(a.name == "A")
      assert(a.childrenNamed("B").map(_.text) == Vector(" x ", "y"))
      assert(a.child("B").map(_.text).contains(" x "))
      assert(a.child("C").isEmpty)

  test("text joins character data and CDATA, decoding entities and UTF-8"):
    assert(parse("<K>a&amp;b<![CDATA[<c>]]>é</K>").map(_.text) == Right("a&b<c>é"))

  test("an empty element has empty text and no children"):
    for xml <- Seq("<A/>", "<A></A>") do
      assert(parse(xml) == Right(XmlElement("A", Vector.empty, "")))

  test("not well-formed, empty or truncated input is MalformedXML"):
    for xml <- Seq("", "<A>", "<A></B>", "not xml", "<A/><B/>") do
      assert(parse(xml) == Left(S3Error.MalformedXML()), xml)

  test("a DOCTYPE is MalformedXML and no entity is resolved"):
    for xml <- Seq(
        """<!DOCTYPE A [<!ENTITY e "x">]><A>&e;</A>""",
        """<!DOCTYPE A [<!ENTITY e SYSTEM "file:///etc/passwd">]><A>&e;</A>""",
        """<!DOCTYPE A SYSTEM "file:///etc/passwd"><A/>""") do
      assert(parse(xml) == Left(S3Error.MalformedXML()), xml)

  test("a document with more elements than maxElements is MalformedXML"):
    assert(XmlReader.parse("<A><B/><C/></A>".getBytes(UTF_8), maxElements = 3).isRight)
    assert(XmlReader.parse("<A><B/><C/><D/></A>".getBytes(UTF_8), maxElements = 3) == Left(S3Error.MalformedXML()))

  test("an element says whether it has attributes, namespace declarations and schema hints not being any"):
    val xsi = s"xmlns:xsi='${XmlReader.XsiNamespace}'"
    for attributes <- Seq("", "xmlns='urn:x' xmlns:a='urn:a'", s"$xsi xsi:schemaLocation='urn:x x.xsd'",
        s"$xsi xsi:noNamespaceSchemaLocation='x.xsd'") do
      assert(parse(s"<A $attributes/>").map(_.hasAttributes) == Right(false), attributes)
    for attributes <- Seq("value='x'", "xmlns:a='urn:a' a:value='x'", "xml:space='preserve'", s"$xsi xsi:type='T'",
        s"$xsi xsi:nil='true'", "schemaLocation='x'") do
      assert(parse(s"<A $attributes/>").map(_.hasAttributes) == Right(true), attributes)
    val nested = parse("<A><B value='x'/></A>").toOption.get
    assert(!nested.hasAttributes && nested.child("B").exists(_.hasAttributes))

  test("leafText reads a unique leaf child"):
    val a = parse("<A><B>x</B><C><D/></C><E>1</E><E>2</E></A>").toOption.get
    assert(a.leafText("B") == Right(Some("x")) && a.leafText("Z") == Right(None))
    assert(a.leafText("C").left.exists(_.isInstanceOf[S3Error.MalformedXML]))
    assert(a.leafText("E").left.exists(_.isInstanceOf[S3Error.MalformedXML]))
