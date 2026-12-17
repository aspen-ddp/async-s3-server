package io.github.aspen_ddp.asyncs3.xml

import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class XmlWriterSuite extends AnyFunSuite:

  test("escape handles markup and control characters"):
    assert(XmlWriter.escape("""a<b>&"c"'""") == "a&lt;b&gt;&amp;&quot;c&quot;&apos;")
    assert(XmlWriter.escape("x\ty\u0001") == "x&#x9;y&#x1;")
    assert(XmlWriter.escape("\u001f") == "&#x1F;")
    assert(XmlWriter.escape("héllo/✓") == "héllo/✓")

  test("writes a nested document with attributes and empty elements"):
    val w = XmlWriter().open("A", "xmlns" -> XmlWriter.S3Namespace).leaf("B", "1 < 2").empty("C").leaf("D", "")
    val s = new String(w.close().toBytes, UTF_8)
    assert(s == """<?xml version="1.0" encoding="UTF-8"?>""" + "\n" +
      """<A xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><B>1 &lt; 2</B><C/><D></D></A>""")

  test("attribute values are escaped"):
    val s = new String(XmlWriter().empty("A", "v" -> "a\"<b").toBytes, UTF_8)
    assert(s.endsWith("""<A v="a&quot;&lt;b"/>"""))

  test("toBytes with an open element, or an unmatched close, throws"):
    assertThrows[IllegalStateException](XmlWriter().open("A").toBytes)
    assertThrows[IllegalStateException](XmlWriter().close())

  test("tab, newline and CR in text survive a parser round trip"):
    val doc = TestXml.parse(XmlWriter().open("A").leaf("B", "a\tb\nc\rd <&>").close().toBytes)
    assert(TestXml.child(doc, "B").contains("a\tb\nc\rd <&>"))

  test("text writes escaped content inside the open element"):
    val s = new String(XmlWriter().open("A", "v" -> "1").text("x&y").close().toBytes, UTF_8)
    assert(s.endsWith("""<A v="1">x&amp;y</A>"""))
