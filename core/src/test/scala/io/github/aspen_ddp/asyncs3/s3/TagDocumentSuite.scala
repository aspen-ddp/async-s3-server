package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.ObjectTags
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class TagDocumentSuite extends AnyFunSuite:
  private def parse(body: String) = TagDocument.parse(body.getBytes(UTF_8))

  private def document(content: String) = s"<Tagging>$content</Tagging>"
  private def set(tags: String*) = s"<TagSet>${tags.mkString}</TagSet>"
  private def tag(content: String) = s"<Tag>$content</Tag>"
  private def pair(key: String, value: String) = tag(s"<Key>$key</Key><Value>$value</Value>")

  test("a set round trips, its text not trimmed"):
    val tags = ObjectTags.of(Seq("a&b" -> "<x>", "\"é\"" -> "", " spaced " -> " too  ")).toOption.get
    val rendered = TagDocument.render(tags)
    assert(String(rendered, UTF_8).contains(
      s"""<Tagging xmlns="${XmlWriter.S3Namespace}"><TagSet><Tag><Key> spaced </Key><Value> too  </Value></Tag>"""))
    assert(TagDocument.parse(rendered) == Right(tags))
    val signs = ObjectTags.of(Seq(" a+b=c " -> " +d=e+ ", "=" -> "+", "+" -> " = ")).toOption.get
    assert(TagDocument.parse(TagDocument.render(signs)) == Right(signs))

  test("no tags are an empty TagSet"):
    assert(String(TagDocument.render(ObjectTags.Empty), UTF_8).endsWith("<TagSet></TagSet></Tagging>"))
    assert(TagDocument.parse(TagDocument.render(ObjectTags.Empty)) == Right(ObjectTags.Empty))
    assert(parse(document("<TagSet/>")) == Right(ObjectTags.Empty))

  test("any namespace or none, whitespace between elements, and either order in a Tag"):
    val expected = ObjectTags.of(Seq("a" -> "1", "b" -> "2"))
    val content = set("\n ", pair("b", "2"), "\n ", tag("\n<Value>1</Value> <Key>a</Key>\n"))
    assert(parse(document(s"\n$content\n")) == expected)
    assert(parse(s"""<Tagging xmlns="${XmlWriter.S3Namespace}">$content</Tagging>""") == expected)
    assert(parse(s"""<t:Tagging xmlns:t="urn:other">${set()}</t:Tagging>""") == Right(ObjectTags.Empty))

  test("anything else is MalformedXML"):
    val good = pair("a", "1")
    for body <- Seq(
        "", "not XML", "<Tagging>",
        s"<Other>${set(good)}</Other>",
        set(good),
        document(""),
        document(good),
        document(set(good) + set()),
        document(set(good) + "<Other/>"),
        document(set(good) + "text"),
        document(set(good, "<Other/>")),
        document(set(good, "text")),
        document(set(tag(""))),
        document(set(tag("<Value>1</Value>"))),
        document(set(tag("<Key>a</Key>"))),
        document(set(tag("<Key>a</Key><Key>b</Key><Value>1</Value>"))),
        document(set(tag("<Key>a</Key><Key>b</Key>"))),
        document(set(tag("<Key>a</Key><Value>1</Value><Value>2</Value>"))),
        document(set(tag("<Key>a</Key><Value>1</Value><Other/>"))),
        document(set(tag("<Key>a</Key><Value>1</Value>text"))),
        document(set(tag("<Key><b/>a</Key><Value>1</Value>"))),
        document(set(tag("<Key>a</Key><Value><b/>1</Value>")))) do
      assert(parse(body) == Left(S3Error.MalformedXML()), body)

  test("a well-formed document of no valid tag set is InvalidTag"):
    def numbered(n: Int) = parse(document(set((1 to n).map(i => pair(s"k$i", "v"))*)))
    assert(numbered(10).map(_.size) == Right(10))
    for result <- Seq(numbered(11), parse(document(set(pair("a", "1"), pair("a", "2")))),
        parse(document(set(pair("", "1"))))) do
      assert(result.left.toOption.map(_.code).contains("InvalidTag"), result)
