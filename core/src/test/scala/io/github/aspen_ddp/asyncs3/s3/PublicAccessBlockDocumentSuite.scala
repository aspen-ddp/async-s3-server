package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.PublicAccessBlock
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class PublicAccessBlockDocumentSuite extends AnyFunSuite:

  private def parse(document: String) = PublicAccessBlockDocument.parse(document.getBytes(UTF_8))

  private def configuration(elements: String) =
    parse(s"<PublicAccessBlockConfiguration>$elements</PublicAccessBlockConfiguration>")

  test("what is written is read"):
    val values = Seq(false, true)
    for a <- values; b <- values; c <- values; d <- values do
      val block = PublicAccessBlock(a, b, c, d)
      assert(PublicAccessBlockDocument.parse(PublicAccessBlockDocument.render(block)) == Right(block))
    val rendered = new String(PublicAccessBlockDocument.render(PublicAccessBlock(ignorePublicAcls = true)), UTF_8)
    assert(rendered == XmlWriter.Declaration +
      s"""<PublicAccessBlockConfiguration xmlns="${XmlWriter.S3Namespace}">""" +
      "<BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls>" +
      "<BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets>" +
      "</PublicAccessBlockConfiguration>")

  test("one left out is false"):
    assert(configuration("<BlockPublicPolicy>true</BlockPublicPolicy>") ==
      Right(PublicAccessBlock(blockPublicPolicy = true)))
    assert(configuration("") == Right(PublicAccessBlock()))
    assert(parse("<PublicAccessBlockConfiguration/>") == Right(PublicAccessBlock()))

  test("values are trimmed"):
    assert(configuration("<BlockPublicAcls>\n  true\n </BlockPublicAcls>") ==
      Right(PublicAccessBlock(blockPublicAcls = true)))

  test("whitespace between the elements counts for nothing"):
    val both = "\n  <BlockPublicAcls>true</BlockPublicAcls>\r\n\t<IgnorePublicAcls>true</IgnorePublicAcls>\n"
    assert(configuration(both) ==
      Right(PublicAccessBlock(blockPublicAcls = true, ignorePublicAcls = true)))
    assert(configuration("\n") == Right(PublicAccessBlock()))

  test("what is not such a document is MalformedXML"):
    def malformed(result: Either[S3Error, PublicAccessBlock], clue: String) =
      assert(result.left.toOption.map(_.code).contains("MalformedXML"), s"$clue: $result")
    for body <- Seq("", "true", "<a", "<Other/>") do
      malformed(parse(body), body)
    for elements <- Seq("<Other>true</Other>",
        "<BlockPublicAcls>true</BlockPublicAcls><BlockPublicAcls>true</BlockPublicAcls>",
        "<BlockPublicAcls>yes</BlockPublicAcls>", "<BlockPublicAcls>TRUE</BlockPublicAcls>", "<BlockPublicAcls/>",
        "<BlockPublicAcls>true<a/></BlockPublicAcls>",
        "true", "false", "x<BlockPublicAcls>true</BlockPublicAcls>", "<BlockPublicAcls>true</BlockPublicAcls>\n x") do
      malformed(configuration(elements), elements)
