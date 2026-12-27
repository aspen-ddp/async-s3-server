package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.ObjectOwnership
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class OwnershipDocumentSuite extends AnyFunSuite:
  private def parse(body: String) = OwnershipDocument.parse(body.getBytes(UTF_8))

  private def document(rules: String) = s"<OwnershipControls>$rules</OwnershipControls>"
  private def rule(content: String) = s"<Rule>$content</Rule>"
  private def value(v: String) = s"<ObjectOwnership>$v</ObjectOwnership>"

  test("each value round trips, as S3 names it"):
    assert(ObjectOwnership.values.toSeq.map(_.name) ==
      Seq("BucketOwnerEnforced", "BucketOwnerPreferred", "ObjectWriter"))
    for ownership <- ObjectOwnership.values do
      val rendered = OwnershipDocument.render(ownership)
      val text = String(rendered, UTF_8)
      assert(text.contains(s"""<OwnershipControls xmlns="${XmlWriter.S3Namespace}">"""), text)
      assert(text.contains(rule(value(ownership.name))), text)
      assert(OwnershipDocument.parse(rendered) == Right(ownership))

  test("whitespace around elements and values is no matter"):
    assert(parse(document(s"\n  ${rule(s"\n    ${value(" ObjectWriter ")}\n  ")}\n")) ==
      Right(ObjectOwnership.ObjectWriter))

  test("anything but one rule with one known value is MalformedXML"):
    val good = value("ObjectWriter")
    for body <- Seq(
        document(""),
        document(rule("")),
        document(rule(good) + rule(good)),
        document(rule(good + good)),
        document(rule(good + value("BucketOwnerPreferred"))),
        document(rule(value("Nobody"))),
        document(rule(value("objectwriter"))),
        document(rule(value(""))),
        document(rule(value("<Other/>ObjectWriter"))),
        document(rule(good + "<Other/>")),
        document(rule(good) + "<Other/>"),
        document(rule(good) + "text"),
        document(rule("text" + good)),
        document(good),
        s"<Other>${rule(good)}</Other>",
        "not XML",
        "") do
      assert(parse(body) == Left(S3Error.MalformedXML()), body)
