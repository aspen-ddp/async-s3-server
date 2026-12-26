package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{CorsConfiguration, CorsRule}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class CorsDocumentSuite extends AnyFunSuite:

  private def parse(document: String) = CorsDocument.parse(document.getBytes(UTF_8))

  private def configuration(rules: String*) =
    parse(rules.map(r => s"<CORSRule>$r</CORSRule>").mkString("<CORSConfiguration>", "", "</CORSConfiguration>"))

  private val Get = "<AllowedMethod>GET</AllowedMethod>"
  private val AnyOrigin = "<AllowedOrigin>*</AllowedOrigin>"

  /** A document of one rule, good but for `extra`. */
  private def withElements(extra: String) = configuration(Get + AnyOrigin + extra)

  private def method(value: String) = configuration(s"<AllowedMethod>$value</AllowedMethod>$AnyOrigin")
  private def origin(value: String) = configuration(s"$Get<AllowedOrigin>$value</AllowedOrigin>")
  private def allowed(value: String) = withElements(s"<AllowedHeader>$value</AllowedHeader>")
  private def exposed(value: String) = withElements(s"<ExposeHeader>$value</ExposeHeader>")
  private def maxAge(value: String) = withElements(s"<MaxAgeSeconds>$value</MaxAgeSeconds>")

  private def assertCode(result: Either[S3Error, CorsConfiguration], code: String, clue: String): Unit =
    assert(result.left.toOption.map(_.code).contains(code), s"$clue: $result")

  private def assertNamed(result: Either[S3Error, CorsConfiguration], value: String): Unit =
    assertCode(result, "InvalidRequest", value)
    assert(result.left.toOption.exists(_.getMessage.contains(value)), s"$value: $result")

  test("a document is read, and written, in its order"):
    val document =
      """<?xml version="1.0" encoding="UTF-8"?>
        |<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        |  <CORSRule>
        |    <MaxAgeSeconds>3000</MaxAgeSeconds>
        |    <ExposeHeader>x-amz-request-id</ExposeHeader>
        |    <AllowedOrigin>https://b.example</AllowedOrigin>
        |    <AllowedMethod>PUT</AllowedMethod>
        |    <ID>uploads &amp; more</ID>
        |    <AllowedHeader>x-amz-*</AllowedHeader>
        |    <AllowedMethod>DELETE</AllowedMethod>
        |    <ExposeHeader>ETag</ExposeHeader>
        |    <AllowedOrigin>https://a.example</AllowedOrigin>
        |    <AllowedHeader>Content-Type</AllowedHeader>
        |  </CORSRule>
        |  <CORSRule>
        |    <AllowedHeader>*</AllowedHeader>
        |    <AllowedHeader>authorization</AllowedHeader>
        |    <ExposeHeader>b</ExposeHeader>
        |    <ExposeHeader>a</ExposeHeader>
        |    <AllowedMethod>POST</AllowedMethod>
        |    <AllowedMethod>HEAD</AllowedMethod>
        |    <AllowedMethod>GET</AllowedMethod>
        |    <AllowedOrigin>http://*.example</AllowedOrigin>
        |    <AllowedOrigin>null</AllowedOrigin>
        |    <ID>second</ID>
        |    <MaxAgeSeconds>2147483647</MaxAgeSeconds>
        |  </CORSRule>
        |</CORSConfiguration>""".stripMargin
    val expected = CorsConfiguration(Vector(
      CorsRule(Vector("PUT", "DELETE"), Vector("https://b.example", "https://a.example"),
        Vector("x-amz-*", "Content-Type"), Vector("x-amz-request-id", "ETag"), Some(3000), Some("uploads & more")),
      CorsRule(Vector("POST", "HEAD", "GET"), Vector("http://*.example", "null"), Vector("*", "authorization"),
        Vector("b", "a"), Some(Int.MaxValue), Some("second"))))
    assert(parse(document) == Right(expected))
    val rendered = CorsDocument.render(expected)
    assert(CorsDocument.parse(rendered) == Right(expected))
    assert(new String(rendered, UTF_8)
      .startsWith(XmlWriter.Declaration + s"""<CORSConfiguration xmlns="${XmlWriter.S3Namespace}">"""))

  test("what is not set is not written"):
    val minimal = CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector("*"))))
    val rendered = new String(CorsDocument.render(minimal), UTF_8)
    for name <- Seq("<ID", "<AllowedHeader", "<ExposeHeader", "<MaxAgeSeconds") do
      assert(!rendered.contains(name), name)
    assert(parse(rendered) == Right(minimal))

  test("values are trimmed"):
    assert(configuration("<AllowedMethod>\n  GET\n  </AllowedMethod><AllowedOrigin> https://a </AllowedOrigin>" +
      "<ID> i </ID><AllowedHeader> h </AllowedHeader><ExposeHeader> e </ExposeHeader>" +
      "<MaxAgeSeconds> 5 </MaxAgeSeconds>") == Right(CorsConfiguration(Vector(
      CorsRule(Vector("GET"), Vector("https://a"), Vector("h"), Vector("e"), Some(5), Some("i"))))))

  test("a body that is not a CORSConfiguration with rules is MalformedXML"):
    for body <- Seq("", "<a", s"<Cors><CORSRule>$Get$AnyOrigin</CORSRule></Cors>", "<CORSConfiguration/>",
      "<CORSConfiguration>text</CORSConfiguration>") do
      assertCode(parse(body), "MalformedXML", body)

  test("an element that has no place is MalformedXML"):
    assertCode(withElements("<AllowedHeaders>a</AllowedHeaders>"), "MalformedXML", "in a rule")
    assertCode(withElements("<ID><b/></ID>"), "MalformedXML", "in a value")
    assertCode(configuration(s"<AllowedMethod>GET<b/></AllowedMethod>$AnyOrigin"), "MalformedXML", "in a method")
    val beside = s"<CORSConfiguration><Rule/><CORSRule>$Get$AnyOrigin</CORSRule></CORSConfiguration>"
    assertCode(parse(beside), "MalformedXML", "beside the rules")

  test("text where a rule belongs is ignored"):
    assert(parse(s"<CORSConfiguration>text<CORSRule>more$Get$AnyOrigin</CORSRule></CORSConfiguration>").isRight)

  test("a rule without a method or an origin is MalformedXML"):
    assertCode(configuration(AnyOrigin), "MalformedXML", "no method")
    assertCode(configuration(Get), "MalformedXML", "no origin")

  test("an ID or MaxAgeSeconds given twice is MalformedXML"):
    assertCode(withElements("<ID>a</ID><ID>a</ID>"), "MalformedXML", "two IDs")
    assertCode(withElements("<MaxAgeSeconds>1</MaxAgeSeconds><MaxAgeSeconds>1</MaxAgeSeconds>"), "MalformedXML",
      "two ages")

  test("MaxAgeSeconds that is no integer from 0 to 2147483647 is MalformedXML"):
    for value <- Seq("-1", "x", "2147483648", "") do
      assertCode(maxAge(value), "MalformedXML", value)
    for value <- Seq("0", "2147483647") do
      assert(maxAge(value).isRight, value)

  test("over 100 rules are InvalidRequest"):
    assert(configuration(Seq.fill(100)(Get + AnyOrigin)*).map(_.rules.size) == Right(100))
    assertCode(configuration(Seq.fill(101)(Get + AnyOrigin)*), "InvalidRequest", "101 rules")

  test("an ID over 255 characters is InvalidRequest"):
    assert(withElements(s"<ID>${"a" * 255}</ID>").isRight)
    assert(withElements(s"<ID>${"\ud83d\ude00" * 255}</ID>").isRight)
    assertCode(withElements(s"<ID>${"a" * 256}</ID>"), "InvalidRequest", "256")

  test("an ID that XML 1.0 cannot say, as an XML 1.1 document can, is InvalidRequest"):
    val rule = s"<CORSRule><ID>a&#x1;b</ID>$Get$AnyOrigin</CORSRule>"
    assertCode(parse(s"""<?xml version="1.1"?><CORSConfiguration>$rule</CORSConfiguration>"""), "InvalidRequest", "#x1")

  test("a method other than the five is InvalidRequest, naming it"):
    for value <- Seq("get", "OPTIONS", "*") do assertNamed(method(value), value)
    assertCode(method(""), "InvalidRequest", "empty")
    for value <- CorsDocument.Methods do assert(method(value).isRight, value)

  test("too many wildcards are InvalidRequest, naming the value"):
    assertNamed(origin("a*b*"), "a*b*")
    assertNamed(allowed("x-*-*"), "x-*-*")
    assertNamed(exposed("x-*"), "x-*")

  test("an origin that is empty or not visible ASCII is InvalidRequest"):
    for value <- Seq("", "https://a b", "https://\u00e9", "a&#x7F;") do
      assertCode(origin(value), "InvalidRequest", value)

  test("a header that is no header name is InvalidRequest"):
    assertCode(allowed("x y"), "InvalidRequest", "a space")
    assertCode(allowed(""), "InvalidRequest", "empty")
    assertCode(exposed("x\ny"), "InvalidRequest", "a newline")
    assertCode(exposed("x&#xD;&#xA;y"), "InvalidRequest", "CR LF")
    assertCode(exposed(""), "InvalidRequest", "empty")
    assertCode(exposed("a:b"), "InvalidRequest", "a colon")

  test("structure is judged before the number of rules, and that before values"):
    val badValue = s"<AllowedMethod>get</AllowedMethod>$AnyOrigin"
    assertCode(configuration(Seq.fill(100)(badValue) :+ Get*), "MalformedXML", "structure over count")
    assertCode(configuration(badValue, Get), "MalformedXML", "structure over values")
    assert(configuration(Seq.fill(101)(badValue)*).left.toOption.exists(_.getMessage.contains("100")))
