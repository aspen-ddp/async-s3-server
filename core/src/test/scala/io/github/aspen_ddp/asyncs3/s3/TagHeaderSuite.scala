package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.ObjectTags
import org.scalatest.funsuite.AnyFunSuite

class TagHeaderSuite extends AnyFunSuite:
  private def parse(values: String*) = TagHeader.parse(Headers(values.map("X-Amz-Tagging" -> _)*))

  private def decoded(value: String): Vector[(String, String)] =
    parse(value).fold(e => fail(s"$value: ${e.code}"), _.entries)

  private def code(values: String*) = parse(values*).left.toOption.map(_.code)

  test("names and values, decoded as a query's"):
    assert(decoded("foo=bar&bar") == Vector("bar" -> "", "foo" -> "bar"))
    assert(decoded("a=b+c%26%3D%C3%A9") == Vector("a" -> "b c&=é"))
    assert(decoded("a=b=c") == Vector("a" -> "b=c"))
    assert(decoded("a=1&&b=2&") == Vector("a" -> "1", "b" -> "2"))
    assert(decoded("a%3Db+c=") == Vector("a=b c" -> ""))
    assert(decoded("a%2Bb=c%2Bd&+lead+=%20trail+&q%22%3C=%3D%26%C3%A9") ==
      Vector(" lead " -> " trail ", "a+b" -> "c+d", "q\"<" -> "=&é"))

  test("no header, and an empty one, are no tags"):
    assert(TagHeader.parse(Headers("Content-Type" -> "text/plain")) == Right(ObjectTags.Empty))
    assert(parse("") == Right(ObjectTags.Empty))

  test("what is no tag set is InvalidTag, judged once decoded"):
    for value <- Seq("=v", "a=1&a=2", "a=1&%61=2", "aws%3Ax=1", "a=%01", (1 to 11).map(i => s"k$i=v").mkString("&")) do
      assert(code(value).contains("InvalidTag"), value)
    assert(decoded("%C3%A9" * 64 + "=v") == Vector("é" * 64 -> "v"))
    assert(code("%C3%A9" * 65 + "=v").contains("InvalidTag"))

  test("a header that does not decode, or is sent twice, is InvalidArgument"):
    for value <- Seq("a=%zz", "a=%FF", "%zz=a", "a=%4") do assert(code(value).contains("InvalidArgument"), value)
    assert(code("a=1", "b=2").contains("InvalidArgument"))
    assert(code("a=1", "a=1").contains("InvalidArgument"))
