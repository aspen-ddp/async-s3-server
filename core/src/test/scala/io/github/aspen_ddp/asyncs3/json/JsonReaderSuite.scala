package io.github.aspen_ddp.asyncs3.json

import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class JsonReaderSuite extends AnyFunSuite:
  import Json.*

  private def parse(document: String) = JsonReader.parse(document.getBytes(UTF_8))

  private def refused(document: String): Unit =
    assert(parse(document).isLeft, document.take(100))

  test("values are read"):
    val tokens = Seq("{", "\"a\"", ":", "[", "1", ",", "-2.5e3", ",", "true", ",", "false", ",", "null", ",", "\"x\"",
      "]", ",", "\"b\"", ":", "{", "}", "}")
    val expected = Obj(Vector(
      "a" -> Arr(Vector(Num("1"), Num("-2.5e3"), Bool(true), Bool(false), Null, Str("x"))),
      "b" -> Obj(Vector.empty)))
    assert(parse(tokens.mkString) == Right(expected))
    assert(parse(tokens.mkString(" \t\r\n", " \t\r\n", " \t\r\n")) == Right(expected))
    for number <- Seq("0", "-0", "10.25", "1E+2", "3e-7") do
      assert(parse(number) == Right(Num(number)), number)
    assert(parse("[]") == Right(Arr(Vector.empty)))

  test("strings are decoded"):
    val document = """"\"\\\/\b\f\n\r\t\u002a\ud83d\ude00é""""
    assert(parse(document) == Right(Str("\"\\/\b\f\n\r\t*\ud83d\ude00\u00e9")))
    assert(parse("\"\ud83d\ude00\\u00E9\"") == Right(Str("\ud83d\ude00\u00e9")))

  test("what is not JSON is refused"):
    for document <- Seq("", " ", "{", "[", "\"a", """{"a":1,}""", "[1,]", "[1 2]", """{"a" 1}""", "{1:2}", "01", "1.",
        ".1", "1e", "-", "+1", "NaN", "Infinity", "tru", "nullx", "'a'", "{a:1}", "\"a\nb\"", "\"\u0000\"", "\"\\x\"",
        "\"\\u12\"", "\"\\u12g4\"", "\"\\u\uff11\uff12\uff13\uff14\"", "\"\\", """"\ud83d"""", """"\ude00"""",
        """"\ud83d\u0041"""", """"\ud83dx"""", "\uff11", "{} {}", "1 2", "// no\n1", "/* no */ 1", "\ufeff{}",
        "\u00a0{}", """{"a":1,"a":2}""", """{"a":1,"\u0061":2}""", """[{"b":{"a":1,"a":1}}]""") do
      refused(document)

  test("invalid UTF-8 is refused"):
    for bytes <- Seq(Seq(0xff), Seq(0xc0, 0xaf), Seq(0xed, 0xa0, 0x80), Seq(0xc3)) do
      val document = ('"'.toInt +: bytes :+ '"'.toInt).map(_.toByte).toArray
      assert(JsonReader.parse(document).isLeft, bytes)

  test("32 levels are read and 33 are not"):
    def arrays(n: Int) = "[" * n + "]" * n
    def objects(n: Int) = """{"a":""" * (n - 1) + "{}" + "}" * (n - 1)
    for document <- Seq(arrays(32), objects(32)) do
      assert(parse(document).isRight, document)
    for document <- Seq(arrays(33), objects(33), "[" * 100000, """{"a":""" * 100000) do
      refused(document)

  test("only what is not JSON is said not to be"):
    assert(parse("{").left.exists(_.startsWith("Not JSON: ")))
    val twice = parse("""{"a":1,"a":2}""")
    assert(twice == Left("The name \"a\" is given twice in one object, at character 10"))
    assert(parse("[" * 33) == Left("Arrays and objects nest more than 32 deep, at character 32"))
