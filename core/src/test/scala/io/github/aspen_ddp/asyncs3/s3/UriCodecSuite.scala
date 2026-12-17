package io.github.aspen_ddp.asyncs3.s3

import org.scalatest.funsuite.AnyFunSuite

class UriCodecSuite extends AnyFunSuite:

  test("decodes escapes and UTF-8"):
    assert(UriCodec.decode("a%20b%2Fc%E2%9C%93", plusIsSpace = false).contains("a b/c✓"))
    assert(UriCodec.decode("%2f%e2%9c%93", plusIsSpace = false).contains("/✓"))

  test("plus is literal in paths and a space in queries"):
    assert(UriCodec.decode("a+b", plusIsSpace = false).contains("a+b"))
    assert(UriCodec.decode("a+b", plusIsSpace = true).contains("a b"))
    assert(UriCodec.decode("a%2Bb", plusIsSpace = true).contains("a+b"))

  test("unescaped chars are bytes of a Latin-1 byte string, decoded as UTF-8 with the escapes"):
    // Raw UTF-8 "é" (C3 A9) arrives from the adapter as the chars U+00C3 U+00A9.
    assert(UriCodec.decode("\u00C3\u00A9%C3%A9", plusIsSpace = false).contains("éé"))
    assert(UriCodec.decode("\u00C3\u00A9", plusIsSpace = false).contains("é"))

  test("chars above U+00FF, or raw bytes that are not UTF-8, are rejected"):
    assert(UriCodec.decode("✓x", plusIsSpace = false).isEmpty)
    assert(UriCodec.decode("\u00E9", plusIsSpace = false).isEmpty)

  test("bad escapes and invalid UTF-8 are rejected"):
    // U+0663 is an Arabic-Indic digit three, which Character.digit accepts
    for s <- Seq("%", "%4", "%zz", "%C3", "%FF%FE", "a%G0", "%\u0663\u0663", "%\uFF13\uFF13") do
      assert(UriCodec.decode(s, plusIsSpace = false).isEmpty, s)

  test("decodeBytes keeps raw bytes without a UTF-8 check"):
    assert(UriCodec.decodeBytes("caf%C3%A9", plusIsSpace = false).map(_.toSeq)
      .contains(Seq(0x63, 0x61, 0x66, 0xC3, 0xA9).map(_.toByte)))
    assert(UriCodec.decodeBytes("%FF", plusIsSpace = false).map(_.toSeq).contains(Seq(0xFF.toByte)))
    assert(UriCodec.decode("%FF", plusIsSpace = false).isEmpty)
    assert(UriCodec.decodeBytes("a+b", plusIsSpace = true).map(_.toSeq).contains("a b".getBytes.toSeq))
    assert(UriCodec.decodeBytes("%G1", plusIsSpace = false).isEmpty)
    assert(UriCodec.decodeBytes("\u0100", plusIsSpace = false).isEmpty)
