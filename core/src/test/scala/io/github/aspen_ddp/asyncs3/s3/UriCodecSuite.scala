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

  test("raw non-ASCII characters pass through"):
    assert(UriCodec.decode("✓x", plusIsSpace = false).contains("✓x"))

  test("bad escapes and invalid UTF-8 are rejected"):
    for s <- Seq("%", "%4", "%zz", "%C3", "%FF%FE", "a%G0") do
      assert(UriCodec.decode(s, plusIsSpace = false).isEmpty, s)
