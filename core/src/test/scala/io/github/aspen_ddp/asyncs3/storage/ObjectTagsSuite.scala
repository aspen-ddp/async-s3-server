package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.s3.S3Error
import org.scalatest.funsuite.AnyFunSuite

class ObjectTagsSuite extends AnyFunSuite:
  private def valid(entries: (String, String)*): ObjectTags =
    ObjectTags.of(entries).fold(e => fail(s"$entries: ${e.getMessage}"), identity)

  private def invalid(entries: (String, String)*): Unit = ObjectTags.of(entries) match
    case Left(e: S3Error.InvalidTag) => assert(e.code == "InvalidTag" && e.status == 400)
    case other => fail(s"$entries: $other")

  private def numbered(n: Int) = (1 to n).map(i => s"k$i" -> s"v$i")

  test("at most 10 tags"):
    assert(valid(numbered(10)*).size == 10)
    invalid(numbered(11)*)

  test("no tags are Empty"):
    assert(valid() == ObjectTags.Empty && ObjectTags.Empty.isEmpty && ObjectTags.Empty.size == 0)
    assert(!valid("a" -> "").isEmpty)

  test("a key of 1 to 128 UTF-8 bytes"):
    for key <- Seq("k", "k" * 128, "é" * 64) do assert(valid(key -> "v").entries == Vector(key -> "v"))
    for key <- Seq("", "k" * 129, "é" * 65) do invalid(key -> "v")

  test("a value of 0 to 256 UTF-8 bytes"):
    for value <- Seq("", "v" * 256, "é" * 128) do assert(valid("k" -> value).entries == Vector("k" -> value))
    for value <- Seq("v" * 257, "é" * 129) do invalid("k" -> value)

  test("no key twice, case and all"):
    invalid("a" -> "1", "b" -> "2", "a" -> "3")
    invalid("a" -> "1", "a" -> "1")
    assert(valid("a" -> "1", "A" -> "1").size == 2)

  test("no key that AWS reserves"):
    for key <- Seq("aws:x", "AWS:x", "aWs:", "aws:") do invalid(key -> "v")
    assert(valid("aws" -> "aws:x", "awsx:" -> "", "x-aws:" -> "").size == 3)

  test("no control characters, and none that XML cannot hold, in key or value"):
    for text <- Seq("\u0001", "\t", "\n", "\r", "\u007f", "\u0085", "\ud800", "\udc00", "\uffff") do
      invalid(s"a${text}b" -> "v")
      invalid("k" -> s"a${text}b")
    assert(valid(" a b " -> " \ud83d\ude00<&> ").entries == Vector(" a b " -> " \ud83d\ude00<&> "))

  test("the entries are sorted by key, in UTF-8 byte order"):
    assert(valid("b" -> "1", "a" -> "2").entries == Vector("a" -> "2", "b" -> "1"))
    // U+FFFD sorts before U+1F600 in UTF-8, and after it in UTF-16
    assert(valid("\ud83d\ude00" -> "1", "\ufffd" -> "2", "B" -> "3").entries.map(_._1) ==
      Vector("B", "\ufffd", "\ud83d\ude00"))

  test("what was stored is taken as it is"):
    val entries = numbered(11).toVector :+ ("aws:x" -> "\u0001")
    assert(ObjectTags.stored(entries).entries == entries)
    val tags = valid("b" -> "1", "a" -> "2")
    assert(ObjectTags.stored(tags.entries) == tags && ObjectTags.stored(Nil) == ObjectTags.Empty)
