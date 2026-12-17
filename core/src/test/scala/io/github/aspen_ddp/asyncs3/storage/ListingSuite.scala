package io.github.aspen_ddp.asyncs3.storage

import org.scalatest.funsuite.AnyFunSuite

class ListingSuite extends AnyFunSuite:

  test("Utf8Order compares code points, unlike String.compareTo"):
    assert("\uE000".compareTo("\uD83D\uDE00") > 0)
    assert(Listing.Utf8Order.compare("\uE000", "\uD83D\uDE00") < 0)
    assert(Listing.Utf8Order.compare("ab", "abc") < 0 && Listing.Utf8Order.compare("abc", "abc") == 0)

  test("start is the greater of prefix and after"):
    assert(Listing.start("foo", None) == "foo")
    assert(Listing.start("foo", Some("bar")) == "foo")
    assert(Listing.start("foo", Some("foo/x")) == "foo/x")
    assert(Listing.start("", Some("\uD83D\uDE00")) == "\uD83D\uDE00")

  test("page stops reading at the first key past the prefix, and one item past a full page"):
    def counted(ks: Seq[String]) =
      var n = 0
      (ks.iterator.map { k => n += 1; k -> k }, () => n)
    val ks = (1 to 9).map(i => s"a$i") ++ (1 to 9).map(i => s"b$i")
    val (it1, read1) = counted(ks)
    assert(Listing.page(it1, "a", None, None, 100).entries.size == 9 && read1() == 10)
    val (it2, read2) = counted(ks)
    val p = Listing.page(it2, "", None, None, 2)
    assert(p.entries == Vector("a1", "a2") && p.truncated && p.nextAfter.contains("a2") && read2() == 3)

  test("an empty delimiter is none, and a negative maxKeys is refused"):
    val ks = Seq("a/1", "a/2").map(k => k -> k)
    assert(Listing.page(ks.iterator, "", Some(""), None, 10).entries == Vector("a/1", "a/2"))
    intercept[IllegalArgumentException](Listing.page(ks.iterator, "", None, None, -1))
