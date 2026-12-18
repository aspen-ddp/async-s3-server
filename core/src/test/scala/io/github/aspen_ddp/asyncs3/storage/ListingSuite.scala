package io.github.aspen_ddp.asyncs3.storage

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8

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

  test("pager: entries Continue, a new group SkipGroup, its later keys SkipGroup, past the prefix Done"):
    val p = Listing.Pager[String]("p/", Some("/"), None, 10)
    assert(p.start == "p/")
    assert(p.offer("a", "a") == Listing.Step.Continue) // before the prefix: ignored
    assert(p.offer("p/1", "p/1") == Listing.Step.Continue)
    assert(p.offer("p/d/1", "x") == Listing.Step.SkipGroup("p/d/"))
    assert(p.offer("p/d/2", "x") == Listing.Step.SkipGroup("p/d/"))
    assert(p.offer("q", "q") == Listing.Step.Done)
    assert(p.done)
    assert(p.result == ListingPage(Vector(Listed.Entry("p/1", "p/1"), Listed.CommonPrefix("p/d/")), false))

  test("pager: after inside a group skips that group; a key skipped by the caller is never missed"):
    val p = Listing.Pager[String]("", Some("/"), Some("a/x"), 10)
    assert(p.offer("a/y", "a/y") == Listing.Step.SkipGroup("a/"))
    assert(p.offer("c", "c") == Listing.Step.Continue) // the caller sought past a/ and left b out
    assert(p.result.entries == Vector("c") && p.result.commonPrefixes.isEmpty)

  test("pager: a full page is truncated by the next item, even one found after a skipped group"):
    val p = Listing.Pager[String]("", Some("/"), None, 1)
    assert(p.offer("a/1", "x") == Listing.Step.SkipGroup("a/"))
    assert(p.offer("b", "b") == Listing.Step.Done)
    assert(p.result.truncated && p.result.nextAfter.contains("a/"))

  test("a pager counts a key offered twice twice, and after skips both"):
    val p = Listing.Pager[Int]("", None, None, 2)
    assert(p.offer("a", 1) == Listing.Step.Continue)
    assert(p.offer("a", 2) == Listing.Step.Continue)
    assert(p.offer("b", 3) == Listing.Step.Done)
    assert(p.result == ListingPage(Vector(Listed.Entry("a", 1), Listed.Entry("a", 2)), true))
    val q = Listing.Pager[Int]("", None, Some("a"), 2)
    assert(q.offer("a", 1) == Listing.Step.Continue)
    assert(q.offer("a", 2) == Listing.Step.Continue)
    assert(q.offer("b", 3) == Listing.Step.Continue)
    assert(q.result == ListingPage(Vector(Listed.Entry("b", 3)), false))

  test("pager: maxKeys 0 is done before any offer and not truncated"):
    val p = Listing.Pager[String]("", None, None, 0)
    assert(p.done && p.offer("a", "a") == Listing.Step.Done && p.result == ListingPage(Vector.empty, false))

  test("successorBytes is greater than every key starting with the group, and the least such byte string"):
    assert(Listing.successorBytes("a/").toSeq == "a0".getBytes(UTF_8).toSeq)
    val g = "x\uE000" // ends in a 3-byte character
    val s = Listing.successorBytes(g)
    val bytes = g.getBytes(UTF_8)
    assert(s.length == bytes.length && s.last == (bytes.last + 1).toByte && s.init.sameElements(bytes.init))
    intercept[IllegalArgumentException](Listing.successorBytes(""))

  test("pager: startBytes is past the group of after, else the UTF-8 of start"):
    assert(Listing.Pager[String]("", Some("/"), Some("a/x"), 10).startBytes.toSeq == Listing.successorBytes("a/").toSeq)
    assert(Listing.Pager[String]("", Some("/"), Some("d/"), 10).startBytes.toSeq == Listing.successorBytes("d/").toSeq)
    assert(Listing.Pager[String]("p/", Some("/"), Some("a"), 10).startBytes.toSeq == "p/".getBytes(UTF_8).toSeq)
    assert(Listing.Pager[String]("", None, Some("a/x"), 10).startBytes.toSeq == "a/x".getBytes(UTF_8).toSeq)
    // after before the prefix: its group is not one of this listing's
    assert(Listing.Pager[String]("p/", Some("/"), Some("a/x"), 10).startBytes.toSeq == "p/".getBytes(UTF_8).toSeq)
