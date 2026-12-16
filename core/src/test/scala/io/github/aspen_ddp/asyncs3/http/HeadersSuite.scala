package io.github.aspen_ddp.asyncs3.http

import org.scalatest.funsuite.AnyFunSuite

class HeadersSuite extends AnyFunSuite:

  test("get is case-insensitive and returns the first value"):
    val h = Headers("Content-Type" -> "a", "content-type" -> "b")
    assert(h.get("CONTENT-TYPE") == Some("a"))
    assert(h.getAll("content-type") == Vector("a", "b"))

  test("set replaces every case variant"):
    assert(Headers("X-A" -> "1", "x-a" -> "2").set("x-A", "3").entries == Vector("x-A" -> "3"))

  test("add appends and contains is case-insensitive"):
    val h = Headers.empty.add("A", "1").add("a", "2")
    assert(h.entries == Vector("A" -> "1", "a" -> "2"))
    assert(h.contains("a"))
    assert(!h.contains("b"))
    assert(h.get("b").isEmpty)
