package io.github.aspen_ddp.asyncs3.auth

import org.scalatest.funsuite.AnyFunSuite

class AccountIdSuite extends AnyFunSuite:

  private val Text = "0123456789abcdef" * 4

  test("parse reads 64 lowercase hex digits, and toString writes them"):
    assert(AccountId.parse(Text).map(_.toString) == Some(Text))

  test("parse refuses uppercase, another length and other characters"):
    for text <- Seq(Text.toUpperCase, Text.dropRight(1), Text + "0", Text.dropRight(1) + "g", "") do
      assert(AccountId.parse(text).isEmpty, text)

  test("hashOf is the SHA-256 of the UTF-8"):
    assert(AccountId.hashOf("a").toString == "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb")

  test("an id is equal by value, with its hash code"):
    val (a, b) = (AccountId.parse(Text).get, AccountId.parse(Text).get)
    assert(a == b && a.hashCode == b.hashCode)
    assert(a != AccountId.hashOf("a"))

  test("an id is made of 32 bytes, and gives a copy of them"):
    val bytes = Array.tabulate[Byte](32)(i => (i * 9).toByte)
    val id = AccountId(bytes)
    assert(id.bytes.sameElements(bytes))
    assert(AccountId.parse(id.toString) == Some(id))
    bytes(0) = 1
    id.bytes(1) = 1
    assert(id.bytes.sameElements(Array.tabulate[Byte](32)(i => (i * 9).toByte)))

  test("an id of another number of bytes is refused"):
    for n <- Seq(0, 31, 33) do
      assertThrows[IllegalArgumentException](AccountId(new Array[Byte](n)))

  test("random ids differ"):
    assert(Vector.fill(100)(AccountId.random()).distinct.size == 100)
