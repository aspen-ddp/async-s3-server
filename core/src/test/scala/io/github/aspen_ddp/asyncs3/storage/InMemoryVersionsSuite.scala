package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import org.scalatest.funsuite.AnyFunSuite

class InMemoryVersionsSuite extends AnyFunSuite:

  private val Writer = AccountId.hashOf("WRITER")
  private val Other = AccountId.hashOf("OTHER")
  private val Enabled = Some(BucketVersioning.Enabled)
  private val Suspended = Some(BucketVersioning.Suspended)

  /** The content and `noncurrentSince` of each version of `k`, newest first */
  private def since(versions: InMemoryVersions[String]): List[(Option[String], Option[Long])] =
    versions.iteratorFrom("k").next()._2.map(v => v.content -> v.noncurrentSince)

  test("noncurrentSince is when another became current, is cleared by promotion and set anew by the next write"):
    val versions = InMemoryVersions[String]()
    versions.write("k", Some("one"), Writer, 10, Enabled)
    val two = versions.write("k", Some("two"), Writer, 20, Enabled)
    assert(since(versions) == List(Some("two") -> None, Some("one") -> Some(20L)))
    val marker = versions.write("k", None, Writer, 30, Enabled)
    assert(since(versions) == List(None -> None, Some("two") -> Some(30L), Some("one") -> Some(20L)))
    versions.remove("k", marker.id)
    assert(since(versions) == List(Some("two") -> None, Some("one") -> Some(20L)))
    versions.write("k", Some("three"), Writer, 40, Enabled)
    assert(since(versions) == List(Some("three") -> None, Some("two") -> Some(40L), Some("one") -> Some(20L)))
    // Removing an archived version changes no other's time
    versions.remove("k", two.id)
    assert(since(versions) == List(Some("three") -> None, Some("one") -> Some(20L)))

  test("a write when Suspended replaces the null version while it is current"):
    val versions = InMemoryVersions[String]()
    versions.write("k", Some("one"), Writer, 10, Enabled)
    versions.write("k", Some("null"), Writer, 20, Suspended)
    val made = versions.write("k", Some("again"), Writer, 30, Suspended)
    assert(made.id == VersionIds.Null)
    assert(since(versions) == List(Some("again") -> None, Some("one") -> Some(20L)))

  test("a write when Suspended replaces the null version while it is archived, and archives the current one"):
    val versions = InMemoryVersions[String]()
    versions.write("k", Some("null"), Writer, 10, None)
    versions.write("k", Some("one"), Writer, 20, Enabled)
    versions.write("k", Some("two"), Writer, 30, Enabled)
    versions.write("k", None, Writer, 40, Suspended)
    assert(since(versions) == List(None -> None, Some("two") -> Some(40L), Some("one") -> Some(30L)))
    assert(versions.current("k").map(_.id).contains(VersionIds.Null))

  test("each version keeps its writer through archiving, promotion and a change of its content"):
    val versions = InMemoryVersions[String]()
    val one = versions.write("k", Some("one"), Writer, 10, Enabled)
    val two = versions.write("k", Some("two"), Other, 20, Enabled)
    assert(versions.find("k", one.id).map(_.owner).contains(Writer))
    versions.remove("k", two.id)
    assert(versions.current("k").map(_.owner).contains(Writer))
    versions.write("k", None, Other, 30, Enabled)
    versions.replace("k", one.id, "changed")
    assert(versions.iteratorFrom("k").next()._2.map(_.owner) == List(Other, Writer))
