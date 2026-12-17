package io.github.aspen_ddp.asyncs3.testkit

import java.nio.file.{Files, Path, Paths}
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters.*

/** The conformance code must never block a thread: on a serial or lockstep context a blocked test thread hangs the
  * run, and `conformanceTimeout` cannot rescue it. This scans testkit's main sources for blocking calls.
  */
class NoBlockingSuite extends AnyFunSuite:

  private val Blocking = Seq("Await.", "Thread.sleep", "CountDownLatch", ".wait(", "blocking(")

  private def sources: Vector[Path] =
    val root = Seq("testkit/src/main/scala", "src/main/scala").map(Paths.get(_)).find(Files.isDirectory(_))
      .getOrElse(fail("testkit's main sources not found"))
    Files.walk(root).iterator.asScala.filter(_.toString.endsWith(".scala")).toVector

  test("testkit's main sources make no blocking call"):
    val found = for
      file <- sources
      (line, n) <- Files.readAllLines(file).asScala.zipWithIndex
      if Blocking.exists(line.contains)
    yield s"$file:${n + 1}: ${line.trim}"
    assert(sources.nonEmpty)
    assert(found.isEmpty, found.mkString("\n"))
