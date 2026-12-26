package io.github.aspen_ddp.asyncs3.s3

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8

/** Runs code with `System.err` captured, to look at it or to keep expected stack traces out of the test output. */
object CapturedErr:

  /** The result of `f`, and what was printed meanwhile, by other suites too. Suites run at once in one JVM, and those
    * of the modules in class loaders of their own, so the lock is on a class that all of them share: else one capture
    * would undo another.
    */
  def apply[T](f: => T): (T, String) = classOf[System].synchronized:
    val saved = System.err
    val captured = ByteArrayOutputStream()
    System.setErr(PrintStream(captured, true, UTF_8))
    val result =
      try f
      finally System.setErr(saved)
    (result, captured.toString(UTF_8))
