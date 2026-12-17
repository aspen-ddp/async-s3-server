package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.{InMemoryBackend, StorageBackend}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

/** The conformance suite as amoeba-s3 runs it: a fresh backend per test, built in `withFixture`, running on the
  * suite's serial `executionContext` (so test code that blocks the test thread deadlocks and times out), in a
  * suite with `IntegrationTestSuite`'s members, and `settle()` waiting as Aspen's would.
  */
class PerTestBackendConformanceSuite extends AspenShapedSuite with BucketConformance with ObjectConformance with ListingConformance
  with MultipartConformance:
  private var current: StorageBackend = scala.compiletime.uninitialized
  private val settles = AtomicInteger()
  private val ran = AtomicInteger()

  protected def backend: StorageBackend =
    if current == null then throw IllegalStateException("backend read outside a test") else current

  override def subFixtureSetup(): Unit =
    current = InMemoryBackend()(using executionContext)
    ran.incrementAndGet()

  override def subFixtureTeardown(): Unit = current = null

  override protected def settle(): Future[Unit] =
    settles.incrementAndGet()
    waitForTransactionsToComplete()

  test("settle ran after every conformance test"):
    // This test is registered last, so every conformance test ran before it.
    assert(ran.get == testNames.size && settles.get == testNames.size - 1)
