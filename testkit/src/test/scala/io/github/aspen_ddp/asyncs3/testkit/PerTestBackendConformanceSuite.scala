package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{InMemoryBackend, Permission}
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

/** The conformance suite as amoebas3 runs it: a fresh backend per test, built in `withFixture`, running on the
  * suite's serial `executionContext` (so test code that blocks the test thread deadlocks and times out), in a
  * suite with `IntegrationTestSuite`'s members, and `settle()` waiting as Aspen's would.
  */
class PerTestBackendConformanceSuite extends AspenShapedSuite with StorageBackendConformance:
  private var current: InMemoryBackend = scala.compiletime.uninitialized
  /** The tests that called `settle()`, by their number in `ran`: a test may call it more than once. */
  private val settled = ConcurrentHashMap.newKeySet[Int]()
  private val ran = AtomicInteger()

  protected def backend: InMemoryBackend =
    if current == null then throw IllegalStateException("backend read outside a test") else current

  protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]): Future[Unit] =
    backend.setGrants(bucket, grants)

  override protected def runLifecycle(bucket: String, now: Instant): Option[Future[Unit]] =
    Some(Future(backend.runLifecycle(now)))

  override def subFixtureSetup(): Unit =
    current = InMemoryBackend()(using executionContext)
    ran.incrementAndGet()

  override def subFixtureTeardown(): Unit = current = null

  override protected def settle(): Future[Unit] =
    settled.add(ran.get)
    waitForTransactionsToComplete()

  test("settle ran after every conformance test"):
    // Registered last, so every conformance test selected (all, or those a filter picks) ran before it; `ran`
    // counts this test too, which is not settled.
    assert(ran.get >= 1 && settled.size == ran.get - 1)
