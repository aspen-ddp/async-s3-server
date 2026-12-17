package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.StorageBackend
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.{Args, Assertion, Reporter}
import org.scalatest.events.{Event, TestFailed, TestSucceeded}
import org.scalatest.funsuite.{AnyFunSuite, AsyncFunSuite}
import java.util.concurrent.{Executors, TimeUnit}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class ConformanceSupportSuite extends AnyFunSuite:

  private class Probe(body: () => Future[Assertion], settled: () => Future[Unit], limit: FiniteDuration)
    extends AsyncFunSuite with ConformanceSupport:
    val settles = AtomicInteger()
    protected def backend: StorageBackend = throw IllegalStateException("no backend")
    override protected def settle(): Future[Unit] =
      settles.incrementAndGet()
      settled()
    override protected def conformanceTimeout: FiniteDuration = limit
    conformance("probe")(body())

  /** Runs the probe; its events and the number of settles. */
  private def run(body: () => Future[Assertion], settled: () => Future[Unit] = () => Future.unit,
    limit: FiniteDuration = 5.seconds): (Vector[Event], Int) =
    val probe = Probe(body, settled, limit)
    val events = ConcurrentLinkedQueue[Event]()
    val reporter = new Reporter:
      def apply(e: Event): Unit = events.add(e)
    probe.run(None, Args(reporter)).waitUntilCompleted()
    (events.asScala.toVector, probe.settles.get)

  private def failedMessage(events: Vector[Event]): String =
    events.collectFirst { case f: TestFailed => f.message }.getOrElse(fail(s"no TestFailed in $events"))

  test("a passing test passes and settles once"):
    val (events, settles) = run(() => Future.successful(succeed))
    assert(settles == 1)
    assert(events.count(_.isInstanceOf[TestSucceeded]) == 1 && !events.exists(_.isInstanceOf[TestFailed]))

  test("a failing test still settles, and reports the body's failure"):
    val (events, settles) = run(() => Future.successful(assert("boom" == "bang", "boom")))
    assert(settles == 1)
    assert(failedMessage(events).contains("boom"))

  test("a test that never completes fails after the timeout"):
    val start = System.nanoTime()
    val (events, settles) = run(() => Future.never, limit = 200.millis)
    assert((System.nanoTime() - start).nanos < 5.seconds)
    assert(failedMessage(events).contains("probe did not complete within 200 milliseconds"))
    assert(settles == 1)

  test("a failing settle fails an otherwise passing test"):
    val (events, _) = run(() => Future.successful(succeed), () => Future.failed(IllegalStateException("stuck")))
    assert(failedMessage(events).contains("stuck"))

  test("a settle that never completes fails the test after the timeout"):
    val start = System.nanoTime()
    val (events, _) = run(() => Future.successful(succeed), () => Future.never, limit = 200.millis)
    assert((System.nanoTime() - start).nanos < 5.seconds)
    assert(failedMessage(events).contains("probe: settle() did not complete within 200 milliseconds"))

  test("settle runs only after the body has completed"):
    val timer = Executors.newSingleThreadScheduledExecutor()
    @volatile var bodyDone = false
    val seen = ConcurrentLinkedQueue[Boolean]()
    val body = Promise[Assertion]()
    try
      val (events, _) = run(
        () =>
          timer.schedule((() => { bodyDone = true; body.success(succeed) }): Runnable, 100, TimeUnit.MILLISECONDS)
          body.future,
        () => { seen.add(bodyDone); Future.unit })
      assert(seen.asScala.toList == List(true))
      assert(!events.exists(_.isInstanceOf[TestFailed]))
    finally timer.shutdown()
