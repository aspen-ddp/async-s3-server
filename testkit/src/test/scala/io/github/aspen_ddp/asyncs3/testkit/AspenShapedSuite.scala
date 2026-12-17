package io.github.aspen_ddp.asyncs3.testkit

import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{FutureOutcome, Tag, compatible}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration

/** The members a subclass of Aspen's `IntegrationTestSuite` (`aspen/src/test/scala/io/github/aspen_ddp/aspen/
  * IntegrationTestSuite.scala`) sees, with its `AsyncFunSuite` and `Matchers`, and its `withFixture` shape. A
  * conformance trait whose member names clash with them fails to compile in a suite extending this one.
  */
abstract class AspenShapedSuite extends AsyncFunSuite with Matchers:
  var net: AnyRef = scala.compiletime.uninitialized
  var client: AnyRef = scala.compiletime.uninitialized
  var radicle: AnyRef = scala.compiletime.uninitialized
  var testName: String = "NO_TEST"

  def userTypeFactories: List[AnyRef] = Nil

  // Aspen's types are stood in for by AnyRef: only the names and parameter shapes matter here.
  def testIda: AnyRef = "ida"
  def testIdaFor(name: String): AnyRef = testIda
  def testPoolMaxSliceSize: Option[Int] = None
  def testBackendMaxSliceSize: Option[Int] = None
  def testStoreMaxSliceSize: Option[Long] = None
  def testStoreMaxSliceSizeFor(name: String): Option[Long] = testStoreMaxSliceSize
  def testThreading: ExecutionContext => AnyRef = ec => ec
  def testHostOptions: AnyRef = "options"
  def testHostOptionsFor(name: String): AnyRef = testHostOptions
  def setDeviceState(id: AnyRef)(f: AnyRef => AnyRef): Future[Unit] = Future.unit
  def setStoreSize(storeId: AnyRef, size: Long): Future[Unit] = Future.unit
  def forceShuttingDown(id: AnyRef): Future[Unit] = Future.unit

  def subFixtureSetup(): Unit = ()
  def subFixtureTeardown(): Unit = ()

  inline def atest(testName: String, testTags: Tag*)(testFun: => Future[compatible.Assertion]): Unit =
    test(testName, testTags*):
      testFun.flatMap(result => waitForTransactionsToComplete().map(_ => result))

  override def withFixture(test: NoArgAsyncTest): FutureOutcome =
    testName = test.name
    subFixtureSetup()
    complete {
      super.withFixture(test)
    } lastly {
      subFixtureTeardown()
      testName = "NO_TEST"
    }

  def waitForTransactionsToComplete(): Future[Unit] = Future.unit

  def handleEvents(): Unit = ()

  def within[T](limit: FiniteDuration, what: String)(f: Future[T]): Future[T] = f
