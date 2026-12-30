package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{InMemoryBackend, Permission}
import java.time.Instant
import org.scalatest.funsuite.AsyncFunSuite
import scala.concurrent.{ExecutionContext, Future}

/** The conformance suite with one backend, on the global pool, shared by every test: the tests' fresh names keep
  * them apart.
  */
class InMemoryBackendConformanceSuite extends AsyncFunSuite with StorageBackendConformance with ObjectLockConformance:
  protected val backend: InMemoryBackend = InMemoryBackend()(using ExecutionContext.global)

  protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]) =
    backend.setGrants(bucket, grants)

  override protected def runLifecycle(bucket: String, now: Instant): Option[Future[Unit]] =
    Some(Future(backend.runLifecycle(now)))
