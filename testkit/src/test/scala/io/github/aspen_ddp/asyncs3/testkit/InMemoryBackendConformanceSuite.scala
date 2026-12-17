package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend
import org.scalatest.funsuite.AsyncFunSuite
import scala.concurrent.ExecutionContext

/** The conformance suite with one backend, on the global pool, shared by every test: the tests' fresh names keep
  * them apart.
  */
class InMemoryBackendConformanceSuite extends AsyncFunSuite with BucketConformance with ObjectConformance with ListingConformance
  with MultipartConformance:
  protected val backend = InMemoryBackend()(using ExecutionContext.global)
