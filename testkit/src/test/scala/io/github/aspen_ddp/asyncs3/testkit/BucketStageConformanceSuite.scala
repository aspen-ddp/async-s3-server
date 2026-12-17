package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend
import org.scalatest.funsuite.AsyncFunSuite
import scala.concurrent.ExecutionContext

/** The bucket area runs on a backend that serves bucket operations only. */
class BucketStageConformanceSuite extends AsyncFunSuite with BucketConformance:
  protected val backend = StagedBackend(InMemoryBackend()(using ExecutionContext.global), StagedBackend.Stage.Buckets)
