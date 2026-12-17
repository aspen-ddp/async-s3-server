package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend
import org.scalatest.funsuite.AsyncFunSuite
import scala.concurrent.ExecutionContext

/** The bucket and object areas run on a backend that serves bucket and object operations only. */
class ObjectStageConformanceSuite extends AsyncFunSuite with BucketConformance with ObjectConformance:
  protected val backend = StagedBackend(InMemoryBackend()(using ExecutionContext.global), StagedBackend.Stage.Objects)
