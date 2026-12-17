package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend
import org.scalatest.funsuite.AsyncFunSuite
import scala.concurrent.ExecutionContext

/** The bucket, object and listing areas run on a backend that serves no multipart operation. */
class ListingStageConformanceSuite
  extends AsyncFunSuite with BucketConformance with ObjectConformance with ListingConformance:
  protected val backend = StagedBackend(InMemoryBackend()(using ExecutionContext.global), StagedBackend.Stage.Listing)
