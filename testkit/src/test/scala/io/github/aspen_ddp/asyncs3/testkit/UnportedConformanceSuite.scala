package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend

/** The tests not yet moved to an area trait. Removed once they all are. */
class UnportedConformanceSuite extends StorageBackendConformance:
  protected val backend = InMemoryBackend()
