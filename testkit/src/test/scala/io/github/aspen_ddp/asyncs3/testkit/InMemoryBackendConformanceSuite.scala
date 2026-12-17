package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend

class InMemoryBackendConformanceSuite extends StorageBackendConformance:
  protected val backend = InMemoryBackend()
