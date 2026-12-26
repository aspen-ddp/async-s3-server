package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{InMemoryBackend, PartInfo, StorageBackend, UploadPartCopyRequest}
import scala.concurrent.{ExecutionContext, Future}

/** `inner`, but for UploadPartCopy, which records each request and is answered by `copy`. */
class PartCopyStubBackend(inner: InMemoryBackend)(copy: UploadPartCopyRequest => Future[PartInfo])
    extends StorageBackend:
  export inner.{uploadPartCopy as _, *}

  @volatile var requests: Vector[UploadPartCopyRequest] = Vector.empty

  override def uploadPartCopy(request: UploadPartCopyRequest)(using ExecutionContext): Future[PartInfo] =
    requests :+= request
    copy(request)
