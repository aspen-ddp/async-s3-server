package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{CopyObjectRequest, InMemoryBackend, ObjectInfo, StorageBackend}
import scala.concurrent.Future

/** `inner`, but for CopyObject, which records each request and copies an object described by `source` (a `Left` is
  * the backend's failure to find it): it judges `selectSource` on it and answers `result`.
  */
class CopyStubBackend(inner: InMemoryBackend, source: Either[S3Error, ObjectInfo], result: ObjectInfo)
    extends StorageBackend:
  export inner.{copyObject as _, *}

  @volatile var requests: Vector[CopyObjectRequest] = Vector.empty

  override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
    requests :+= request
    source.flatMap(request.selectSource).fold(Future.failed, _ => Future.successful(result))
