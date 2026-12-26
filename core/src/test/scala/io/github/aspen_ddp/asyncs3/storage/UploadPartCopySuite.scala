package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.ByteStream
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

/** What `uploadPartCopy`'s default does that the conformance suite cannot see from outside a backend. */
class UploadPartCopySuite extends AnyFunSuite:
  private given ExecutionContext = ExecutionContext.global

  test("an uploadPart that throws, rather than fail its future, fails the copy and cancels the source's body"):
    @volatile var cancelled = false
    val source = new ByteStream:
      def read() = ByteStream.empty.read()
      def cancel() = cancelled = true
    val inner = InMemoryBackend()
    val backend = new StorageBackend:
      export inner.{getObject as _, uploadPart as _, uploadPartCopy as _, *}
      def getObject(request: GetObjectRequest) =
        Future.successful(ObjectData(ObjectInfo("k", 1, "abc", Instant.EPOCH, AccountId.hashOf("o")), None, source))
      def uploadPart(request: UploadPartRequest) = throw IllegalStateException("thrown")
    def await[T](f: Future[T]): T = Await.result(f, 5.seconds)
    await(inner.createBucket(CreateBucketRequest("b", AccountId.hashOf("o"))))
    val upload = await(inner.createMultipartUpload(CreateUploadRequest("b", "dst", AccountId.hashOf("o"))))
    val failure = await(backend.uploadPartCopy(UploadPartCopyRequest("b", "dst", upload.uploadId, 1,
      CopySource("b", "k"))).failed)
    assert(failure.getMessage == "thrown")
    assert(cancelled)
