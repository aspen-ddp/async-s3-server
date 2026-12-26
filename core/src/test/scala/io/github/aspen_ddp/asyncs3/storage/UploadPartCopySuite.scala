package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always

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
    val upload = await(inner.createMultipartUpload(CreateUploadRequest(Always, "b", "dst", AccountId.hashOf("o"))))
    val failure = await(backend.uploadPartCopy(UploadPartCopyRequest(Always, Always, "b", "dst", upload.uploadId, 1,
      CopySource("b", "k"))).failed)
    assert(failure.getMessage == "thrown")
    assert(cancelled)

  /** Counts the calls that read the source and that store the part. */
  private class Counting(inner: InMemoryBackend) extends StorageBackend:
    export inner.{getObject as _, uploadPart as _, uploadPartCopy as _, *}
    @volatile var gets = 0
    @volatile var parts = 0
    def getObject(request: GetObjectRequest) =
      gets += 1
      inner.getObject(request)
    def uploadPart(request: UploadPartRequest) =
      parts += 1
      inner.uploadPart(request)

  test("the target is authorized before the source is asked for, and the source before it is read"):
    def await[T](f: Future[T]): T = Await.result(f, 5.seconds)
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    val owner = AccountId.hashOf("o")
    val inner = InMemoryBackend()
    val backend = Counting(inner)
    for name <- Seq("from", "to") do await(inner.createBucket(CreateBucketRequest(name, owner)))
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(Array[Byte](1))
    await(inner.putObject(PutObjectRequest(Always, "from", "k", 1, ByteStream(Array[Byte](1)),
      Future.successful(BodyDigests(1, md5, None)), owner)))
    val upload = await(inner.createMultipartUpload(CreateUploadRequest(Always, "to", "dst", owner)))
    def copy(authorize: Authorize, authorizeSource: Authorize) =
      backend.uploadPartCopy(UploadPartCopyRequest(authorize, authorizeSource, "to", "dst", upload.uploadId, 1,
        CopySource("from", "k")))

    assert(await(copy(refuse, Always).failed) == S3Error.AccessDenied())
    assert(backend.gets == 0 && backend.parts == 0)
    assert(await(copy(Always, refuse).failed) == S3Error.AccessDenied())
    assert(backend.gets == 1 && backend.parts == 0)
    assert(await(copy(Always, Always)).size == 1)
