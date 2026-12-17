package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.ByteBuffer
import java.time.{Clock, Instant, ZoneOffset}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Failure, Try}

class InMemoryBackendSuite extends AnyFunSuite:

  given ExecutionContext = ExecutionContext.global

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  private class Recording extends ByteStream:
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] = Future.successful(None)
    def cancel(): Unit = cancelled = true

  test("a bucket's creation time comes from the clock"):
    val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123Z"), ZoneOffset.UTC)
    assert(await(InMemoryBackend(clock).createBucket(CreateBucketRequest("b1", "o"))).created == Instant.parse("2026-12-06T08:09:10.123Z"))

  test("a creation time is truncated to the millisecond"):
    val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123456789Z"), ZoneOffset.UTC)
    assert(await(InMemoryBackend(clock).createBucket(CreateBucketRequest("b1", "o"))).created ==
      Instant.parse("2026-12-06T08:09:10.123Z"))

  test("listMultipartUploads results carry the markers to continue from"):
    val r = ListUploadsResult(Vector.empty, Vector.empty, truncated = true, nextAfterKey = Some("k"), nextAfterUploadId = Some("u"))
    assert(r.nextAfterKey.contains("k") && r.nextAfterUploadId.contains("u"))

  test("multipart requests carry the checksum type, the whole-object checksum and the object size"):
    val crc = Checksum(ChecksumAlgorithm.CRC32, "AAAAAA==")
    assert(CreateUploadRequest("b1", "k", "o", checksumType = Some(ChecksumType.FullObject)).checksumType
      .contains(ChecksumType.FullObject))
    assert(UploadInfo("k", "u", Instant.EPOCH, "o", checksumType = Some(ChecksumType.Composite)).checksumType
      .contains(ChecksumType.Composite))
    val complete = CompleteUploadRequest("b1", "k", "u", Vector.empty, checksum = Some(crc), objectSize = Some(10L))
    assert(complete.checksum.contains(crc) && complete.objectSize.contains(10L))

  test("operations run on the backend's ExecutionContext, not the caller's thread"):
    val runs = java.util.concurrent.atomic.AtomicInteger()
    val counting = new ExecutionContext:
      def execute(r: Runnable): Unit =
        runs.incrementAndGet()
        ExecutionContext.global.execute(r)
      def reportFailure(t: Throwable): Unit = ExecutionContext.global.reportFailure(t)
    val backend = InMemoryBackend()(using counting)
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    assert(runs.get > 0)

  test("object and multipart operations are NotImplemented until their chunks"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val digests = Future.never: Future[BodyDigests]
    val (putBody, partBody) = (Recording(), Recording())
    val calls: Seq[Future[?]] = Seq(
      backend.putObject(PutObjectRequest("b1", "k", 0, putBody, digests, "o")),
      backend.getObject(GetObjectRequest("b1", "k")),
      backend.headObject(HeadObjectRequest("b1", "k")),
      backend.deleteObject(DeleteObjectRequest("b1", "k")),
      backend.deleteObjects(DeleteObjectsRequest("b1", Vector(ObjectIdentifier("k")))),
      backend.listObjects(ListObjectsRequest("b1")),
      backend.createMultipartUpload(CreateUploadRequest("b1", "k", "o")),
      backend.uploadPart(UploadPartRequest("b1", "k", "u", 1, 0, partBody, digests)),
      backend.completeMultipartUpload(CompleteUploadRequest("b1", "k", "u", Vector.empty)),
      backend.abortMultipartUpload(AbortUploadRequest("b1", "k", "u")),
      backend.listParts(ListPartsRequest("b1", "k", "u")),
      backend.listMultipartUploads(ListUploadsRequest("b1")),
      backend.copyObject(CopyObjectRequest("b1", "k", CopySource("b1", "s"), "o")))
    for f <- calls do
      Try(Await.result(f, 5.seconds)) match
        case Failure(_: S3Error.NotImplemented) => ()
        case other => fail(s"expected NotImplemented, got $other")
    assert(putBody.cancelled && partBody.cancelled)
