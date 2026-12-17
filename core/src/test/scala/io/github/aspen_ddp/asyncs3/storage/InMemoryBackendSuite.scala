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

  test("copyObject is NotImplemented until Phase 2"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    Try(Await.result(backend.copyObject(CopyObjectRequest("b1", "k", CopySource("b1", "s"), "o")), 5.seconds)) match
      case Failure(_: S3Error.NotImplemented) => ()
      case other => fail(s"expected NotImplemented, got $other")

  test("a completion with a precondition is NotImplemented"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val u = await(backend.createMultipartUpload(CreateUploadRequest("b1", "k", "o")))
    val bytes = "x".getBytes(java.nio.charset.StandardCharsets.UTF_8)
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(bytes)
    val p = await(backend.uploadPart(UploadPartRequest("b1", "k", u.uploadId, 1, 1, ByteStream(bytes),
      Future.successful(BodyDigests(1, md5, None)))))
    val request = CompleteUploadRequest("b1", "k", u.uploadId, Vector(CompletedPart(1, p.etag)))
    Try(Await.result(backend.completeMultipartUpload(request.copy(precondition = Some(WritePrecondition.IfNoneMatch))),
      5.seconds)) match
      case Failure(_: S3Error.NotImplemented) => ()
      case other => fail(s"expected NotImplemented, got $other")
    assert(await(backend.completeMultipartUpload(request)).partsCount.contains(1))

  test("lastModified comes from the clock, truncated to the millisecond"):
    val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123456789Z"), ZoneOffset.UTC)
    val backend = InMemoryBackend(clock)
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(Array.emptyByteArray)
    val info = await(backend.putObject(PutObjectRequest("b1", "k", 0, ByteStream.empty,
      Future.successful(BodyDigests(0, md5, None)), "o")))
    assert(info.lastModified == Instant.parse("2026-12-06T08:09:10.123Z"))
