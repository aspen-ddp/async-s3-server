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

  test("multipart operations are NotImplemented until their chunk"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val calls: Seq[Future[?]] = Seq(
      backend.listParts(ListPartsRequest("b1", "k", "u")),
      backend.listMultipartUploads(ListUploadsRequest("b1")),
      backend.copyObject(CopyObjectRequest("b1", "k", CopySource("b1", "s"), "o")))
    for f <- calls do
      Try(Await.result(f, 5.seconds)) match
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

  test("later-phase object fields are NotImplemented, and a refused PUT's body is cancelled"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val body = Recording()
    for f <- Seq[Future[?]](
        backend.putObject(PutObjectRequest("b1", "k", 0, body, Future.never, "o",
          precondition = Some(WritePrecondition.IfNoneMatch))),
        backend.getObject(GetObjectRequest("b1", "k", versionId = Some("v"))),
        backend.headObject(HeadObjectRequest("b1", "k", versionId = Some("v"))),
        backend.deleteObject(DeleteObjectRequest("b1", "k", versionId = Some("v")))) do
      Try(await(f)) match
        case Failure(_: S3Error.NotImplemented) => ()
        case other => fail(s"expected NotImplemented, got $other")
    assert(body.cancelled)

  test("deleteObjects with a versionId is NotImplemented and deletes nothing"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(Array.emptyByteArray)
    await(backend.putObject(PutObjectRequest("b1", "a", 0, ByteStream.empty,
      Future.successful(BodyDigests(0, md5, None)), "o")))
    val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a", Some("v1")))
    Try(await(backend.deleteObjects(DeleteObjectsRequest("b1", ids)))) match
      case Failure(_: S3Error.NotImplemented) => ()
      case other => fail(s"expected NotImplemented, got $other")
    assert(await(backend.headObject(HeadObjectRequest("b1", "a"))).key == "a")

  test("a PUT whose digests disagree with its length is IncompleteBody"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val digests = BodyDigests(3, new Array[Byte](16), None)
    val f = backend.putObject(PutObjectRequest("b1", "k", 4, ByteStream("abc".getBytes), Future.successful(digests), "o"))
    assert(Try(await(f)).failed.get.isInstanceOf[S3Error.IncompleteBody])

  test("served buffers are read-only, so a reader cannot change the stored object"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val bytes = "abc".getBytes
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(bytes)
    await(backend.putObject(PutObjectRequest("b1", "k", 3, ByteStream(bytes), Future.successful(BodyDigests(3, md5, None)), "o")))
    bytes(0) = 'z'.toByte // the caller's array is not the stored one either
    val buf = await(await(backend.getObject(GetObjectRequest("b1", "k"))).body.read()).get
    assert(buf.isReadOnly)
    val again = await(await(backend.getObject(GetObjectRequest("b1", "k"))).body.read()).get
    assert(again.get(0) == 'a'.toByte)

  test("lastModified comes from the clock, truncated to the millisecond"):
    val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123456789Z"), ZoneOffset.UTC)
    val backend = InMemoryBackend(clock)
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(Array.emptyByteArray)
    val info = await(backend.putObject(PutObjectRequest("b1", "k", 0, ByteStream.empty,
      Future.successful(BodyDigests(0, md5, None)), "o")))
    assert(info.lastModified == Instant.parse("2026-12-06T08:09:10.123Z"))

  test("a range select picks outside the object is InvalidRange, not a short body"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", "o")))
    val bytes = "abc".getBytes
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(bytes)
    await(backend.putObject(PutObjectRequest("b1", "k", 3, ByteStream(bytes), Future.successful(BodyDigests(3, md5, None)), "o")))
    for range <- Seq(ByteRange(1, 3), ByteRange(2, 1), ByteRange(-1, 1)) do
      Try(await(backend.getObject(GetObjectRequest("b1", "k", _ => Right(Some(range)))))) match
        case Failure(e: S3Error.InvalidRange) => assert(e.actualObjectSize == 3, range)
        case other => fail(s"$range: expected InvalidRange, got $other")
