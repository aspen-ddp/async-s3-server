package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.time.temporal.ChronoUnit
import java.time.{Clock, Instant, ZoneId, ZoneOffset}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Try}

class InMemoryBackendSuite extends AnyFunSuite:

  private val Owner = AccountId.hashOf("o")

  given ExecutionContext = ExecutionContext.global

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** A clock that stands where it was last put */
  private final class SettableClock(var time: Instant) extends Clock:
    def instant(): Instant = time
    def getZone: ZoneId = ZoneOffset.UTC
    override def withZone(zone: ZoneId): Clock = this

  test("a version's age counts from when it stopped being current, and a marker's from when it was made"):
    val start = Instant.parse("2025-01-01T12:00:00Z")
    val clock = SettableClock(start)
    val backend = InMemoryBackend(clock)
    def put(key: String): String =
      val body = key.getBytes("UTF-8")
      val digests = BodyDigests(body.length.toLong, new Array[Byte](16), None)
      await(backend.putObject(PutObjectRequest(Always, "b1", key, body.length.toLong, ByteStream(body),
        Future.successful(digests), Owner))).versionId.get
    /** The key and id of every version, and whether it is a marker */
    def versions(): Vector[(String, String, Boolean)] =
      await(backend.listObjectVersions(ListObjectVersionsRequest(Always, "b1"))).versions.map:
        case ListedVersion.Object(info, _) => (info.key, info.versionId.get, false)
        case ListedVersion.Marker(key, id, _, _, _) => (key, id, true)
    def later(days: Int): Instant = clock.time.plus(days, ChronoUnit.DAYS)
    await(backend.createBucket(CreateBucketRequest("b1", Owner)))
    await(backend.putBucketVersioning(PutBucketVersioningRequest(Always, "b1", BucketVersioning.Enabled)))
    await(backend.putBucketLifecycle(PutBucketLifecycleRequest(Always, "b1", LifecycleConfiguration(Vector(
      LifecycleRule("old", enabled = true, LifecycleFilter(),
        noncurrentExpiration = Some(NoncurrentExpiration(1, None))),
      LifecycleRule("marker", enabled = true, LifecycleFilter(Some("m")), Some(LifecycleExpiration.Days(10))))))))
    val oldK = put("k")
    val oldM = put("m")
    clock.time = later(30)
    val newK = put("k")
    val marker = await(backend.deleteObject(DeleteObjectRequest(Always, "b1", "m"))).versionId.get
    val all = Vector(("k", newK, false), ("k", oldK, false), ("m", marker, true), ("m", oldM, false))
    backend.runLifecycle(clock.time)
    assert(versions() == all)
    backend.runLifecycle(later(3))
    // The marker is alone now, but not yet 10 days old, though the object under it was
    assert(versions() == Vector(("k", newK, false), ("m", marker, true)))
    backend.runLifecycle(later(12))
    assert(versions() == Vector(("k", newK, false)))

  test("a bucket's creation time comes from the clock"):
    val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123Z"), ZoneOffset.UTC)
    assert(await(InMemoryBackend(clock).createBucket(CreateBucketRequest("b1", Owner))).created ==
      Instant.parse("2026-12-06T08:09:10.123Z"))

  test("a creation time is truncated to the millisecond"):
    val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123456789Z"), ZoneOffset.UTC)
    assert(await(InMemoryBackend(clock).createBucket(CreateBucketRequest("b1", Owner))).created ==
      Instant.parse("2026-12-06T08:09:10.123Z"))

  test("listMultipartUploads results carry the markers to continue from"):
    val r = ListUploadsResult(Vector.empty, Vector.empty, truncated = true, nextAfterKey = Some("k"), nextAfterUploadId = Some("u"))
    assert(r.nextAfterKey.contains("k") && r.nextAfterUploadId.contains("u"))

  test("multipart requests carry the checksum type, the whole-object checksum and the object size"):
    val crc = Checksum(ChecksumAlgorithm.CRC32, "AAAAAA==")
    assert(CreateUploadRequest(Always, "b1", "k", Owner, checksumType = Some(ChecksumType.FullObject)).checksumType
      .contains(ChecksumType.FullObject))
    assert(UploadInfo("k", "u", Instant.EPOCH, Owner, checksumType = Some(ChecksumType.Composite)).checksumType
      .contains(ChecksumType.Composite))
    val complete = CompleteUploadRequest(Always, "b1", "k", "u", Vector.empty, checksum = Some(crc),
      objectSize = Some(10L))
    assert(complete.checksum.contains(crc) && complete.objectSize.contains(10L))

  test("operations run on the backend's ExecutionContext, not the caller's thread"):
    val runs = java.util.concurrent.atomic.AtomicInteger()
    val counting = new ExecutionContext:
      def execute(r: Runnable): Unit =
        runs.incrementAndGet()
        ExecutionContext.global.execute(r)
      def reportFailure(t: Throwable): Unit = ExecutionContext.global.reportFailure(t)
    val backend = InMemoryBackend()(using counting)
    await(backend.createBucket(CreateBucketRequest("b1", Owner)))
    assert(runs.get > 0)

  test("lastModified comes from the clock, truncated to the millisecond"):
    val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123456789Z"), ZoneOffset.UTC)
    val backend = InMemoryBackend(clock)
    await(backend.createBucket(CreateBucketRequest("b1", Owner)))
    val md5 = java.security.MessageDigest.getInstance("MD5").digest(Array.emptyByteArray)
    val info = await(backend.putObject(PutObjectRequest(Always, "b1", "k", 0, ByteStream.empty,
      Future.successful(BodyDigests(0, md5, None)), Owner)))
    assert(info.lastModified == Instant.parse("2026-12-06T08:09:10.123Z"))

  private val Refused = S3Error.AccessDenied()

  /** Starts a PUT and an UploadPart into bucket `b1`, runs `during` while their bodies are being read, lets
    * those end, and returns what became of the two.
    */
  private def writing(backend: InMemoryBackend, authorize: Authorize)(during: => Unit): Seq[Try[Any]] =
    val reading = Seq.fill(2)(Promise[Unit]())
    val end = Promise[Unit]()
    def body(started: Promise[Unit]) = new ByteStream:
      def read() =
        started.trySuccess(())
        end.future.map(_ => None)
      def cancel() = ()
    val digests = Future.successful(BodyDigests(0, new Array[Byte](16), None))
    val id = await(backend.createMultipartUpload(CreateUploadRequest(Always, "b1", "up", Owner))).uploadId
    val put = backend.putObject(PutObjectRequest(authorize, "b1", "k", 0, body(reading(0)), digests, Owner))
    val part = backend.uploadPart(UploadPartRequest(authorize, "b1", "up", id, 1, 0, body(reading(1)), digests))
    reading.foreach(p => await(p.future))
    during
    end.success(())
    Seq(put, part).map(f => Try(await(f)))

  test("a write whose bucket is replaced by another account's while its body is read is refused there"):
    val backend = InMemoryBackend()
    await(backend.createBucket(CreateBucketRequest("b1", Owner)))
    val results = writing(backend, access => Either.cond(access.owner == Owner, (), Refused)):
      await(backend.deleteBucket(DeleteBucketRequest(Always, "b1")))
      await(backend.createBucket(CreateBucketRequest("b1", AccountId.hashOf("other"))))
    assert(results == Seq(Failure(Refused), Failure(Refused)))
    assert(await(backend.listObjects(ListObjectsRequest(Always, "b1"))).objects.isEmpty)

  test("a write that passed its check finishes, though its grant is revoked while its body is read"):
    val backend = InMemoryBackend()
    val writer = AccountId.hashOf("writer")
    await(backend.createBucket(CreateBucketRequest("b1", Owner)))
    await(backend.setGrants("b1", Map(writer -> Set(Permission.Write))))
    val results = writing(backend, access => Either.cond(access.grants.contains(writer), (), Refused)):
      await(backend.setGrants("b1", Map.empty))
    assert(results.forall(_.isSuccess), results)

  test("setGrants replaces a bucket's grants; a missing bucket is NoSuchBucket, and a new one has none"):
    val backend = InMemoryBackend()
    val (a, b) = (AccountId.hashOf("a"), AccountId.hashOf("b"))
    val Blocked = Some(PublicAccessBlock.All) // as every new bucket is
    def access(): BucketAccess =
      var seen = Option.empty[BucketAccess]
      await(backend.headBucket(HeadBucketRequest(access => { seen = Some(access); Right(()) }, "b1")))
      seen.get
    assert(Try(await(backend.setGrants("b1", Map.empty))) == Failure(S3Error.NoSuchBucket("b1")))
    await(backend.createBucket(CreateBucketRequest("b1", Owner)))
    assert(access() == BucketAccess(Owner, block = Blocked))
    await(backend.setGrants("b1", Map(a -> Set(Permission.Read))))
    await(backend.setGrants("b1", Map(b -> Set(Permission.Write))))
    assert(access() == BucketAccess(Owner, Map(b -> Set(Permission.Write)), block = Blocked))
    await(backend.deleteBucket(DeleteBucketRequest(Always, "b1")))
    await(backend.createBucket(CreateBucketRequest("b1", Owner)))
    assert(access() == BucketAccess(Owner, block = Blocked))
