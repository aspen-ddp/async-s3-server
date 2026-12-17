package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicLong
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.reflect.ClassTag
import scala.util.{Failure, Success, Try}

/** The behaviour every [[StorageBackend]] must have. A backend's own test extends this suite and supplies
  * `backend`. Every test uses fresh bucket names and owners, so one backend may be shared by all of them.
  */
abstract class StorageBackendConformance extends AnyFunSuite:

  protected def backend: StorageBackend

  protected given ExecutionContext = ExecutionContext.global

  protected def timeout: FiniteDuration = 10.seconds

  private val counter = AtomicLong()

  private def randomHex(): String = f"${ThreadLocalRandom.current().nextInt()}%08x"

  /** A fresh, valid bucket name. */
  protected def uniqueBucket(): String = s"conf-${counter.incrementAndGet()}-${randomHex()}"

  /** A fresh owner (access key id). */
  protected def uniqueOwner(): String = s"OWNER${counter.incrementAndGet()}${randomHex().toUpperCase}"

  protected def await[T](f: Future[T]): T = Await.result(f, timeout)

  /** The `E` that `f` fails with; fails the test if `f` succeeds or fails otherwise. */
  protected def failure[E <: S3Error](f: Future[?])(using ct: ClassTag[E]): E =
    Try(Await.result(f, timeout)) match
      case Failure(ct(e)) => e
      case Failure(e) => fail(s"expected ${ct.runtimeClass.getSimpleName}, got $e")
      case Success(v) => fail(s"expected ${ct.runtimeClass.getSimpleName}, got success $v")


  /** Creates a fresh bucket for a fresh owner and returns its name. */
  protected def newBucket(): String =
    val b = uniqueBucket()
    await(backend.createBucket(CreateBucketRequest(b, uniqueOwner())))
    b

  /** The digests the core would hand over for `bytes`. */
  protected def digestsOf(bytes: Array[Byte], checksum: Option[ChecksumAlgorithm] = None): BodyDigests =
    val md5 = MessageDigest.getInstance("MD5").digest(bytes)
    val sum = checksum.map: alg =>
      val d = alg.newDigest()
      d.update(ByteBuffer.wrap(bytes))
      alg -> d.result()
    BodyDigests(bytes.length.toLong, md5, sum)

  /** Puts `bytes` (sent as three chunks) and returns the stored info. */
  protected def putBytes(bucket: String, key: String, bytes: Array[Byte], metadata: ObjectMetadata = ObjectMetadata(),
    owner: String = "OWNER", checksum: Option[ChecksumAlgorithm] = None): ObjectInfo =
    val third = (bytes.length + 2) / 3
    val chunks = bytes.grouped(math.max(third, 1)).toSeq
    val body = ByteStream(chunks*)
    await(backend.putObject(PutObjectRequest(bucket, key, bytes.length.toLong, body,
      Future.successful(digestsOf(bytes, checksum)), owner, metadata)))

  /** All of a read object's bytes. */
  protected def bodyOf(data: ObjectData): Array[Byte] = await(ByteStream.readAll(data.body, Int.MaxValue))

  test("createBucket records the name and owner, and headBucket returns the same record"):
    val (b, o) = (uniqueBucket(), uniqueOwner())
    val info = await(backend.createBucket(CreateBucketRequest(b, o)))
    assert(info.name == b && info.owner == o)
    assert(await(backend.headBucket(HeadBucketRequest(b))) == info)

  test("creation times are kept to the millisecond"):
    val info = await(backend.createBucket(CreateBucketRequest(uniqueBucket(), uniqueOwner())))
    assert(info.created.getNano % 1000000 == 0, info.created)

  test("headBucket of a missing bucket fails NoSuchBucket"):
    val b = uniqueBucket()
    assert(failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(b))).bucket == b)

  test("creating your own bucket again fails BucketAlreadyOwnedByYou and keeps the record"):
    val (b, o) = (uniqueBucket(), uniqueOwner())
    val info = await(backend.createBucket(CreateBucketRequest(b, o)))
    assert(failure[S3Error.BucketAlreadyOwnedByYou](backend.createBucket(CreateBucketRequest(b, o))).bucket == b)
    assert(await(backend.headBucket(HeadBucketRequest(b))) == info)

  test("creating another owner's bucket fails BucketAlreadyExists and keeps the record"):
    val b = uniqueBucket()
    val info = await(backend.createBucket(CreateBucketRequest(b, uniqueOwner())))
    assert(failure[S3Error.BucketAlreadyExists](backend.createBucket(CreateBucketRequest(b, uniqueOwner()))).bucket == b)
    assert(await(backend.headBucket(HeadBucketRequest(b))) == info)

  test("deleteBucket removes the bucket, and the name can be created again by anyone"):
    val (b, o2) = (uniqueBucket(), uniqueOwner())
    await(backend.createBucket(CreateBucketRequest(b, uniqueOwner())))
    await(backend.deleteBucket(DeleteBucketRequest(b)))
    failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(b)))
    assert(await(backend.createBucket(CreateBucketRequest(b, o2))).owner == o2)
    assert(await(backend.headBucket(HeadBucketRequest(b))).owner == o2)

  test("deleteBucket of a missing bucket fails NoSuchBucket"):
    val b = uniqueBucket()
    assert(failure[S3Error.NoSuchBucket](backend.deleteBucket(DeleteBucketRequest(b))).bucket == b)

  test("listBuckets returns only the owner's buckets, ordered by name"):
    val (base, o) = (uniqueBucket(), uniqueOwner())
    val names = Seq(s"$base-z", s"$base-a", s"$base-m")
    await(backend.createBucket(CreateBucketRequest(names(0), o)))
    await(backend.createBucket(CreateBucketRequest(s"$base-b", uniqueOwner())))
    await(backend.createBucket(CreateBucketRequest(names(1), o)))
    await(backend.createBucket(CreateBucketRequest(names(2), o)))
    assert(await(backend.listBuckets(ListBucketsRequest(o))).map(_.name) == names.sorted.toVector)
    assert(await(backend.listBuckets(ListBucketsRequest(o))).forall(_.owner == o))
    assert(await(backend.listBuckets(ListBucketsRequest(uniqueOwner()))).isEmpty)

  test("concurrent creates of one name: exactly one owner wins"):
    val b = uniqueBucket()
    val owners = Vector.fill(8)(uniqueOwner())
    val attempts = owners.map(o => Future.delegate(backend.createBucket(CreateBucketRequest(b, o))).transform(Success(_)))
    val results = await(Future.sequence(attempts))
    val winners = results.collect { case Success(info) => info.owner }
    assert(winners.size == 1)
    assert(results.collect { case Failure(_: S3Error.BucketAlreadyExists) => () }.size == 7)
    assert(await(backend.headBucket(HeadBucketRequest(b))).owner == winners.head)

  test("putObject stores the bytes; headObject and getObject return the same info"):
    val b = newBucket()
    val bytes = "hello, objects".getBytes(UTF_8)
    val meta = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1", "b" -> "2"))
    val info = putBytes(b, "dir/k", bytes, meta, owner = "OWNER1", checksum = Some(ChecksumAlgorithm.CRC32))
    assert(info.key == "dir/k" && info.size == bytes.length && info.owner == "OWNER1" && info.metadata == meta)
    assert(info.etag == digestsOf(bytes).md5Hex)
    assert(info.checksum == digestsOf(bytes, Some(ChecksumAlgorithm.CRC32)).checksum
      .map((a, d) => Checksum(a, a.encode(d))))
    assert(info.lastModified.getNano % 1000000 == 0, info.lastModified)
    assert(await(backend.headObject(HeadObjectRequest(b, "dir/k"))) == info)
    val data = await(backend.getObject(GetObjectRequest(b, "dir/k")))
    assert(data.info == info && data.range.isEmpty)
    assert(bodyOf(data).sameElements(bytes))

  test("an empty object has size 0 and the empty MD5"):
    val b = newBucket()
    val info = putBytes(b, "empty", Array.emptyByteArray)
    assert(info.size == 0 && info.etag == "d41d8cd98f00b204e9800998ecf8427e")
    assert(bodyOf(await(backend.getObject(GetObjectRequest(b, "empty")))).isEmpty)

  test("putObject replaces the object, its bytes and its metadata"):
    val b = newBucket()
    putBytes(b, "k", "old".getBytes(UTF_8), ObjectMetadata(user = Vector("m" -> "1")))
    val info = putBytes(b, "k", "newer".getBytes(UTF_8))
    assert(info.metadata == ObjectMetadata() && info.size == 5)
    assert(new String(bodyOf(await(backend.getObject(GetObjectRequest(b, "k")))), UTF_8) == "newer")

  test("getObject serves the range select picks, and fails with select's error"):
    val b = newBucket()
    putBytes(b, "k", "0123456789".getBytes(UTF_8))
    val data = await(backend.getObject(GetObjectRequest(b, "k", _ => Right(Some(ByteRange(2, 7))))))
    assert(data.range.contains(ByteRange(2, 7)))
    assert(new String(bodyOf(data), UTF_8) == "234567")
    val e = failure[S3Error.PreconditionFailed](
      backend.getObject(GetObjectRequest(b, "k", _ => Left(S3Error.PreconditionFailed("If-Match")))))
    assert(e.condition == "If-Match")

  test("select sees the stored info"):
    val b = newBucket()
    val info = putBytes(b, "k", "abc".getBytes(UTF_8))
    @volatile var seen: Option[ObjectInfo] = None
    await(backend.getObject(GetObjectRequest(b, "k", i => { seen = Some(i); Right(None) })))
    assert(seen.contains(info))

  test("a missing key is NoSuchKey; a missing bucket is NoSuchBucket"):
    val b = newBucket()
    assert(failure[S3Error.NoSuchKey](backend.getObject(GetObjectRequest(b, "nope"))).key == "nope")
    assert(failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "nope"))).key == "nope")
    val missing = uniqueBucket()
    failure[S3Error.NoSuchBucket](backend.getObject(GetObjectRequest(missing, "k")))
    failure[S3Error.NoSuchBucket](backend.headObject(HeadObjectRequest(missing, "k")))
    failure[S3Error.NoSuchBucket](backend.deleteObject(DeleteObjectRequest(missing, "k")))
    val body = ByteStream("x".getBytes(UTF_8))
    failure[S3Error.NoSuchBucket](backend.putObject(PutObjectRequest(missing, "k", 1, body,
      Future.successful(digestsOf("x".getBytes(UTF_8))), "OWNER")))
    assert(Try(await(body.read())).isFailure, "the body of a refused PUT is cancelled")

  test("a PUT whose digests fail commits nothing and the previous object stays"):
    val b = newBucket()
    val old = putBytes(b, "k", "old".getBytes(UTF_8))
    val bytes = "new!".getBytes(UTF_8)
    val bad = Future.failed[BodyDigests](S3Error.BadDigest())
    failure[S3Error.BadDigest](backend.putObject(PutObjectRequest(b, "k", 4, ByteStream(bytes), bad, "OWNER")))
    assert(await(backend.headObject(HeadObjectRequest(b, "k"))) == old)
    failure[S3Error.BadDigest](backend.putObject(PutObjectRequest(b, "k2", 4, ByteStream(bytes), bad, "OWNER")))
    failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k2")))

  test("a PUT whose body fails commits nothing"):
    val b = newBucket()
    val broken = new ByteStream:
      def read() = Future.failed(StreamAborted("client gone"))
      def cancel() = ()
    assert(Try(await(backend.putObject(PutObjectRequest(b, "k", 4, broken, Future.never, "OWNER")))).isFailure)
    failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k")))

  test("a GET already answered streams its own version, whatever happens to the key after"):
    val b = newBucket()
    val first = Array.fill[Byte](100000)(1)
    putBytes(b, "k", first)
    val data = await(backend.getObject(GetObjectRequest(b, "k")))
    putBytes(b, "k", Array.fill[Byte](5)(2))
    await(backend.deleteObject(DeleteObjectRequest(b, "k")))
    assert(bodyOf(data).sameElements(first))

  test("deleteObject removes the object, and deleting a missing key succeeds"):
    val b = newBucket()
    putBytes(b, "k", "x".getBytes(UTF_8))
    assert(await(backend.deleteObject(DeleteObjectRequest(b, "k"))) == DeleteResult())
    failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k")))
    assert(await(backend.deleteObject(DeleteObjectRequest(b, "k"))) == DeleteResult())

  test("deleteBucket of a bucket holding an object fails BucketNotEmpty"):
    val b = newBucket()
    putBytes(b, "k", "x".getBytes(UTF_8))
    assert(failure[S3Error.BucketNotEmpty](backend.deleteBucket(DeleteBucketRequest(b))).bucket == b)
    await(backend.deleteObject(DeleteObjectRequest(b, "k")))
    await(backend.deleteBucket(DeleteBucketRequest(b)))
