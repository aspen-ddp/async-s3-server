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

  test("deleteObjects removes the listed keys and answers one result per identifier, in order"):
    val b = newBucket()
    keys(b, "a", "b", "c")
    val ids = Vector(ObjectIdentifier("c"), ObjectIdentifier("missing"), ObjectIdentifier("a"))
    val results = await(backend.deleteObjects(DeleteObjectsRequest(b, ids)))
    assert(results == ids.map(_ -> Right(DeleteResult())))
    assert(names(list(b)) == Vector("b"))

  test("deleteObjects answers a repeated key once per mention"):
    val b = newBucket()
    keys(b, "a")
    val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a"))
    assert(await(backend.deleteObjects(DeleteObjectsRequest(b, ids))) == ids.map(_ -> Right(DeleteResult())))
    assert(names(list(b)).isEmpty)

  test("deleteObjects of no identifiers answers nothing; of a missing bucket fails NoSuchBucket"):
    val b = newBucket()
    assert(await(backend.deleteObjects(DeleteObjectsRequest(b, Vector.empty))).isEmpty)
    failure[S3Error.NoSuchBucket](backend.deleteObjects(DeleteObjectsRequest(uniqueBucket(), Vector.empty)))
    failure[S3Error.NoSuchBucket](
      backend.deleteObjects(DeleteObjectsRequest(uniqueBucket(), Vector(ObjectIdentifier("a")))))

  test("deleteBucket of a bucket holding an object fails BucketNotEmpty"):
    val b = newBucket()
    putBytes(b, "k", "x".getBytes(UTF_8))
    assert(failure[S3Error.BucketNotEmpty](backend.deleteBucket(DeleteBucketRequest(b))).bucket == b)
    await(backend.deleteObject(DeleteObjectRequest(b, "k")))
    await(backend.deleteBucket(DeleteBucketRequest(b)))

  /** Puts each key with the 1-byte body `x`. */
  private def keys(bucket: String, ks: String*): Unit = ks.foreach(k => putBytes(bucket, k, "x".getBytes(UTF_8)))

  private def list(bucket: String, prefix: String = "", delimiter: Option[String] = None, after: Option[String] = None,
    maxKeys: Int = 1000): ListObjectsResult =
    await(backend.listObjects(ListObjectsRequest(bucket, prefix, delimiter, after, maxKeys)))

  private def names(r: ListObjectsResult): Vector[String] = r.objects.map(_.key)

  private val Empty = ListObjectsResult(Vector.empty, Vector.empty, false, None)

  test("listObjects lists keys in UTF-8 byte order with their stored info"):
    val b = newBucket()
    val stored = Seq("a", "\uD83D\uDE00", "~", "A", "\uE000", "b/c").map(k => putBytes(b, k, "x".getBytes(UTF_8)))
    val r = list(b)
    assert(names(r) == Vector("A", "a", "b/c", "~", "\uE000", "\uD83D\uDE00"))
    assert(r.objects.toSet == stored.toSet && r.commonPrefixes.isEmpty && !r.truncated && r.nextAfter.isEmpty)

  test("listObjects of an empty bucket is empty; of a missing bucket NoSuchBucket"):
    assert(list(newBucket()) == Empty)
    failure[S3Error.NoSuchBucket](backend.listObjects(ListObjectsRequest(uniqueBucket())))

  test("prefix limits the keys, and a key equal to the prefix is listed"):
    val b = newBucket()
    keys(b, "foo", "foo/bar", "foo/baz", "quux")
    assert(names(list(b, prefix = "foo")) == Vector("foo", "foo/bar", "foo/baz"))
    assert(names(list(b, prefix = "foo/")) == Vector("foo/bar", "foo/baz"))
    assert(names(list(b, prefix = "nope")).isEmpty)

  test("a delimiter groups keys into common prefixes after the prefix"):
    val b1 = newBucket()
    keys(b1, "foo/bar", "foo/bar/xyzzy", "quux/thud", "asdf")
    val r1 = list(b1, delimiter = Some("/"))
    assert(names(r1) == Vector("asdf") && r1.commonPrefixes == Vector("foo/", "quux/"))
    val b2 = newBucket()
    keys(b2, "bar", "baz", "cab", "foo")
    val r2 = list(b2, delimiter = Some("a"))
    assert(names(r2) == Vector("foo") && r2.commonPrefixes == Vector("ba", "ca"))
    val b3 = newBucket()
    keys(b3, "asdf", "boo/bar", "boo/baz/xyzzy", "cquux/thud")
    val r3 = list(b3, prefix = "boo/", delimiter = Some("/"))
    assert(names(r3) == Vector("boo/bar") && r3.commonPrefixes == Vector("boo/baz/"))
    val b4 = newBucket()
    keys(b4, "asdf/")
    assert(names(list(b4, prefix = "asdf/", delimiter = Some("/"))) == Vector("asdf/"))
    val b5 = newBucket()
    keys(b5, "xa", "xaby", "xabz")
    val r5 = list(b5, delimiter = Some("ab"))
    assert(names(r5) == Vector("xa") && r5.commonPrefixes == Vector("xab"))
    assert(list(b5, delimiter = Some("")) == list(b5))

  test("after is exclusive and need not be a key"):
    val b = newBucket()
    keys(b, "bar", "baz", "foo", "quxx")
    assert(names(list(b, after = Some("blah"))) == Vector("foo", "quxx"))
    assert(names(list(b, after = Some("baz"))) == Vector("foo", "quxx"))
    assert(names(list(b, after = Some("zzz"))).isEmpty)
    assert(names(list(b, after = Some("\n"))) == Vector("bar", "baz", "foo", "quxx"))

  test("an after past the prefix containing the delimiter skips its whole group"):
    val b = newBucket()
    keys(b, "asdf", "boo/bar", "boo/baz/xyzzy", "cquux/bla", "cquux/thud")
    val d = Some("/")
    assert(list(b, delimiter = d, after = Some("boo/")).commonPrefixes == Vector("cquux/"))
    assert(list(b, delimiter = d, after = Some("boo/bar")).commonPrefixes == Vector("cquux/"))
    val r = list(b, prefix = "boo/", delimiter = d, after = Some("boo/bar"))
    assert(names(r).isEmpty && r.commonPrefixes == Vector("boo/baz/"))
    assert(list(b, prefix = "boo/", delimiter = d, after = Some("boo/baz/")) == Empty)

  test("maxKeys counts keys and common prefixes together; nextAfter is the last item"):
    val b = newBucket()
    keys(b, "asdf", "boo/bar", "boo/baz/xyzzy", "cquux/thud", "cquux/bla")
    val d = Some("/")
    def page(after: Option[String], max: Int, prefix: String = "") =
      val r = list(b, prefix, d, after, max)
      (names(r), r.commonPrefixes, r.truncated, r.nextAfter)
    assert(page(None, 1) == (Vector("asdf"), Vector(), true, Some("asdf")))
    assert(page(Some("asdf"), 1) == (Vector(), Vector("boo/"), true, Some("boo/")))
    assert(page(Some("boo/"), 1) == (Vector(), Vector("cquux/"), false, None))
    assert(page(None, 2) == (Vector("asdf"), Vector("boo/"), true, Some("boo/")))
    assert(page(Some("boo/"), 2) == (Vector(), Vector("cquux/"), false, None))
    assert(page(None, 1, "boo/") == (Vector("boo/bar"), Vector(), true, Some("boo/bar")))
    assert(page(Some("boo/bar"), 1, "boo/") == (Vector(), Vector("boo/baz/"), false, None))
    assert(page(None, 2, "boo/") == (Vector("boo/bar"), Vector("boo/baz/"), false, None))

  test("maxKeys 0 lists nothing and is not truncated"):
    val b = newBucket()
    keys(b, "bar", "baz")
    assert(list(b, maxKeys = 0) == Empty)

  test("paging with nextAfter returns every key and common prefix exactly once"):
    val b = newBucket()
    keys(b, "a", "a/1", "a/2", "a/b/1", "b", "c/", "c/x", "d/e/f", "d/g", "e", "f/1", "f/2", "g")
    for delimiter <- Seq(None, Some("/")); prefix <- Seq("", "a/", "d/"); max <- 1 to 4 do
      val whole = list(b, prefix, delimiter)
      var after = Option.empty[String]
      var objs = Vector.empty[String]
      var prefixes = Vector.empty[String]
      var more = true
      while more do
        val r = list(b, prefix, delimiter, after, max)
        assert(r.objects.size + r.commonPrefixes.size <= max)
        objs ++= names(r)
        prefixes ++= r.commonPrefixes
        more = r.truncated
        after = r.nextAfter
      assert((objs, prefixes) == (names(whole), whole.commonPrefixes), s"$delimiter $prefix $max")

  test("a listing shows committed state only"):
    val b = newBucket()
    keys(b, "gone", "kept")
    await(backend.deleteObject(DeleteObjectRequest(b, "gone")))
    val newer = putBytes(b, "kept", "longer".getBytes(UTF_8))
    val stalled = new ByteStream:
      def read() = Future.never
      def cancel() = ()
    backend.putObject(PutObjectRequest(b, "pending", 1, stalled, Future.never, "OWNER"))
    assert(list(b).objects == Vector(newer)) // "pending" absent; "kept" has the new size and ETag

  // ---- Multipart uploads ----

  /** `n` MiB of the byte `fill`. */
  protected def mib(n: Int, fill: Int): Array[Byte] = Array.fill[Byte](n << 20)(fill.toByte)

  protected def upload(bucket: String, key: String, algorithm: Option[ChecksumAlgorithm] = None,
    checksumType: Option[ChecksumType] = None, metadata: ObjectMetadata = ObjectMetadata(),
    owner: String = "OWNER"): UploadInfo =
    await(backend.createMultipartUpload(CreateUploadRequest(bucket, key, owner, metadata, algorithm, checksumType)))

  /** Uploads `bytes` (sent as three chunks) as part `n`. */
  protected def part(bucket: String, key: String, uploadId: String, n: Int, bytes: Array[Byte],
    checksum: Option[ChecksumAlgorithm] = None): PartInfo =
    val third = math.max((bytes.length + 2) / 3, 1)
    val body = ByteStream(bytes.grouped(third).toSeq*)
    await(backend.uploadPart(UploadPartRequest(bucket, key, uploadId, n, bytes.length.toLong, body,
      Future.successful(digestsOf(bytes, checksum)))))

  protected def completing(bucket: String, key: String, uploadId: String, parts: PartInfo*): CompleteUploadRequest =
    CompleteUploadRequest(bucket, key, uploadId, parts.map(p => CompletedPart(p.partNumber, p.etag)).toVector)

  protected def complete(bucket: String, key: String, uploadId: String, parts: PartInfo*): ObjectInfo =
    await(backend.completeMultipartUpload(completing(bucket, key, uploadId, parts*)))

  /** A body that records reads and cancellation; it holds `bytes`. */
  protected final class RecordingStream(bytes: Array[Byte] = Array.emptyByteArray) extends ByteStream:
    private val inner = ByteStream(bytes)
    @volatile var reads = 0
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] = { reads += 1; inner.read() }
    def cancel(): Unit = { cancelled = true; inner.cancel() }

  test("createMultipartUpload records the upload; ids sort by creation"):
    val b = newBucket()
    val meta = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1"))
    val first = upload(b, "k", Some(ChecksumAlgorithm.CRC32), Some(ChecksumType.FullObject), meta, "ME")
    val second = upload(b, "k")
    assert(first.uploadId != second.uploadId && first.uploadId < second.uploadId)
    assert(first.key == "k" && first.owner == "ME" && first.metadata == meta)
    assert(first.checksumAlgorithm.contains(ChecksumAlgorithm.CRC32) && first.checksumType.contains(ChecksumType.FullObject))
    failure[S3Error.NoSuchBucket](backend.createMultipartUpload(CreateUploadRequest(uniqueBucket(), "k", "o")))

  test("a completed upload is the object its parts make"):
    val b = newBucket()
    val meta = ObjectMetadata(contentType = Some("text/plain"))
    val u = upload(b, "k", metadata = meta, owner = "ME")
    val (d1, d2, d3) = (mib(5, 1), mib(5, 2), "end".getBytes(UTF_8))
    val p3 = part(b, "k", u.uploadId, 3, d3)
    val p1 = part(b, "k", u.uploadId, 1, d1)
    val p2 = part(b, "k", u.uploadId, 2, d2)
    val info = complete(b, "k", u.uploadId, p1, p2, p3)
    assert(info.etag == Multipart.etag(Seq(p1.etag, p2.etag, p3.etag)).get)
    assert(info.partsCount.contains(3) && info.size == d1.length + d2.length + 3L)
    assert(info.metadata == meta && info.owner == "ME" && info.key == "k")
    val data = await(backend.getObject(GetObjectRequest(b, "k")))
    assert(data.info == info && bodyOf(data).sameElements(d1 ++ d2 ++ d3))
    failure[S3Error.NoSuchUpload](backend.uploadPart(UploadPartRequest(b, "k", u.uploadId, 4, 1, ByteStream("x".getBytes(UTF_8)),
      Future.successful(digestsOf("x".getBytes(UTF_8))))))

  test("a re-sent part replaces the earlier one"):
    val b = newBucket()
    val u = upload(b, "k")
    val x = part(b, "k", u.uploadId, 1, "xxx".getBytes(UTF_8))
    val y = part(b, "k", u.uploadId, 1, "yy".getBytes(UTF_8))
    assert(y.etag == digestsOf("yy".getBytes(UTF_8)).md5Hex && y.size == 2)
    failure[S3Error.InvalidPart](backend.completeMultipartUpload(completing(b, "k", u.uploadId, x)))
    complete(b, "k", u.uploadId, y)
    assert(bodyOf(await(backend.getObject(GetObjectRequest(b, "k")))).sameElements("yy".getBytes(UTF_8)))

  test("completing with some of the parts uses only those"):
    val b = newBucket()
    val u = upload(b, "k")
    val p1 = part(b, "k", u.uploadId, 1, mib(5, 1))
    part(b, "k", u.uploadId, 2, mib(5, 2))
    val p3 = part(b, "k", u.uploadId, 3, "three".getBytes(UTF_8))
    val info = complete(b, "k", u.uploadId, p1, p3)
    assert(info.partsCount.contains(2))
    assert(bodyOf(await(backend.getObject(GetObjectRequest(b, "k")))).sameElements(mib(5, 1) ++ "three".getBytes(UTF_8)))

  test("completing again returns the object these parts produced"):
    val b = newBucket()
    val u = upload(b, "k")
    val p1 = part(b, "k", u.uploadId, 1, "one".getBytes(UTF_8))
    val info = complete(b, "k", u.uploadId, p1)
    assert(complete(b, "k", u.uploadId, p1) == info)
    putBytes(b, "k", "other".getBytes(UTF_8))
    failure[S3Error.NoSuchUpload](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1)))

  test("completion errors leave the upload in place"):
    val b = newBucket()
    val u = upload(b, "k")
    val p1 = part(b, "k", u.uploadId, 1, "a".getBytes(UTF_8))
    val p2 = part(b, "k", u.uploadId, 2, "b".getBytes(UTF_8))
    failure[S3Error.InvalidPart](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1.copy(etag = "f" * 32))))
    failure[S3Error.InvalidPartOrder](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p2, p1)))
    failure[S3Error.EntityTooSmall](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1, p2)))
    complete(b, "k", u.uploadId, p2)
    assert(bodyOf(await(backend.getObject(GetObjectRequest(b, "k")))).sameElements("b".getBytes(UTF_8)))

  test("uploadPart, complete and abort of a missing upload are NoSuchUpload"):
    val b = newBucket()
    val other = upload(b, "other")
    for id <- Seq(s"missing-${randomHex()}", other.uploadId) do
      val body = RecordingStream("x".getBytes(UTF_8))
      val e = failure[S3Error.NoSuchUpload](backend.uploadPart(UploadPartRequest(b, "k", id, 1, 1, body,
        Future.successful(digestsOf("x".getBytes(UTF_8))))))
      assert(e.uploadId == id)
      assert(body.cancelled && body.reads == 0)
      failure[S3Error.NoSuchUpload](backend.completeMultipartUpload(CompleteUploadRequest(b, "k", id,
        Vector(CompletedPart(1, "0" * 32)))))
      failure[S3Error.NoSuchUpload](backend.abortMultipartUpload(AbortUploadRequest(b, "k", id)))

  test("abortMultipartUpload discards the upload"):
    val b = newBucket()
    val u = upload(b, "k")
    val p1 = part(b, "k", u.uploadId, 1, "a".getBytes(UTF_8))
    await(backend.abortMultipartUpload(AbortUploadRequest(b, "k", u.uploadId)))
    failure[S3Error.NoSuchUpload](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1)))
    failure[S3Error.NoSuchUpload](backend.abortMultipartUpload(AbortUploadRequest(b, "k", u.uploadId)))
    failure[S3Error.NoSuchUpload](backend.uploadPart(UploadPartRequest(b, "k", u.uploadId, 1, 1,
      ByteStream("a".getBytes(UTF_8)), Future.successful(digestsOf("a".getBytes(UTF_8))))))
    failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k")))

  /** A 2-byte body whose second byte arrives when `release` completes. */
  private final class Held(release: Future[Unit]) extends ByteStream:
    private var sent = 0
    def read(): Future[Option[ByteBuffer]] = synchronized:
      sent += 1
      sent match
        case 1 => Future.successful(Some(ByteBuffer.wrap(Array[Byte](1))))
        case 2 => release.map(_ => Some(ByteBuffer.wrap(Array[Byte](2))))
        case _ => Future.successful(None)
    def cancel(): Unit = ()

  test("a part still uploading when the upload ends fails NoSuchUpload"):
    val bytes = Array[Byte](1, 2)
    for ending <- Seq("abort", "complete") do
      val b = newBucket()
      val u = upload(b, "k")
      val other = part(b, "k", u.uploadId, 1, "done".getBytes(UTF_8))
      val release = scala.concurrent.Promise[Unit]()
      val pending = backend.uploadPart(UploadPartRequest(b, "k", u.uploadId, 2, 2, Held(release.future),
        Future.successful(digestsOf(bytes))))
      Thread.sleep(50) // let the backend start reading before the upload ends
      val finished =
        if ending == "abort" then
          await(backend.abortMultipartUpload(AbortUploadRequest(b, "k", u.uploadId)))
          None
        else Some(complete(b, "k", u.uploadId, other))
      release.success(())
      failure[S3Error.NoSuchUpload](pending)
      finished.foreach: info =>
        val data = await(backend.getObject(GetObjectRequest(b, "k")))
        assert(data.info == info && bodyOf(data).sameElements("done".getBytes(UTF_8)), ending)

  test("a part whose digests fail stores nothing"):
    val b = newBucket()
    val u = upload(b, "k")
    val bytes = "abc".getBytes(UTF_8)
    failure[S3Error.BadDigest](backend.uploadPart(UploadPartRequest(b, "k", u.uploadId, 1, 3, ByteStream(bytes),
      Future.failed(S3Error.BadDigest()))))
    failure[S3Error.InvalidPart](backend.completeMultipartUpload(CompleteUploadRequest(b, "k", u.uploadId,
      Vector(CompletedPart(1, digestsOf(bytes).md5Hex)))))

  test("a part must carry the upload's checksum"):
    val b = newBucket()
    val u = upload(b, "k", Some(ChecksumAlgorithm.CRC32))
    val bytes = "abc".getBytes(UTF_8)
    failure[S3Error.InvalidRequest](backend.uploadPart(UploadPartRequest(b, "k", u.uploadId, 1, 3, ByteStream(bytes),
      Future.successful(digestsOf(bytes)))))
    val p1 = part(b, "k", u.uploadId, 1, bytes, Some(ChecksumAlgorithm.CRC32))
    assert(p1.checksum.map(_.algorithm).contains(ChecksumAlgorithm.CRC32))
    val info = complete(b, "k", u.uploadId, p1)
    assert(info.checksum.map(c => (c.algorithm, c.checksumType)).contains((ChecksumAlgorithm.CRC32, ChecksumType.Composite)))

  test("deleteBucket discards uploads in progress"):
    val b = newBucket()
    upload(b, "k")
    await(backend.deleteBucket(DeleteBucketRequest(b)))
    failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(b)))

  private def parts(bucket: String, key: String, uploadId: String, afterPart: Option[Int] = None,
    maxParts: Int = 1000): ListPartsResult =
    await(backend.listParts(ListPartsRequest(bucket, key, uploadId, afterPart, maxParts)))

  private def uploads(bucket: String, prefix: String = "", delimiter: Option[String] = None,
    afterKey: Option[String] = None, afterUploadId: Option[String] = None, max: Int = 1000): ListUploadsResult =
    await(backend.listMultipartUploads(ListUploadsRequest(bucket, prefix, delimiter, afterKey, afterUploadId, max)))

  test("listParts lists parts in number order with their info"):
    val b = newBucket()
    val u = upload(b, "k")
    val p3 = part(b, "k", u.uploadId, 3, "c".getBytes(UTF_8))
    val p1 = part(b, "k", u.uploadId, 1, "a".getBytes(UTF_8))
    val p2 = part(b, "k", u.uploadId, 2, "b".getBytes(UTF_8))
    val r = parts(b, "k", u.uploadId)
    assert(r.parts == Vector(p1, p2, p3) && !r.truncated && r.upload == u)

  test("listParts pages with afterPart and maxParts"):
    val b = newBucket()
    val u = upload(b, "k")
    val ps = (1 to 3).map(n => part(b, "k", u.uploadId, n, Array(n.toByte)))
    val first = parts(b, "k", u.uploadId, maxParts = 2)
    assert(first.parts == ps.take(2) && first.truncated)
    val rest = parts(b, "k", u.uploadId, afterPart = Some(2))
    assert(rest.parts == ps.drop(2) && !rest.truncated)
    val none = parts(b, "k", u.uploadId, maxParts = 0)
    assert(none.parts.isEmpty && !none.truncated)

  test("listParts of a missing upload is NoSuchUpload"):
    val b = newBucket()
    failure[S3Error.NoSuchUpload](backend.listParts(ListPartsRequest(b, "k", s"missing-${randomHex()}")))
    failure[S3Error.NoSuchBucket](backend.listParts(ListPartsRequest(uniqueBucket(), "k", "u")))

  test("listMultipartUploads lists by key, then by creation"):
    val b = newBucket()
    val b1 = upload(b, "b")
    val a = upload(b, "a")
    val b2 = upload(b, "b")
    val cd = upload(b, "c/d")
    val done = upload(b, "done")
    complete(b, "done", done.uploadId, part(b, "done", done.uploadId, 1, "x".getBytes(UTF_8)))
    val aborted = upload(b, "gone")
    await(backend.abortMultipartUpload(AbortUploadRequest(b, "gone", aborted.uploadId)))
    val r = uploads(b)
    assert(r.uploads == Vector(a, b1, b2, cd) && r.commonPrefixes.isEmpty && !r.truncated)
    failure[S3Error.NoSuchBucket](backend.listMultipartUploads(ListUploadsRequest(uniqueBucket())))

  test("prefix and delimiter group uploads like keys"):
    val b = newBucket()
    val cd = upload(b, "c/d")
    upload(b, "c/e/f")
    upload(b, "c/e/g")
    upload(b, "z")
    val r = uploads(b, prefix = "c/", delimiter = Some("/"))
    assert(r.uploads == Vector(cd) && r.commonPrefixes == Vector("c/e/"))

  test("paging with the markers returns every upload once"):
    val b = newBucket()
    val all = Seq("a", "b", "b", "c", "c").map(upload(b, _)).sortBy(u => (u.key, u.uploadId))
    val seen = Vector.newBuilder[UploadInfo]
    var afterKey: Option[String] = None
    var afterId: Option[String] = None
    var more = true
    var pages = 0
    while more do
      val r = uploads(b, afterKey = afterKey, afterUploadId = afterId, max = 2)
      seen ++= r.uploads
      more = r.truncated
      afterKey = r.nextAfterKey
      afterId = r.nextAfterUploadId
      pages += 1
      assert(pages < 10)
    assert(seen.result() == all.toVector && pages == 3)

  test("an afterKey without afterUploadId skips all of that key's uploads"):
    val b = newBucket()
    upload(b, "a")
    upload(b, "b")
    upload(b, "b")
    val c = upload(b, "c")
    assert(uploads(b, afterKey = Some("b")).uploads == Vector(c))

  // ---- Reading one part ----

  private def getPart(bucket: String, key: String, n: Int,
    select: ObjectInfo => Either[S3Error, Option[ByteRange]] = _ => Right(None)): Future[ObjectData] =
    backend.getObject(GetObjectRequest(bucket, key, select, partNumber = Some(n)))

  test("getObject with a partNumber serves that part of a multipart object"):
    val b = newBucket()
    val u = upload(b, "k")
    val first = mib(5, 1)
    val p1 = part(b, "k", u.uploadId, 1, first)
    val p2 = part(b, "k", u.uploadId, 2, "end".getBytes(UTF_8))
    complete(b, "k", u.uploadId, p1, p2)
    val five = first.length.toLong
    val second = await(getPart(b, "k", 2))
    assert(second.range.contains(ByteRange(five, five + 2)) && bodyOf(second).sameElements("end".getBytes(UTF_8)))
    val one = await(getPart(b, "k", 1))
    assert(one.range.contains(ByteRange(0, five - 1)) && bodyOf(one).sameElements(first))
    failure[S3Error.InvalidPart](getPart(b, "k", 3))

  test("partNumber 1 of a non-multipart object is the whole object"):
    val b = newBucket()
    putBytes(b, "k", "body".getBytes(UTF_8))
    val data = await(getPart(b, "k", 1))
    assert(data.range.isEmpty && bodyOf(data).sameElements("body".getBytes(UTF_8)))
    failure[S3Error.InvalidPart](getPart(b, "k", 2))

  test("select is applied before the part"):
    val b = newBucket()
    putBytes(b, "k", "body".getBytes(UTF_8))
    failure[S3Error.PreconditionFailed](getPart(b, "k", 1, _ => Left(S3Error.PreconditionFailed("If-Match"))))

  test("a part number completed twice in a row keeps its last entry, also on a retry"):
    // s3-tests test_multipart_resend_first_finishes_last: the stored part is the later one listed.
    val b = newBucket()
    val u = upload(b, "k")
    val first = part(b, "k", u.uploadId, 1, "first".getBytes(UTF_8))
    val last = part(b, "k", u.uploadId, 1, "last".getBytes(UTF_8))
    val info = complete(b, "k", u.uploadId, first, last)
    assert(info.partsCount.contains(1) && info.etag == Multipart.etag(Seq(last.etag)).get)
    assert(bodyOf(await(backend.getObject(GetObjectRequest(b, "k")))).sameElements("last".getBytes(UTF_8)))
    assert(complete(b, "k", u.uploadId, first, last) == info)

  test("a retried completion still checks the object size and the checksum"):
    val b = newBucket()
    val u = upload(b, "k", Some(ChecksumAlgorithm.SHA256))
    val p1 = part(b, "k", u.uploadId, 1, "one".getBytes(UTF_8), Some(ChecksumAlgorithm.SHA256))
    val info = complete(b, "k", u.uploadId, p1)
    val retry = completing(b, "k", u.uploadId, p1)
    val sum = info.checksum.get
    failure[S3Error.InvalidRequest](backend.completeMultipartUpload(retry.copy(objectSize = Some(4))))
    failure[S3Error.BadDigest](backend.completeMultipartUpload(
      retry.copy(checksum = Some(Checksum(ChecksumAlgorithm.SHA256, "AAAA" + sum.base64.drop(4))))))
    assert(await(backend.completeMultipartUpload(retry.copy(objectSize = Some(3),
      checksum = Some(Checksum(ChecksumAlgorithm.SHA256, sum.base64))))) == info)
    val plain = upload(b, "p")
    val q1 = part(b, "p", plain.uploadId, 1, "one".getBytes(UTF_8))
    complete(b, "p", plain.uploadId, q1)
    failure[S3Error.InvalidRequest](backend.completeMultipartUpload(
      completing(b, "p", plain.uploadId, q1).copy(checksum = Some(sum))))

  test("a part read with partNumber carries the part's checksum"):
    val b = newBucket()
    val u = upload(b, "k", Some(ChecksumAlgorithm.SHA256))
    val p1 = part(b, "k", u.uploadId, 1, mib(5, 1), Some(ChecksumAlgorithm.SHA256))
    val p2 = part(b, "k", u.uploadId, 2, "end".getBytes(UTF_8), Some(ChecksumAlgorithm.SHA256))
    complete(b, "k", u.uploadId, p1, p2)
    val data = await(getPart(b, "k", 2))
    data.body.cancel()
    assert(data.partChecksum == p2.checksum && p2.checksum.isDefined)
    putBytes(b, "plain", "body".getBytes(UTF_8), checksum = Some(ChecksumAlgorithm.CRC32))
    val whole = await(getPart(b, "plain", 1))
    whole.body.cancel()
    assert(whole.partChecksum.isEmpty && whole.info.checksum.isDefined)
