package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.Future
import scala.util.Success

/** Object operations: putObject, getObject, headObject, deleteObject and deleteObjects, on top of the bucket
  * operations. No listing.
  */
trait ObjectConformance extends ConformanceSupport:

  /** Each key in `present` is there, each in `absent` is `NoSuchKey`. */
  private def keysAre(bucket: String, present: Seq[String], absent: Seq[String]): Future[Unit] =
    for
      _ <- oneAfterAnother(present)(k => backend.headObject(HeadObjectRequest(bucket, k)))
      _ <- oneAfterAnother(absent)(k => failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(bucket, k))))
    yield ()

  private val x = "x".getBytes(UTF_8)

  conformance("putObject stores the bytes; headObject and getObject return the same info"):
    val bytes = "hello, objects".getBytes(UTF_8)
    val meta = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1", "b" -> "2"))
    for
      b <- newBucket()
      info <- putBytes(b, "dir/k", bytes, meta, owner = "OWNER1", checksum = Some(ChecksumAlgorithm.CRC32))
      head <- backend.headObject(HeadObjectRequest(b, "dir/k"))
      data <- backend.getObject(GetObjectRequest(b, "dir/k"))
      read <- bodyOf(data)
    yield
      assert(info.key == "dir/k" && info.size == bytes.length && info.owner == "OWNER1" && info.metadata == meta)
      assert(info.etag == digestsOf(bytes).md5Hex)
      assert(info.checksum == digestsOf(bytes, Some(ChecksumAlgorithm.CRC32)).checksum
        .map((a, d) => Checksum(a, a.encode(d))))
      assert(info.lastModified.getNano % 1000000 == 0, info.lastModified)
      assert(head == info)
      assert(data.info == info && data.range.isEmpty)
      assert(read.sameElements(bytes))

  conformance("an empty object has size 0 and the empty MD5"):
    for
      b <- newBucket()
      info <- putBytes(b, "empty", Array.emptyByteArray)
      data <- backend.getObject(GetObjectRequest(b, "empty"))
      read <- bodyOf(data)
    yield assert(info.size == 0 && info.etag == "d41d8cd98f00b204e9800998ecf8427e" && read.isEmpty)

  conformance("putObject replaces the object, its bytes and its metadata"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", "old".getBytes(UTF_8), ObjectMetadata(user = Vector("m" -> "1")))
      info <- putBytes(b, "k", "newer".getBytes(UTF_8))
      data <- backend.getObject(GetObjectRequest(b, "k"))
      read <- bodyOf(data)
    yield
      assert(info.metadata == ObjectMetadata() && info.size == 5)
      assert(new String(read, UTF_8) == "newer")

  conformance("getObject serves the range select picks, and fails with select's error"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", "0123456789".getBytes(UTF_8))
      data <- backend.getObject(GetObjectRequest(b, "k", _ => Right(Some(ByteRange(2, 7)))))
      read <- bodyOf(data)
      e <- failure[S3Error.PreconditionFailed](
        backend.getObject(GetObjectRequest(b, "k", _ => Left(S3Error.PreconditionFailed("If-Match")))))
    yield
      assert(data.range.contains(ByteRange(2, 7)))
      assert(new String(read, UTF_8) == "234567")
      assert(e.condition == "If-Match")

  conformance("select sees the stored info"):
    @volatile var seen: Option[ObjectInfo] = None
    for
      b <- newBucket()
      info <- putBytes(b, "k", "abc".getBytes(UTF_8))
      data <- backend.getObject(GetObjectRequest(b, "k", i => { seen = Some(i); Right(None) }))
    yield
      data.body.cancel()
      assert(seen.contains(info))

  conformance("a missing key is NoSuchKey; a missing bucket is NoSuchBucket"):
    val missing = uniqueBucket()
    val body = ByteStream(x)
    for
      b <- newBucket()
      e1 <- failure[S3Error.NoSuchKey](backend.getObject(GetObjectRequest(b, "nope")))
      e2 <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "nope")))
      _ <- failure[S3Error.NoSuchBucket](backend.getObject(GetObjectRequest(missing, "k")))
      _ <- failure[S3Error.NoSuchBucket](backend.headObject(HeadObjectRequest(missing, "k")))
      _ <- failure[S3Error.NoSuchBucket](backend.deleteObject(DeleteObjectRequest(missing, "k")))
      _ <- failure[S3Error.NoSuchBucket](backend.putObject(PutObjectRequest(missing, "k", 1, body,
        Future.successful(digestsOf(x)), "OWNER")))
      read <- body.read().transform(r => Success(r))
    yield
      assert(e1.key == "nope" && e2.key == "nope")
      assert(read.isFailure, "the body of a refused PUT is cancelled")

  conformance("a PUT whose digests fail commits nothing and the previous object stays"):
    val bytes = "new!".getBytes(UTF_8)
    val bad = Future.failed[BodyDigests](S3Error.BadDigest())
    for
      b <- newBucket()
      old <- putBytes(b, "k", "old".getBytes(UTF_8))
      _ <- failure[S3Error.BadDigest](backend.putObject(PutObjectRequest(b, "k", 4, ByteStream(bytes), bad, "OWNER")))
      head <- backend.headObject(HeadObjectRequest(b, "k"))
      _ <- failure[S3Error.BadDigest](backend.putObject(PutObjectRequest(b, "k2", 4, ByteStream(bytes), bad, "OWNER")))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k2")))
    yield assert(head == old)

  conformance("a PUT whose body fails commits nothing"):
    val broken = new ByteStream:
      def read() = Future.failed(StreamAborted("client gone"))
      def cancel() = ()
    for
      b <- newBucket()
      put <- backend.putObject(PutObjectRequest(b, "k", 4, broken, Future.never, "OWNER")).transform(Success(_))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k")))
    yield assert(put.isFailure)

  conformance("a GET already answered streams its own version, whatever happens to the key after"):
    val first = Array.fill[Byte](100000)(1)
    for
      b <- newBucket()
      _ <- putBytes(b, "k", first)
      data <- backend.getObject(GetObjectRequest(b, "k"))
      _ <- putBytes(b, "k", Array.fill[Byte](5)(2))
      _ <- backend.deleteObject(DeleteObjectRequest(b, "k"))
      read <- bodyOf(data)
    yield assert(read.sameElements(first))

  conformance("deleteObject removes the object, and deleting a missing key succeeds"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", x)
      first <- backend.deleteObject(DeleteObjectRequest(b, "k"))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k")))
      again <- backend.deleteObject(DeleteObjectRequest(b, "k"))
    yield assert(first == DeleteResult() && again == DeleteResult())

  conformance("deleteObjects removes the listed keys and answers one result per identifier, in order"):
    val ids = Vector(ObjectIdentifier("c"), ObjectIdentifier("missing"), ObjectIdentifier("a"))
    for
      b <- newBucket()
      _ <- oneAfterAnother(Seq("a", "b", "c"))(putBytes(b, _, x))
      results <- backend.deleteObjects(DeleteObjectsRequest(b, ids))
      _ <- keysAre(b, present = Seq("b"), absent = Seq("a", "c"))
    yield assert(results == ids.map(_ -> Right(DeleteResult())))

  conformance("deleteObjects answers a repeated key once per mention"):
    val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a"))
    for
      b <- newBucket()
      _ <- putBytes(b, "a", x)
      results <- backend.deleteObjects(DeleteObjectsRequest(b, ids))
      _ <- keysAre(b, present = Seq.empty, absent = Seq("a"))
    yield assert(results == ids.map(_ -> Right(DeleteResult())))

  conformance("deleteObjects of no identifiers answers nothing; of a missing bucket fails NoSuchBucket"):
    for
      b <- newBucket()
      results <- backend.deleteObjects(DeleteObjectsRequest(b, Vector.empty))
      _ <- failure[S3Error.NoSuchBucket](backend.deleteObjects(DeleteObjectsRequest(uniqueBucket(), Vector.empty)))
      _ <- failure[S3Error.NoSuchBucket](
        backend.deleteObjects(DeleteObjectsRequest(uniqueBucket(), Vector(ObjectIdentifier("a")))))
    yield assert(results.isEmpty)

  conformance("deleteBucket of a bucket holding an object fails BucketNotEmpty"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", x)
      e <- failure[S3Error.BucketNotEmpty](backend.deleteBucket(DeleteBucketRequest(b)))
      _ <- backend.deleteObject(DeleteObjectRequest(b, "k"))
      _ <- backend.deleteBucket(DeleteBucketRequest(b))
    yield assert(e.bucket == b)

  // Phase 1 limits and checks every backend makes (the SPI's scaladoc states them).

  conformance("later-phase object fields are NotImplemented, and a refused PUT's body is cancelled"):
    val body = RecordingStream()
    for
      b <- newBucket()
      _ <- oneAfterAnother(Seq[() => Future[?]](
        () => backend.putObject(PutObjectRequest(b, "k", 0, body, Future.never, "o",
          precondition = Some(WritePrecondition.IfNoneMatch))),
        () => backend.getObject(GetObjectRequest(b, "k", versionId = Some("v"))),
        () => backend.headObject(HeadObjectRequest(b, "k", versionId = Some("v"))),
        () => backend.deleteObject(DeleteObjectRequest(b, "k", versionId = Some("v")))))(f =>
        failure[S3Error.NotImplemented](f()))
    yield assert(body.cancelled)

  conformance("deleteObjects with a versionId is NotImplemented and deletes nothing"):
    val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a", Some("v1")))
    for
      b <- newBucket()
      _ <- putBytes(b, "a", Array.emptyByteArray)
      _ <- failure[S3Error.NotImplemented](backend.deleteObjects(DeleteObjectsRequest(b, ids)))
      head <- backend.headObject(HeadObjectRequest(b, "a"))
    yield assert(head.key == "a")

  conformance("a PUT whose digests disagree with its length is IncompleteBody"):
    val digests = BodyDigests(3, new Array[Byte](16), None)
    for
      b <- newBucket()
      _ <- failure[S3Error.IncompleteBody](backend.putObject(PutObjectRequest(b, "k", 4,
        ByteStream("abc".getBytes(UTF_8)), Future.successful(digests), "o")))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(b, "k")))
    yield succeed

  conformance("served buffers are read-only, so a reader cannot change the stored object"):
    val bytes = "abc".getBytes(UTF_8)
    for
      b <- newBucket()
      // The body hands over the caller's own array: changing it after the PUT must not change the object.
      _ <- backend.putObject(PutObjectRequest(b, "k", 3, ByteStream(bytes), Future.successful(digestsOf(bytes)), "o"))
      _ = bytes(0) = 'z'.toByte
      data <- backend.getObject(GetObjectRequest(b, "k"))
      buf <- data.body.read()
      _ = buf.filterNot(_.isReadOnly).foreach(_.put(0, 'z'.toByte))
      _ = data.body.cancel()
      again <- backend.getObject(GetObjectRequest(b, "k"))
      read <- bodyOf(again)
    yield assert(new String(read, UTF_8) == "abc")

  conformance("a range select picks outside the object is InvalidRange, not a short body"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", "abc".getBytes(UTF_8))
      errors <- oneAfterAnother(Seq(ByteRange(1, 3), ByteRange(2, 1), ByteRange(-1, 1)))(range =>
        failure[S3Error.InvalidRange](backend.getObject(GetObjectRequest(b, "k", _ => Right(Some(range))))))
    yield assert(errors.forall(_.actualObjectSize == 3), errors)
