package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.time.temporal.ChronoUnit
import org.scalatest.Assertion
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success}

/** Object operations: putObject, getObject, headObject, deleteObject and deleteObjects, on top of the bucket
  * operations. No listing.
  */
trait ObjectConformance extends ConformanceSupport:

  /** Each key in `present` is there, each in `absent` is `NoSuchKey`. */
  private def keysAre(bucket: String, present: Seq[String], absent: Seq[String]): Future[Unit] =
    for
      _ <- oneAfterAnother(present)(k => backend.headObject(HeadObjectRequest(Always, bucket, k)))
      _ <- oneAfterAnother(absent)(k =>
        failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, bucket, k))))
    yield ()

  private val x = "x".getBytes(UTF_8)

  conformance("putObject stores the bytes; headObject and getObject return the same info"):
    val author = AccountId.hashOf("OWNER1")
    val bytes = "hello, objects".getBytes(UTF_8)
    val meta = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1", "b" -> "2"))
    for
      b <- newBucket()
      info <- putBytes(b, "dir/k", bytes, meta, owner = author, checksum = Some(ChecksumAlgorithm.CRC32))
      head <- backend.headObject(HeadObjectRequest(Always, b, "dir/k"))
      data <- backend.getObject(GetObjectRequest(Always, b, "dir/k"))
      read <- bodyOf(data)
    yield
      assert(info.key == "dir/k" && info.size == bytes.length && info.owner == author && info.metadata == meta)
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
      data <- backend.getObject(GetObjectRequest(Always, b, "empty"))
      read <- bodyOf(data)
    yield assert(info.size == 0 && info.etag == "d41d8cd98f00b204e9800998ecf8427e" && read.isEmpty)

  conformance("putObject replaces the object, its bytes and its metadata"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", "old".getBytes(UTF_8), ObjectMetadata(user = Vector("m" -> "1")))
      info <- putBytes(b, "k", "newer".getBytes(UTF_8))
      data <- backend.getObject(GetObjectRequest(Always, b, "k"))
      read <- bodyOf(data)
    yield
      assert(info.metadata == ObjectMetadata() && info.size == 5)
      assert(new String(read, UTF_8) == "newer")

  conformance("getObject serves the range select picks, and fails with select's error"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", "0123456789".getBytes(UTF_8))
      data <- backend.getObject(GetObjectRequest(Always, b, "k", _ => Right(Some(ByteRange(2, 7)))))
      read <- bodyOf(data)
      e <- failure[S3Error.PreconditionFailed](
        backend.getObject(GetObjectRequest(Always, b, "k", _ => Left(S3Error.PreconditionFailed("If-Match")))))
    yield
      assert(data.range.contains(ByteRange(2, 7)))
      assert(new String(read, UTF_8) == "234567")
      assert(e.condition == "If-Match")

  conformance("select sees the stored info"):
    @volatile var seen: Option[ObjectInfo] = None
    for
      b <- newBucket()
      info <- putBytes(b, "k", "abc".getBytes(UTF_8))
      data <- backend.getObject(GetObjectRequest(Always, b, "k", i => { seen = Some(i); Right(None) }))
    yield
      data.body.cancel()
      assert(seen.contains(info))

  conformance("a missing key is NoSuchKey; a missing bucket is NoSuchBucket"):
    val missing = uniqueBucket()
    val body = ByteStream(x)
    for
      b <- newBucket()
      e1 <- failure[S3Error.NoSuchKey](backend.getObject(GetObjectRequest(Always, b, "nope")))
      e2 <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "nope")))
      _ <- failure[S3Error.NoSuchBucket](backend.getObject(GetObjectRequest(Always, missing, "k")))
      _ <- failure[S3Error.NoSuchBucket](backend.headObject(HeadObjectRequest(Always, missing, "k")))
      _ <- failure[S3Error.NoSuchBucket](backend.deleteObject(DeleteObjectRequest(Always, missing, "k")))
      _ <- failure[S3Error.NoSuchBucket](backend.putObject(PutObjectRequest(Always, missing, "k", 1, body,
        Future.successful(digestsOf(x)), ObjectOwner)))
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
      _ <- failure[S3Error.BadDigest](backend.putObject(
        PutObjectRequest(Always, b, "k", 4, ByteStream(bytes), bad, ObjectOwner)))
      head <- backend.headObject(HeadObjectRequest(Always, b, "k"))
      _ <- failure[S3Error.BadDigest](backend.putObject(
        PutObjectRequest(Always, b, "k2", 4, ByteStream(bytes), bad, ObjectOwner)))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "k2")))
    yield assert(head == old)

  conformance("a PUT whose body fails commits nothing"):
    val broken = new ByteStream:
      def read() = Future.failed(StreamAborted("client gone"))
      def cancel() = ()
    for
      b <- newBucket()
      put <- backend.putObject(PutObjectRequest(Always, b, "k", 4, broken, Future.never, ObjectOwner))
        .transform(Success(_))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "k")))
    yield assert(put.isFailure)

  conformance("a GET already answered streams its own version, whatever happens to the key after"):
    val first = Array.fill[Byte](100000)(1)
    for
      b <- newBucket()
      _ <- putBytes(b, "k", first)
      data <- backend.getObject(GetObjectRequest(Always, b, "k"))
      _ <- putBytes(b, "k", Array.fill[Byte](5)(2))
      _ <- backend.deleteObject(DeleteObjectRequest(Always, b, "k"))
      read <- bodyOf(data)
    yield assert(read.sameElements(first))

  conformance("deleteObject removes the object, and deleting a missing key succeeds"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", x)
      first <- backend.deleteObject(DeleteObjectRequest(Always, b, "k"))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "k")))
      again <- backend.deleteObject(DeleteObjectRequest(Always, b, "k"))
    yield assert(first == DeleteResult() && again == DeleteResult())

  conformance("deleteObjects removes the listed keys and answers one result per identifier, in order"):
    val ids = Vector(ObjectIdentifier("c"), ObjectIdentifier("missing"), ObjectIdentifier("a"))
    for
      b <- newBucket()
      _ <- oneAfterAnother(Seq("a", "b", "c"))(putBytes(b, _, x))
      results <- backend.deleteObjects(DeleteObjectsRequest(_ => Always, b, ids))
      _ <- keysAre(b, present = Seq("b"), absent = Seq("a", "c"))
    yield assert(results == ids.map(_ -> Right(DeleteResult())))

  conformance("deleteObjects answers a repeated key once per mention"):
    val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a"))
    for
      b <- newBucket()
      _ <- putBytes(b, "a", x)
      results <- backend.deleteObjects(DeleteObjectsRequest(_ => Always, b, ids))
      _ <- keysAre(b, present = Seq.empty, absent = Seq("a"))
    yield assert(results == ids.map(_ -> Right(DeleteResult())))

  conformance("deleteObjects of no identifiers answers nothing; of a missing bucket fails NoSuchBucket"):
    for
      b <- newBucket()
      results <- backend.deleteObjects(DeleteObjectsRequest(_ => Always, b, Vector.empty))
      _ <- failure[S3Error.NoSuchBucket](
        backend.deleteObjects(DeleteObjectsRequest(_ => Always, uniqueBucket(), Vector.empty)))
      _ <- failure[S3Error.NoSuchBucket](
        backend.deleteObjects(DeleteObjectsRequest(_ => Always, uniqueBucket(), Vector(ObjectIdentifier("a")))))
    yield assert(results.isEmpty)

  conformance("deleteBucket of a bucket holding an object fails BucketNotEmpty"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", x)
      e <- failure[S3Error.BucketNotEmpty](backend.deleteBucket(DeleteBucketRequest(Always, b)))
      _ <- backend.deleteObject(DeleteObjectRequest(Always, b, "k"))
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, b))
    yield assert(e.bucket == b)

  // Conditional writes and deletes.

  conformance("If-None-Match: * stores a new key and fails PreconditionFailed over an object"):
    for
      b <- newBucket()
      info <- conditional(b, "k", bytes("first"), WritePrecondition.IfNoneMatch)
      _ <- failure[S3Error.PreconditionFailed](
        conditional(b, "k", bytes("second"), WritePrecondition.IfNoneMatch))
      head <- backend.headObject(HeadObjectRequest(Always, b, "k"))
      stored <- content(b, "k")
    yield assert(head == info && stored == "first")

  conformance("If-Match replaces the object it names, or any with *, and fails PreconditionFailed over another"):
    for
      b <- newBucket()
      first <- putBytes(b, "k", bytes("first"))
      second <- conditional(b, "k", bytes("second"), WritePrecondition.IfMatch(first.etag))
      _ <- failure[S3Error.PreconditionFailed](
        conditional(b, "k", bytes("stale"), WritePrecondition.IfMatch(first.etag)))
      head <- backend.headObject(HeadObjectRequest(Always, b, "k"))
      kept <- content(b, "k")
      _ <- conditional(b, "k", bytes("any"), WritePrecondition.IfMatch("*"))
      replaced <- content(b, "k")
    yield assert(head == second && kept == "second" && replaced == "any")

  conformance("If-Match of a missing key fails NoSuchKey, and so does one of a deleted key; " +
    "If-None-Match then succeeds"):
    for
      b <- newBucket()
      _ <- oneAfterAnother(Seq("*", "0" * 32)): tag =>
        failure[S3Error.NoSuchKey](conditional(b, "k", x, WritePrecondition.IfMatch(tag)))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "k")))
      info <- putBytes(b, "k", x)
      _ <- backend.deleteObject(DeleteObjectRequest(Always, b, "k"))
      _ <- oneAfterAnother(Seq("*", info.etag)): tag =>
        failure[S3Error.NoSuchKey](conditional(b, "k", x, WritePrecondition.IfMatch(tag)))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "k")))
      _ <- conditional(b, "k", bytes("again"), WritePrecondition.IfNoneMatch)
      stored <- content(b, "k")
    yield assert(stored == "again")

  conformance("a PUT whose condition is false cancels its body unread"):
    val body = RecordingStream(x)
    for
      b <- newBucket()
      _ <- putBytes(b, "k", bytes("old"))
      _ <- failure[S3Error.PreconditionFailed](backend.putObject(PutObjectRequest(Always, b, "k", 1, body, Future.never,
        ObjectOwner, precondition = Some(WritePrecondition.IfNoneMatch))))
      stored <- content(b, "k")
    yield assert(body.reads == 0 && body.cancelled && stored == "old")

  /** Eight concurrent PUTs of `key` under `precondition`, with distinct bodies: exactly one wins. */
  private def onePutWins(bucket: String, key: String, precondition: WritePrecondition): Future[Assertion] =
    exactlyOneWins(bucket, key, (1 to 8).map: n =>
      val body = s"writer $n"
      body -> (() => conditional(bucket, key, bytes(body), precondition)))

  conformance("of 8 concurrent If-None-Match: * PUTs of one key exactly one succeeds"):
    newBucket().flatMap(onePutWins(_, "k", WritePrecondition.IfNoneMatch))

  conformance("of 8 concurrent If-Match PUTs on one ETag exactly one succeeds"):
    for
      b <- newBucket()
      old <- putBytes(b, "k", bytes("old"))
      result <- onePutWins(b, "k", WritePrecondition.IfMatch(old.etag))
    yield result

  /** A PUT of `text` under `precondition` whose digests are held back: `run` runs once the backend has read the
    * whole body, and only after it do the digests arrive. So the condition that answers is the one at commit.
    * A PUT that ends before its body does, or a `run` that fails, fails at once.
    */
  private def overtaken(bucket: String, key: String, text: String, precondition: WritePrecondition)(
    run: => Future[Any]): Future[ObjectInfo] =
    val data = bytes(text)
    val digests = Promise[BodyDigests]()
    val ended = Promise[Unit]()
    val body = new ByteStream:
      private val inner = ByteStream(data)
      def read(): Future[Option[ByteBuffer]] = inner.read().map: chunk =>
        if chunk.isEmpty then ended.trySuccess(())
        chunk
      def cancel(): Unit = inner.cancel()
    val put = backend.putObject(PutObjectRequest(Always, bucket, key, data.length.toLong, body, digests.future,
      ObjectOwner, precondition = Some(precondition)))
    // Not the PUT's own error as it is: the caller expects that of the commit, and would take it for one.
    put.onComplete: result =>
      ended.tryFailure(RuntimeException(s"the PUT ended before its body was read: $result", result.failed.getOrElse(null)))
    for
      _ <- ended.future
      _ <- run.andThen { case Failure(e) => digests.tryFailure(e) }
      _ = digests.success(digestsOf(data))
      info <- put
    yield info

  conformance("If-None-Match: * is judged at commit: a key stored while the body arrived fails the PUT"):
    for
      b <- newBucket()
      _ <- failure[S3Error.PreconditionFailed](
        overtaken(b, "k", "held", WritePrecondition.IfNoneMatch)(putBytes(b, "k", bytes("plain"))))
      stored <- content(b, "k")
    yield assert(stored == "plain")

  conformance("If-Match is judged at commit: an object replaced while the body arrived fails the PUT"):
    for
      b <- newBucket()
      old <- putBytes(b, "k", bytes("old"))
      _ <- failure[S3Error.PreconditionFailed](
        overtaken(b, "k", "held", WritePrecondition.IfMatch(old.etag))(putBytes(b, "k", bytes("newer"))))
      stored <- content(b, "k")
    yield assert(stored == "newer")

  conformance("a conditional delete deletes on a match and fails PreconditionFailed otherwise"):
    // For each condition, on its own key: one that does not hold (none for *), then one that does.
    val conditions: Seq[(String, ObjectInfo => (Option[DeleteCondition], DeleteCondition))] =
      def seconds(info: ObjectInfo) = info.lastModified.truncatedTo(ChronoUnit.SECONDS)
      Seq(
        "etag" -> (i => (Some(DeleteCondition(etag = Some("0" * 32))), DeleteCondition(etag = Some(i.etag)))),
        "any" -> (_ => (None, DeleteCondition(etag = Some("*")))),
        "time" -> (i => (Some(DeleteCondition(lastModified = Some(seconds(i).minusSeconds(1)))),
          DeleteCondition(lastModified = Some(seconds(i))))),
        "size" -> (i => (Some(DeleteCondition(size = Some(i.size + 1))), DeleteCondition(size = Some(i.size)))))
    def delete(b: String, key: String, condition: DeleteCondition) =
      backend.deleteObject(DeleteObjectRequest(Always, b, key, condition = Some(condition)))
    newBucket().flatMap: b =>
      oneAfterAnother(conditions): (key, of) =>
        for
          _ <- putBytes(b, key, bytes("body"))
          info <- backend.headObject(HeadObjectRequest(Always, b, key))
          (no, yes) = of(info)
          _ <- oneAfterAnother(no.toSeq)(c => failure[S3Error.PreconditionFailed](delete(b, key, c)))
          kept <- content(b, key)
          result <- delete(b, key, yes)
          _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, key)))
        yield assert(kept == "body" && result == DeleteResult(), key)
      .map(_ => succeed)

  conformance("a conditional delete of a missing key succeeds"):
    val condition = DeleteCondition(Some("0" * 32), Some(java.time.Instant.EPOCH), Some(99))
    for
      b <- newBucket()
      result <- backend.deleteObject(DeleteObjectRequest(Always, b, "missing", condition = Some(condition)))
      any <- backend.deleteObject(DeleteObjectRequest(Always, b, "missing",
        condition = Some(DeleteCondition(Some("*")))))
    yield assert(result == DeleteResult() && any == DeleteResult())

  conformance("deleteObjects judges each identifier's own condition"):
    val wrong = Some(DeleteCondition(size = Some(99)))
    for
      b <- newBucket()
      a <- putBytes(b, "a", x)
      _ <- oneAfterAnother(Seq("b", "c"))(putBytes(b, _, x))
      ids = Vector(ObjectIdentifier("a", condition = Some(DeleteCondition(Some(a.etag)))),
        ObjectIdentifier("b", condition = wrong), ObjectIdentifier("c"),
        ObjectIdentifier("missing", condition = wrong))
      results <- backend.deleteObjects(DeleteObjectsRequest(_ => Always, b, ids))
      _ <- keysAre(b, present = Seq("b"), absent = Seq("a", "c", "missing"))
      kept <- content(b, "b")
    yield
      assert(results.map(_._1) == ids && kept == "x")
      results.map(_._2) match
        case Vector(Right(first), Left(_: S3Error.PreconditionFailed), Right(third), Right(fourth)) =>
          assert(Seq(first, third, fourth).forall(_ == DeleteResult()))
        case other => fail(s"unexpected results: $other")

  conformance("deleteObjects of one key twice, once with a false condition, answers both mentions in order"):
    val ids = Vector(ObjectIdentifier("a", condition = Some(DeleteCondition(size = Some(99)))), ObjectIdentifier("a"))
    for
      b <- newBucket()
      _ <- putBytes(b, "a", x)
      results <- backend.deleteObjects(DeleteObjectsRequest(_ => Always, b, ids))
      _ <- keysAre(b, present = Seq.empty, absent = Seq("a"))
    yield
      assert(results.map(_._1) == ids)
      // The false condition is judged on the object, or, if the other mention went first, on nothing.
      results(0)._2 match
        case Right(_) | Left(_: S3Error.PreconditionFailed) => ()
        case other => fail(s"unexpected result: $other")
      assert(results(1)._2 == Right(DeleteResult()))

  // Phase 1 limits and checks every backend makes (the SPI's scaladoc states them).

  conformance("a versionId is NotImplemented"):
    for
      b <- newBucket()
      _ <- oneAfterAnother(Seq[() => Future[?]](
        () => backend.getObject(GetObjectRequest(Always, b, "k", versionId = Some("v"))),
        () => backend.headObject(HeadObjectRequest(Always, b, "k", versionId = Some("v"))),
        () => backend.deleteObject(DeleteObjectRequest(Always, b, "k", versionId = Some("v")))))(f =>
        failure[S3Error.NotImplemented](f()))
    yield succeed

  conformance("deleteObjects with a versionId is NotImplemented and deletes nothing"):
    val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a", Some("v1")))
    for
      b <- newBucket()
      _ <- putBytes(b, "a", Array.emptyByteArray)
      _ <- failure[S3Error.NotImplemented](backend.deleteObjects(DeleteObjectsRequest(_ => Always, b, ids)))
      head <- backend.headObject(HeadObjectRequest(Always, b, "a"))
    yield assert(head.key == "a")

  conformance("a PUT whose digests disagree with its length is IncompleteBody"):
    val digests = BodyDigests(3, new Array[Byte](16), None)
    for
      b <- newBucket()
      _ <- failure[S3Error.IncompleteBody](backend.putObject(PutObjectRequest(Always, b, "k", 4,
        ByteStream("abc".getBytes(UTF_8)), Future.successful(digests), ObjectOwner)))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "k")))
    yield succeed

  conformance("served buffers are read-only, so a reader cannot change the stored object"):
    val bytes = "abc".getBytes(UTF_8)
    for
      b <- newBucket()
      // The body hands over the caller's own array: changing it after the PUT must not change the object.
      _ <- backend.putObject(
        PutObjectRequest(Always, b, "k", 3, ByteStream(bytes), Future.successful(digestsOf(bytes)), ObjectOwner))
      _ = bytes(0) = 'z'.toByte
      data <- backend.getObject(GetObjectRequest(Always, b, "k"))
      buf <- data.body.read()
      _ = buf.filterNot(_.isReadOnly).foreach(_.put(0, 'z'.toByte))
      _ = data.body.cancel()
      again <- backend.getObject(GetObjectRequest(Always, b, "k"))
      read <- bodyOf(again)
    yield assert(new String(read, UTF_8) == "abc")

  conformance("a range select picks outside the object is InvalidRange, not a short body"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", "abc".getBytes(UTF_8))
      errors <- oneAfterAnother(Seq(ByteRange(1, 3), ByteRange(2, 1), ByteRange(-1, 1)))(range =>
        failure[S3Error.InvalidRange](backend.getObject(GetObjectRequest(Always, b, "k", _ => Right(Some(range))))))
    yield assert(errors.forall(_.actualObjectSize == 3), errors)
