package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{Future, Promise}

/** Multipart uploads (create, uploadPart, complete, abort, listParts, listMultipartUploads) and reading one part
  * with `GetObjectRequest.partNumber`, on top of every other area's operations.
  */
trait MultipartConformance extends ConformanceSupport:

  private val Me = AccountId.hashOf("ME")

  /** `n` MiB of the byte `fill`. */
  protected def mib(n: Int, fill: Int): Array[Byte] = Array.fill[Byte](n << 20)(fill.toByte)

  protected def upload(bucket: String, key: String, algorithm: Option[ChecksumAlgorithm] = None,
    checksumType: Option[ChecksumType] = None, metadata: ObjectMetadata = ObjectMetadata(),
    owner: AccountId = ObjectOwner): Future[UploadInfo] =
    backend.createMultipartUpload(CreateUploadRequest(Always, bucket, key, owner, metadata, algorithm, checksumType))

  /** Uploads `bytes` (sent as three chunks) as part `n`. */
  protected def part(bucket: String, key: String, uploadId: String, n: Int, bytes: Array[Byte],
    checksum: Option[ChecksumAlgorithm] = None): Future[PartInfo] =
    val third = math.max((bytes.length + 2) / 3, 1)
    backend.uploadPart(UploadPartRequest(Always, bucket, key, uploadId, n, bytes.length.toLong,
      ByteStream(bytes.grouped(third).toSeq*), Future.successful(digestsOf(bytes, checksum))))

  protected def completing(bucket: String, key: String, uploadId: String, parts: PartInfo*): CompleteUploadRequest =
    CompleteUploadRequest(Always, bucket, key, uploadId, parts.map(p => CompletedPart(p.partNumber, p.etag)).toVector)

  protected def completeUpload(bucket: String, key: String, uploadId: String, parts: PartInfo*): Future[ObjectInfo] =
    backend.completeMultipartUpload(completing(bucket, key, uploadId, parts*))

  conformance("createMultipartUpload records the upload; ids sort by creation"):
    val meta = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1"))
    for
      b <- newBucket()
      first <- upload(b, "k", Some(ChecksumAlgorithm.CRC32), Some(ChecksumType.FullObject), meta, Me)
      second <- upload(b, "k")
      _ <- failure[S3Error.NoSuchBucket](backend.createMultipartUpload(
        CreateUploadRequest(Always, uniqueBucket(), "k", ObjectOwner)))
    yield
      assert(first.uploadId != second.uploadId && first.uploadId < second.uploadId)
      assert(first.key == "k" && first.owner == Me && first.metadata == meta)
      assert(first.checksumAlgorithm.contains(ChecksumAlgorithm.CRC32) &&
        first.checksumType.contains(ChecksumType.FullObject))

  conformance("a completed upload is the object its parts make"):
    val meta = ObjectMetadata(contentType = Some("text/plain"))
    val (d1, d2, d3) = (mib(5, 1), mib(5, 2), bytes("end"))
    for
      b <- newBucket()
      u <- upload(b, "k", metadata = meta, owner = Me)
      p3 <- part(b, "k", u.uploadId, 3, d3)
      p1 <- part(b, "k", u.uploadId, 1, d1)
      p2 <- part(b, "k", u.uploadId, 2, d2)
      info <- completeUpload(b, "k", u.uploadId, p1, p2, p3)
      data <- backend.getObject(GetObjectRequest(Always, b, "k"))
      read <- bodyOf(data)
      _ <- failure[S3Error.NoSuchUpload](backend.uploadPart(UploadPartRequest(Always, b, "k", u.uploadId, 4, 1,
        ByteStream(bytes("x")), Future.successful(digestsOf(bytes("x"))))))
    yield
      assert(info.etag == Multipart.etag(Seq(p1.etag, p2.etag, p3.etag)).get)
      assert(info.partsCount.contains(3) && info.size == d1.length + d2.length + 3L)
      assert(info.metadata == meta && info.owner == Me && info.key == "k")
      assert(data.info == info && read.sameElements(d1 ++ d2 ++ d3))

  conformance("listParts with maxParts 0 answers the upload alone"):
    for
      b <- newBucket()
      u <- upload(b, "k", Some(ChecksumAlgorithm.SHA256))
      _ <- part(b, "k", u.uploadId, 1, bytes("one"), Some(ChecksumAlgorithm.SHA256))
      listed <- backend.listParts(ListPartsRequest(Always, b, "k", u.uploadId, maxParts = 0))
    yield assert(listed == ListPartsResult(u, Vector.empty, truncated = false))

  conformance("a re-sent part replaces the earlier one"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      x <- part(b, "k", u.uploadId, 1, bytes("xxx"))
      y <- part(b, "k", u.uploadId, 1, bytes("yy"))
      _ <- failure[S3Error.InvalidPart](backend.completeMultipartUpload(completing(b, "k", u.uploadId, x)))
      _ <- completeUpload(b, "k", u.uploadId, y)
      read <- readObject(b, "k")
    yield
      assert(y.etag == digestsOf(bytes("yy")).md5Hex && y.size == 2)
      assert(read.sameElements(bytes("yy")))

  conformance("completing with some of the parts uses only those"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      p1 <- part(b, "k", u.uploadId, 1, mib(5, 1))
      _ <- part(b, "k", u.uploadId, 2, mib(5, 2))
      p3 <- part(b, "k", u.uploadId, 3, bytes("three"))
      info <- completeUpload(b, "k", u.uploadId, p1, p3)
      read <- readObject(b, "k")
    yield
      assert(info.partsCount.contains(2))
      assert(read.sameElements(mib(5, 1) ++ bytes("three")))

  conformance("completing again returns the object these parts produced"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      p1 <- part(b, "k", u.uploadId, 1, bytes("one"))
      info <- completeUpload(b, "k", u.uploadId, p1)
      again <- completeUpload(b, "k", u.uploadId, p1)
      _ <- putBytes(b, "k", bytes("other"))
      _ <- failure[S3Error.NoSuchUpload](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1)))
    yield assert(again == info)

  conformance("completion errors leave the upload in place"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      p1 <- part(b, "k", u.uploadId, 1, bytes("a"))
      p2 <- part(b, "k", u.uploadId, 2, bytes("b"))
      _ <- failure[S3Error.InvalidPart](
        backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1.copy(etag = "f" * 32))))
      _ <- failure[S3Error.InvalidPartOrder](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p2, p1)))
      _ <- failure[S3Error.EntityTooSmall](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1, p2)))
      _ <- completeUpload(b, "k", u.uploadId, p2)
      read <- readObject(b, "k")
    yield assert(read.sameElements(bytes("b")))

  conformance("uploadPart, complete and abort of a missing upload are NoSuchUpload"):
    for
      b <- newBucket()
      other <- upload(b, "other")
      _ <- oneAfterAnother(Seq(s"missing-${randomHex()}", other.uploadId)): id =>
        val body = RecordingStream(bytes("x"))
        for
          e <- failure[S3Error.NoSuchUpload](backend.uploadPart(UploadPartRequest(Always, b, "k", id, 1, 1, body,
            Future.successful(digestsOf(bytes("x"))))))
          _ <- failure[S3Error.NoSuchUpload](backend.completeMultipartUpload(CompleteUploadRequest(Always, b, "k", id,
            Vector(CompletedPart(1, "0" * 32)))))
          _ <- failure[S3Error.NoSuchUpload](backend.abortMultipartUpload(AbortUploadRequest(Always, b, "k", id)))
        yield
          assert(e.uploadId == id)
          assert(body.cancelled && body.reads == 0)
    yield succeed

  conformance("abortMultipartUpload discards the upload"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      p1 <- part(b, "k", u.uploadId, 1, bytes("a"))
      _ <- backend.abortMultipartUpload(AbortUploadRequest(Always, b, "k", u.uploadId))
      _ <- failure[S3Error.NoSuchUpload](backend.completeMultipartUpload(completing(b, "k", u.uploadId, p1)))
      _ <- failure[S3Error.NoSuchUpload](backend.abortMultipartUpload(AbortUploadRequest(Always, b, "k", u.uploadId)))
      _ <- failure[S3Error.NoSuchUpload](backend.uploadPart(UploadPartRequest(Always, b, "k", u.uploadId, 1, 1,
        ByteStream(bytes("a")), Future.successful(digestsOf(bytes("a"))))))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "k")))
    yield succeed

  /** A 2-byte body whose second byte arrives when `release` completes; `started` completes at the first read. */
  private final class Held(release: Future[Unit]) extends ByteStream:
    private val first = Promise[Unit]()
    val started: Future[Unit] = first.future
    private var sent = 0
    // An uncontended lock around `sent`, never a wait: test code must not block.
    def read(): Future[Option[ByteBuffer]] = synchronized:
      sent += 1
      first.trySuccess(())
      sent match
        case 1 => Future.successful(Some(ByteBuffer.wrap(Array[Byte](1))))
        case 2 => release.map(_ => Some(ByteBuffer.wrap(Array[Byte](2))))
        case _ => Future.successful(None)
    def cancel(): Unit = ()

  conformance("a part still uploading when the upload ends fails NoSuchUpload"):
    val held = Array[Byte](1, 2)
    oneAfterAnother(Seq("abort", "complete")): ending =>
      val release = Promise[Unit]()
      val body = Held(release.future)
      for
        b <- newBucket()
        u <- upload(b, "k")
        other <- part(b, "k", u.uploadId, 1, bytes("done"))
        pending = backend.uploadPart(UploadPartRequest(Always, b, "k", u.uploadId, 2, 2, body,
          Future.successful(digestsOf(held))))
        _ <- body.started // the backend is reading the part
        finished <-
          if ending == "abort" then backend.abortMultipartUpload(AbortUploadRequest(Always, b, "k", u.uploadId))
            .map(_ => None)
          else completeUpload(b, "k", u.uploadId, other).map(Some(_))
        _ = release.success(())
        _ <- failure[S3Error.NoSuchUpload](pending)
        read <- finished.fold(Future.successful(None))(_ =>
          backend.getObject(GetObjectRequest(Always, b, "k")).flatMap(d => bodyOf(d).map(bs => Some(d.info -> bs))))
      yield finished.foreach: info =>
        val (stored, bs) = read.get
        assert(stored == info && bs.sameElements(bytes("done")), ending)
    .map(_ => succeed)

  conformance("a part whose digests fail stores nothing"):
    val abc = bytes("abc")
    for
      b <- newBucket()
      u <- upload(b, "k")
      _ <- failure[S3Error.BadDigest](backend.uploadPart(UploadPartRequest(Always, b, "k", u.uploadId, 1, 3,
        ByteStream(abc), Future.failed(S3Error.BadDigest()))))
      _ <- failure[S3Error.InvalidPart](backend.completeMultipartUpload(CompleteUploadRequest(Always, b, "k",
        u.uploadId, Vector(CompletedPart(1, digestsOf(abc).md5Hex)))))
    yield succeed

  conformance("a part must carry the upload's checksum"):
    val abc = bytes("abc")
    for
      b <- newBucket()
      u <- upload(b, "k", Some(ChecksumAlgorithm.CRC32))
      _ <- failure[S3Error.InvalidRequest](backend.uploadPart(UploadPartRequest(Always, b, "k", u.uploadId, 1, 3,
        ByteStream(abc), Future.successful(digestsOf(abc)))))
      p1 <- part(b, "k", u.uploadId, 1, abc, Some(ChecksumAlgorithm.CRC32))
      info <- completeUpload(b, "k", u.uploadId, p1)
    yield
      assert(p1.checksum.map(_.algorithm).contains(ChecksumAlgorithm.CRC32))
      assert(info.checksum.map(c => (c.algorithm, c.checksumType))
        .contains((ChecksumAlgorithm.CRC32, ChecksumType.Composite)))

  conformance("deleteBucket discards uploads in progress"):
    for
      b <- newBucket()
      _ <- upload(b, "k")
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, b))
      _ <- failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, b)))
    yield succeed

  conformance("a completion with If-None-Match: * over an object fails PreconditionFailed " +
    "and leaves the upload usable"):
    for
      b <- newBucket()
      old <- putBytes(b, "k", bytes("old"))
      u <- upload(b, "k")
      p <- part(b, "k", u.uploadId, 1, bytes("new"))
      request = completing(b, "k", u.uploadId, p)
      _ <- failure[S3Error.PreconditionFailed](
        backend.completeMultipartUpload(request.copy(precondition = Some(WritePrecondition.IfNoneMatch))))
      head <- backend.headObject(HeadObjectRequest(Always, b, "k"))
      kept <- readObject(b, "k")
      parts <- backend.listParts(ListPartsRequest(Always, b, "k", u.uploadId))
      _ <- backend.completeMultipartUpload(request)
      completed <- readObject(b, "k")
    yield
      assert(head == old && kept.sameElements(bytes("old")))
      assert(parts.parts == Vector(p))
      assert(completed.sameElements(bytes("new")))

  conformance("a completion with If-Match: true, false, and of a missing key"):
    /** An upload of `key` with one part, and its completion under `If-Match: etag`. */
    def matching(b: String, key: String, etag: String): Future[CompleteUploadRequest] =
      for
        u <- upload(b, key)
        p <- part(b, key, u.uploadId, 1, bytes("new"))
      yield completing(b, key, u.uploadId, p).copy(precondition = Some(WritePrecondition.IfMatch(etag)))
    for
      b <- newBucket()
      old <- putBytes(b, "k", bytes("old"))
      wrong <- matching(b, "k", "0" * 32)
      _ <- failure[S3Error.PreconditionFailed](backend.completeMultipartUpload(wrong))
      kept <- readObject(b, "k")
      right <- matching(b, "k", old.etag)
      info <- backend.completeMultipartUpload(right)
      replaced <- readObject(b, "k")
      // A refused upload is still there: it lists its part, and completes once the condition holds.
      mismatched <- backend.listParts(ListPartsRequest(Always, b, "k", wrong.uploadId))
      _ <- backend.completeMultipartUpload(wrong.copy(precondition = Some(WritePrecondition.IfMatch(info.etag))))
      missing <- matching(b, "none", "*")
      _ <- failure[S3Error.NoSuchKey](backend.completeMultipartUpload(missing))
      _ <- failure[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, b, "none")))
      _ <- backend.completeMultipartUpload(missing.copy(precondition = None))
      created <- content(b, "none")
    yield
      assert(mismatched.parts.map(_.partNumber) == Vector(1) && created == "new")
      assert(kept.sameElements(bytes("old")))
      assert(info.partsCount.contains(1) && replaced.sameElements(bytes("new")))

  conformance("of 8 uploads of one key completed concurrently with If-None-Match: * exactly one succeeds"):
    for
      b <- newBucket()
      completions <- oneAfterAnother(1 to 8): n =>
        val body = s"upload $n"
        for
          u <- upload(b, "k")
          p <- part(b, "k", u.uploadId, 1, bytes(body))
        yield
          val request = completing(b, "k", u.uploadId, p).copy(precondition = Some(WritePrecondition.IfNoneMatch))
          body -> (() => backend.completeMultipartUpload(request))
      result <- exactlyOneWins(b, "k", completions)
    yield result

  conformance("a conditional completion repeated after it succeeded answers the object"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      p <- part(b, "k", u.uploadId, 1, bytes("one"))
      request = completing(b, "k", u.uploadId, p).copy(precondition = Some(WritePrecondition.IfNoneMatch))
      info <- backend.completeMultipartUpload(request)
      again <- backend.completeMultipartUpload(request)
    yield assert(again == info)

  // ---- Listing parts and uploads ----

  private def listedParts(bucket: String, key: String, uploadId: String, afterPart: Option[Int] = None,
    maxParts: Int = 1000): Future[ListPartsResult] =
    backend.listParts(ListPartsRequest(Always, bucket, key, uploadId, afterPart, maxParts))

  private def listedUploads(bucket: String, prefix: String = "", delimiter: Option[String] = None,
    afterKey: Option[String] = None, afterUploadId: Option[String] = None, max: Int = 1000): Future[ListUploadsResult] =
    backend.listMultipartUploads(ListUploadsRequest(Always, bucket, prefix, delimiter, afterKey, afterUploadId, max))

  conformance("listParts lists parts in number order with their info"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      p3 <- part(b, "k", u.uploadId, 3, bytes("c"))
      p1 <- part(b, "k", u.uploadId, 1, bytes("a"))
      p2 <- part(b, "k", u.uploadId, 2, bytes("b"))
      r <- listedParts(b, "k", u.uploadId)
    yield assert(r.parts == Vector(p1, p2, p3) && !r.truncated && r.upload == u)

  conformance("listParts pages with afterPart and maxParts"):
    for
      b <- newBucket()
      u <- upload(b, "k")
      ps <- oneAfterAnother(1 to 3)(n => part(b, "k", u.uploadId, n, Array(n.toByte)))
      first <- listedParts(b, "k", u.uploadId, maxParts = 2)
      rest <- listedParts(b, "k", u.uploadId, afterPart = Some(2))
      none <- listedParts(b, "k", u.uploadId, maxParts = 0)
    yield
      assert(first.parts == ps.take(2) && first.truncated)
      assert(rest.parts == ps.drop(2) && !rest.truncated)
      assert(none.parts.isEmpty && !none.truncated)

  conformance("listParts of a missing upload is NoSuchUpload"):
    for
      b <- newBucket()
      _ <- failure[S3Error.NoSuchUpload](backend.listParts(ListPartsRequest(Always, b, "k", s"missing-${randomHex()}")))
      _ <- failure[S3Error.NoSuchBucket](backend.listParts(ListPartsRequest(Always, uniqueBucket(), "k", "u")))
    yield succeed

  conformance("listMultipartUploads lists by key, then by creation"):
    for
      b <- newBucket()
      b1 <- upload(b, "b")
      a <- upload(b, "a")
      b2 <- upload(b, "b")
      cd <- upload(b, "c/d")
      done <- upload(b, "done")
      p <- part(b, "done", done.uploadId, 1, bytes("x"))
      _ <- completeUpload(b, "done", done.uploadId, p)
      aborted <- upload(b, "gone")
      _ <- backend.abortMultipartUpload(AbortUploadRequest(Always, b, "gone", aborted.uploadId))
      r <- listedUploads(b)
      _ <- failure[S3Error.NoSuchBucket](backend.listMultipartUploads(ListUploadsRequest(Always, uniqueBucket())))
    yield assert(r.uploads == Vector(a, b1, b2, cd) && r.commonPrefixes.isEmpty && !r.truncated)

  conformance("prefix and delimiter group uploads like keys"):
    for
      b <- newBucket()
      cd <- upload(b, "c/d")
      _ <- oneAfterAnother(Seq("c/e/f", "c/e/g", "z"))(upload(b, _))
      r <- listedUploads(b, prefix = "c/", delimiter = Some("/"))
    yield assert(r.uploads == Vector(cd) && r.commonPrefixes == Vector("c/e/"))

  conformance("paging with the markers returns every upload once"):
    def pages(b: String, afterKey: Option[String], afterId: Option[String], seen: Vector[UploadInfo],
      count: Int): Future[(Vector[UploadInfo], Int)] =
      if count > 10 then Future.successful(fail("more than 10 pages"))
      else
        listedUploads(b, afterKey = afterKey, afterUploadId = afterId, max = 2).flatMap: r =>
          if r.truncated then pages(b, r.nextAfterKey, r.nextAfterUploadId, seen ++ r.uploads, count + 1)
          else Future.successful((seen ++ r.uploads, count))
    for
      b <- newBucket()
      all <- oneAfterAnother(Seq("a", "b", "b", "c", "c"))(upload(b, _))
      (seen, count) <- pages(b, None, None, Vector.empty, 1)
    yield assert(seen == all.sortBy(u => (u.key, u.uploadId)) && count == 3)

  conformance("an afterKey without afterUploadId skips all of that key's uploads"):
    for
      b <- newBucket()
      _ <- oneAfterAnother(Seq("a", "b", "b"))(upload(b, _))
      c <- upload(b, "c")
      r <- listedUploads(b, afterKey = Some("b"))
    yield assert(r.uploads == Vector(c))

  // ---- Reading one part ----

  private def getPart(bucket: String, key: String, n: Int,
    select: ObjectInfo => Either[S3Error, Option[ByteRange]] = _ => Right(None)): Future[ObjectData] =
    backend.getObject(GetObjectRequest(Always, bucket, key, select, partNumber = Some(n)))

  conformance("getObject with a partNumber serves that part of a multipart object"):
    val first = mib(5, 1)
    val five = first.length.toLong
    for
      b <- newBucket()
      u <- upload(b, "k")
      p1 <- part(b, "k", u.uploadId, 1, first)
      p2 <- part(b, "k", u.uploadId, 2, bytes("end"))
      _ <- completeUpload(b, "k", u.uploadId, p1, p2)
      second <- getPart(b, "k", 2)
      secondBytes <- bodyOf(second)
      one <- getPart(b, "k", 1)
      oneBytes <- bodyOf(one)
      _ <- failure[S3Error.InvalidPart](getPart(b, "k", 3))
    yield
      assert(second.range.contains(ByteRange(five, five + 2)) && secondBytes.sameElements(bytes("end")))
      assert(one.range.contains(ByteRange(0, five - 1)) && oneBytes.sameElements(first))

  conformance("partNumber 1 of a non-multipart object is the whole object"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", bytes("body"))
      data <- getPart(b, "k", 1)
      read <- bodyOf(data)
      _ <- failure[S3Error.InvalidPart](getPart(b, "k", 2))
    yield assert(data.range.isEmpty && read.sameElements(bytes("body")))

  conformance("select is applied before the part"):
    for
      b <- newBucket()
      _ <- putBytes(b, "k", bytes("body"))
      _ <- failure[S3Error.PreconditionFailed](getPart(b, "k", 1, _ => Left(S3Error.PreconditionFailed("If-Match"))))
    yield succeed

  conformance("a part number completed twice in a row keeps its last entry, also on a retry"):
    // s3-tests test_multipart_resend_first_finishes_last: the stored part is the later one listed.
    for
      b <- newBucket()
      u <- upload(b, "k")
      first <- part(b, "k", u.uploadId, 1, bytes("first"))
      last <- part(b, "k", u.uploadId, 1, bytes("last"))
      info <- completeUpload(b, "k", u.uploadId, first, last)
      read <- readObject(b, "k")
      again <- completeUpload(b, "k", u.uploadId, first, last)
    yield
      assert(info.partsCount.contains(1) && info.etag == Multipart.etag(Seq(last.etag)).get)
      assert(read.sameElements(bytes("last")))
      assert(again == info)

  conformance("a retried completion still checks the object size and the checksum"):
    val sha = Some(ChecksumAlgorithm.SHA256)
    for
      b <- newBucket()
      u <- upload(b, "k", sha)
      p1 <- part(b, "k", u.uploadId, 1, bytes("one"), sha)
      info <- completeUpload(b, "k", u.uploadId, p1)
      retry = completing(b, "k", u.uploadId, p1)
      sum = info.checksum.get
      _ <- failure[S3Error.InvalidRequest](backend.completeMultipartUpload(retry.copy(objectSize = Some(4))))
      _ <- failure[S3Error.BadDigest](backend.completeMultipartUpload(
        retry.copy(checksum = Some(Checksum(ChecksumAlgorithm.SHA256, "AAAA" + sum.base64.drop(4))))))
      again <- backend.completeMultipartUpload(retry.copy(objectSize = Some(3),
        checksum = Some(Checksum(ChecksumAlgorithm.SHA256, sum.base64))))
      plain <- upload(b, "p")
      q1 <- part(b, "p", plain.uploadId, 1, bytes("one"))
      _ <- completeUpload(b, "p", plain.uploadId, q1)
      _ <- failure[S3Error.InvalidRequest](backend.completeMultipartUpload(
        completing(b, "p", plain.uploadId, q1).copy(checksum = Some(sum))))
    yield assert(again == info)

  conformance("a part read with partNumber carries the part's checksum"):
    val sha = Some(ChecksumAlgorithm.SHA256)
    for
      b <- newBucket()
      u <- upload(b, "k", sha)
      p1 <- part(b, "k", u.uploadId, 1, mib(5, 1), sha)
      p2 <- part(b, "k", u.uploadId, 2, bytes("end"), sha)
      _ <- completeUpload(b, "k", u.uploadId, p1, p2)
      data <- getPart(b, "k", 2)
      _ = data.body.cancel()
      _ <- putBytes(b, "plain", bytes("body"), checksum = Some(ChecksumAlgorithm.CRC32))
      whole <- getPart(b, "plain", 1)
      _ = whole.body.cancel()
    yield
      assert(data.partChecksum == p2.checksum && p2.checksum.isDefined)
      assert(whole.partChecksum.isEmpty && whole.info.checksum.isDefined)
