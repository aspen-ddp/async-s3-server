package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.time.Instant
import org.scalatest.Assertion
import scala.concurrent.Future
import scala.util.{Failure, Success}

/** `copyObject`, on top of every other area's operations. Each kind of source is copied: sizes from nothing to
  * 16 MiB, and multipart objects of one part and of three, so that a backend that lays objects of different sizes
  * out differently meets each layout.
  */
trait CopyConformance extends MultipartConformance:

  private val Copier = AccountId.hashOf("COPIER")
  private val Elsewhere = AccountId.hashOf("OTHER")

  /** An object to copy: `key` of `bucket` is made of `parts`, uploaded as a multipart object or, one part, put. */
  protected final case class Kind(name: String, multipart: Boolean, parts: () => Seq[Array[Byte]],
    checksum: Option[ChecksumAlgorithm], checksumType: Option[ChecksumType] = None)

  protected val kinds: Seq[Kind] =
    import ChecksumAlgorithm.{CRC32, SHA256}
    def put(name: String, size: Int, checksum: Option[ChecksumAlgorithm]) =
      Kind(name, false, () => Seq(varied(size, 1)), checksum)
    def onePart(name: String, size: Int) =
      Kind(name, true, () => Seq(varied(size, 2)), Some(CRC32), Some(ChecksumType.FullObject))
    Seq(
      put("an empty object", 0, Some(CRC32)),
      put("a 3-byte object", 3, None),
      put("a 1 MiB object", 1 << 20, Some(SHA256)),
      put("a 16 MiB object", 16 << 20, Some(CRC32)),
      onePart("a multipart object of one 3-byte part", 3),
      onePart("a multipart object of one 1 MiB part", 1 << 20),
      onePart("a multipart object of one 9 MiB part", 9 << 20),
      Kind("a multipart object of three parts", true, () => Seq(varied(5 << 20, 3), varied(5 << 20, 4), bytes("end")),
        Some(SHA256), Some(ChecksumType.Composite)))

  private val Original = ObjectMetadata(contentType = Some("text/plain"), cacheControl = Some("no-cache"),
    user = Vector("a" -> "1", "b" -> "2"))
  private val Replacement = ObjectMetadata(contentType = Some("image/png"), user = Vector("c" -> "3"))

  /** `size` bytes that differ from one position to the next, so that bytes out of place show. */
  protected def varied(size: Int, seed: Int): Array[Byte] = Array.tabulate(size)(i => (i * 31 + (i >> 12) + seed).toByte)

  protected def make(kind: Kind, bucket: String, key: String): Future[ObjectInfo] =
    val parts = kind.parts()
    if !kind.multipart then putBytes(bucket, key, parts.head, Original, checksum = kind.checksum)
    else
      for
        u <- upload(bucket, key, kind.checksum, kind.checksumType, Original, ObjectOwner)
        sent <- oneAfterAnother(parts.zipWithIndex)((p, i) => part(bucket, key, u.uploadId, i + 1, p, kind.checksum))
        // The core sends the checksums the parts were uploaded with.
        done <- backend.completeMultipartUpload(CompleteUploadRequest(Always, bucket, key, u.uploadId,
          sent.map(p => CompletedPart(p.partNumber, p.etag, p.checksum.map(_.base64)))))
      yield done

  private def copying(from: (String, String), to: (String, String), metadata: Option[ObjectMetadata] = None,
    owner: AccountId = Copier, selectSource: ObjectInfo => Either[S3Error, Unit] = _ => Right(()),
    precondition: Option[WritePrecondition] = None): Future[ObjectInfo] =
    backend.copyObject(CopyObjectRequest(Always, Always, to._1, to._2, CopySource(from._1, from._2), owner, metadata,
      selectSource, precondition))

  /** Puts objects in `scratch` until one is later than `time`, by the backend's own clock. */
  private def later(scratch: String, time: Instant): Future[Unit] =
    putBytes(scratch, "clock", bytes("t")).flatMap: info =>
      if info.lastModified.isAfter(time) then Future.unit else later(scratch, time)

  private def head(at: (String, String)): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(Always, at._1, at._2))

  private def gone(at: (String, String)): Future[Assertion] =
    failure[S3Error.NoSuchKey](head(at)).map(_ => succeed)

  private def delete(at: (String, String)): Future[DeleteResult] =
    backend.deleteObject(DeleteObjectRequest(Always, at._1, at._2))

  /** The object `at` reads as `info` and `kind`'s bytes: whole, over a range in its middle, and part by part. */
  private def holds(at: (String, String), info: ObjectInfo, kind: Kind): Future[Assertion] =
    val parts = kind.parts()
    val all = Array.concat(parts*)
    def read(range: Option[ByteRange] = None, partNumber: Option[Int] = None): Future[(ObjectData, Array[Byte])] =
      backend.getObject(GetObjectRequest(Always, at._1, at._2, _ => Right(range), partNumber = partNumber))
        .flatMap(data => bodyOf(data).map(data -> _))
    def whole: Future[Assertion] =
      for
        headed <- head(at)
        listed <- backend.listObjects(ListObjectsRequest(Always, at._1, prefix = at._2))
        (data, got) <- read()
      yield
        assert(headed == info && data.info == info)
        assert(listed.objects.find(_.key == at._2)
          .exists(o => o.etag == info.etag && o.size == info.size && o.lastModified == info.lastModified))
        assert(got.sameElements(all), s"${got.length} bytes read, ${all.length} expected")
    def middle: Future[Assertion] =
      if all.length < 3 then Future.successful(succeed)
      else
        val range = ByteRange(all.length / 2 - 1, all.length / 2 + 1)
        read(range = Some(range)).map: (data, got) =>
          assert(data.range.contains(range))
          assert(got.sameElements(all.slice(range.first.toInt, range.last.toInt + 1)))
    def byPart: Future[Assertion] =
      if !kind.multipart then
        if all.isEmpty then Future.successful(succeed)
        else
          for
            (data, got) <- read(partNumber = Some(1))
            _ <- failure[S3Error.InvalidPart](read(partNumber = Some(2)))
          yield assert(data.range.isEmpty && got.sameElements(all))
      else
        val starts = parts.scanLeft(0L)(_ + _.length)
        for
          _ <- oneAfterAnother(parts.indices): i =>
            read(partNumber = Some(i + 1)).map: (data, got) =>
              assert(data.info == info)
              assert(data.range.contains(ByteRange(starts(i), starts(i + 1) - 1)))
              assert(got.sameElements(parts(i)), s"part ${i + 1}")
              assert(data.partChecksum == kind.checksum.map: alg =>
                Checksum(alg, alg.encode(digestsOf(parts(i), Some(alg)).checksum.get._2)))
          _ <- failure[S3Error.InvalidPart](read(partNumber = Some(parts.size + 1)))
        yield succeed
    for
      _ <- whole
      _ <- middle
      _ <- byPart
    yield succeed

  for kind <- kinds do

    conformance(s"a copy of ${kind.name} keeps its content, ETag, checksum and parts, within a bucket and across two"):
      for
        a <- newBucket()
        b <- newBucket()
        scratch <- newBucket()
        source <- make(kind, a, "src")
        _ <- later(scratch, source.lastModified)
        near <- copying(a -> "src", a -> "dir/copy")
        far <- copying(a -> "src", b -> "src", metadata = Some(Replacement), owner = Elsewhere)
        bare <- copying(a -> "src", b -> "bare", metadata = Some(ObjectMetadata()))
        across <- copying(a -> "src", b -> "across")
        _ <- holds(b -> "across", across, kind)
        _ <- holds(a -> "dir/copy", near, kind)
        _ <- holds(b -> "src", far, kind)
        _ <- holds(b -> "bare", bare, kind)
        _ <- holds(a -> "src", source, kind)
      yield
        assert(source.checksum.map(_.algorithm) == kind.checksum)
        assert(source.partsCount == Option.when(kind.multipart)(kind.parts().size))
        assert(near == source.copy(key = "dir/copy", owner = Copier, lastModified = near.lastModified))
        assert(across == source.copy(key = "across", owner = Copier, lastModified = across.lastModified))
        assert(far == source.copy(owner = Elsewhere, metadata = Replacement, lastModified = far.lastModified))
        assert(bare.metadata == ObjectMetadata())
        assert(near.lastModified.isAfter(source.lastModified), near.lastModified)
        assert(near.lastModified.getNano % 1000000 == 0, near.lastModified)

    conformance(s"copies of ${kind.name} outlive the source, and the source outlives its copies"):
      for
        a <- newBucket()
        b <- newBucket()
        source <- make(kind, a, "src")
        // The source is deleted first.
        near <- copying(a -> "src", a -> "near")
        far <- copying(a -> "src", b -> "far")
        _ <- delete(a -> "src")
        _ <- settle()
        _ <- gone(a -> "src")
        _ <- holds(a -> "near", near, kind)
        _ <- holds(b -> "far", far, kind)
        // A copy of a copy, after its own source is overwritten.
        again <- copying(b -> "far", b -> "again")
        _ <- putBytes(b, "far", bytes("new"))
        _ <- settle()
        far2 <- content(b, "far")
        _ <- holds(b -> "again", again, kind)
        // The copies are deleted first.
        _ <- delete(a -> "near")
        _ <- delete(b -> "again")
        _ <- settle()
        kept <- copying(b -> "far", a -> "kept")
        _ <- delete(a -> "kept")
        survivor <- make(kind, a, "src")
        copy <- copying(a -> "src", b -> "copy")
        _ <- delete(b -> "copy")
        _ <- settle()
        _ <- gone(b -> "copy")
        _ <- holds(a -> "src", survivor, kind)
        overwritten <- copying(a -> "src", b -> "copy")
        _ <- putBytes(b, "copy", bytes("over"))
        _ <- settle()
        _ <- holds(a -> "src", survivor, kind)
      yield
        assert(near == source.copy(key = "near", owner = Copier, lastModified = near.lastModified))
        assert(far == source.copy(key = "far", owner = Copier, lastModified = far.lastModified))
        assert(again == far.copy(key = "again", lastModified = again.lastModified))
        assert(far2 == "new" && overwritten.etag == source.etag)

    conformance(s"${kind.name} copied onto itself takes the new metadata and keeps its content"):
      for
        a <- newBucket()
        scratch <- newBucket()
        source <- make(kind, a, "k")
        other <- copying(a -> "k", a -> "other")
        _ <- later(scratch, source.lastModified)
        first <- copying(a -> "k", a -> "k", metadata = Some(Replacement))
        _ <- settle()
        _ <- holds(a -> "k", first, kind)
        second <- copying(a -> "k", a -> "k", metadata = Some(Original), precondition =
          Some(WritePrecondition.IfMatch(source.etag)))
        _ <- failure[S3Error.PreconditionFailed](copying(a -> "k", a -> "k", metadata = Some(Replacement),
          precondition = Some(WritePrecondition.IfNoneMatch)))
        _ <- settle()
        _ <- holds(a -> "k", second, kind)
        _ <- delete(a -> "k")
        _ <- settle()
        _ <- gone(a -> "k")
        _ <- holds(a -> "other", other, kind)
      yield
        assert(first == source.copy(owner = Copier, metadata = Replacement, lastModified = first.lastModified))
        assert(first.lastModified.isAfter(source.lastModified), first.lastModified)
        assert(second == source.copy(owner = Copier, lastModified = second.lastModified))

    conformance(s"a copy of ${kind.name} obeys selectSource and the precondition on its target"):
      val refusal = S3Error.PreconditionFailed("x-amz-copy-source-if-match")
      for
        a <- newBucket()
        source <- make(kind, a, "src")
        old <- putBytes(a, "dst", bytes("old"))
        seen = scala.collection.mutable.ArrayBuffer.empty[ObjectInfo]
        refused <- failure[S3Error.PreconditionFailed](copying(a -> "src", a -> "dst",
          selectSource = info => { seen += info; Left(refusal) }))
        _ <- failure[S3Error.PreconditionFailed](copying(a -> "src", a -> "new", selectSource = _ => Left(refusal)))
        _ <- gone(a -> "new")
        _ <- failure[S3Error.PreconditionFailed](copying(a -> "src", a -> "dst",
          precondition = Some(WritePrecondition.IfNoneMatch)))
        _ <- failure[S3Error.PreconditionFailed](copying(a -> "src", a -> "dst",
          precondition = Some(WritePrecondition.IfMatch("0" * 32))))
        _ <- oneAfterAnother(Seq("*", source.etag)): etag =>
          failure[S3Error.NoSuchKey](copying(a -> "src", a -> "new",
            precondition = Some(WritePrecondition.IfMatch(etag))))
        _ <- gone(a -> "new")
        unchanged <- head(a -> "dst")
        text <- content(a, "dst")
        matched <- copying(a -> "src", a -> "dst", precondition = Some(WritePrecondition.IfMatch(old.etag)))
        _ <- settle()
        _ <- holds(a -> "dst", matched, kind)
        any <- copying(a -> "src", a -> "dst", precondition = Some(WritePrecondition.IfMatch("*")))
        _ <- settle()
        _ <- holds(a -> "dst", any, kind)
        made <- copying(a -> "src", a -> "new", precondition = Some(WritePrecondition.IfNoneMatch))
        _ <- holds(a -> "new", made, kind)
        _ <- settle()
        _ <- holds(a -> "src", source, kind)
      yield
        assert(refused == refusal)
        assert(seen.nonEmpty && seen.forall(_ == source))
        assert(unchanged == old && text == "old")

  /** Copies to `to`, at once and under `precondition`, each of the objects `from` of `bucket`, given with their
    * bytes: exactly one succeeds, the others fail `PreconditionFailed`, and `to` holds the winner's bytes.
    */
  private def oneCopyWins(bucket: String, from: Seq[(String, Array[Byte])], to: String,
    precondition: WritePrecondition): Future[Assertion] =
    val started = from.map: (source, _) =>
      copying(bucket -> source, bucket -> to, precondition = Some(precondition)).transform(Success(_))
    for
      outcomes <- Future.sequence(started)
      _ <- settle()
      stored <- readObject(bucket, to)
      headed <- head(bucket -> to)
    yield
      // By index, and the bytes judged apart, so that a failure does not print megabytes.
      val winners = outcomes.zipWithIndex.collect { case (Success(info), i) => i -> info }
      val refused = outcomes.count:
        case Failure(_: S3Error.PreconditionFailed) => true
        case _ => false
      assert(winners.size == 1 && refused == from.size - 1, outcomes)
      val (winner, info) = winners.head
      assert(headed == info)
      val holdsWinner = stored.sameElements(from(winner)._2)
      assert(holdsWinner, "the target does not hold the winner's bytes")

  /** Eight objects of `size` bytes in `bucket`, each of its own letter. */
  private def sources(bucket: String, size: Int): Future[Seq[(String, Array[Byte])]] =
    oneAfterAnother(1 to 8): n =>
      val data = Array.fill[Byte](size)(('a' + n).toByte)
      putBytes(bucket, s"src$n", data).map(_ => s"src$n" -> data)

  conformance("of 8 concurrent If-None-Match: * copies onto one key exactly one succeeds"):
    for
      a <- newBucket()
      from <- sources(a, 3)
      result <- oneCopyWins(a, from, "dst", WritePrecondition.IfNoneMatch)
    yield result

  conformance("of 8 concurrent If-Match copies on one ETag exactly one succeeds"):
    for
      a <- newBucket()
      from <- sources(a, (8 << 20) + 1)
      old <- putBytes(a, "dst", bytes("old"))
      result <- oneCopyWins(a, from, "dst", WritePrecondition.IfMatch(old.etag))
    yield result

  conformance("a copy of a multipart object outlives its source's bucket"):
    val kind = kinds.last
    for
      a <- newBucket()
      b <- newBucket()
      source <- make(kind, a, "src")
      copy <- copying(a -> "src", b -> "copy")
      _ <- delete(a -> "src")
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, a))
      _ <- settle()
      _ <- failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, a)))
      _ <- holds(b -> "copy", copy, kind)
    yield assert(copy == source.copy(key = "copy", owner = Copier, lastModified = copy.lastModified))

  conformance("a copy over a multipart object takes nothing of it"):
    val data = varied(3, 9)
    val plain = Kind("a plain object", false, () => Seq(data), None)
    for
      a <- newBucket()
      target <- make(kinds.last, a, "dst")
      source <- make(plain, a, "src")
      copy <- copying(a -> "src", a -> "dst")
      _ <- settle()
      _ <- holds(a -> "dst", copy, plain)
    yield
      assert(target.checksum.isDefined && target.partsCount.contains(3))
      assert(source.checksum.isEmpty && source.partsCount.isEmpty)
      assert(copy == source.copy(key = "dst", owner = Copier, lastModified = copy.lastModified))

  conformance("copyObject of a missing source bucket or key is NoSuchBucket or NoSuchKey and writes nothing"):
    val missing = uniqueBucket()
    for
      a <- newBucket()
      old <- putBytes(a, "dst", bytes("old"))
      noBucket <- failure[S3Error.NoSuchBucket](copying(missing -> "k", a -> "dst"))
      noKey <- failure[S3Error.NoSuchKey](copying(a -> "absent", a -> "dst"))
      _ <- failure[S3Error.NoSuchKey](copying(a -> "absent", a -> "new"))
      _ <- failure[S3Error.NoSuchKey](copying(a -> "absent", a -> "absent", metadata = Some(Replacement)))
      _ <- gone(a -> "new")
      _ <- gone(a -> "absent")
      kept <- head(a -> "dst")
    yield assert(noBucket.bucket == missing && noKey.key == "absent" && kept == old)

  conformance("copyObject into a missing bucket is NoSuchBucket"):
    val missing = uniqueBucket()
    for
      a <- newBucket()
      _ <- oneAfterAnother(Seq(3, 1 << 20, 9 << 20)): size =>
        for
          _ <- putBytes(a, "src", varied(size, 1))
          e <- failure[S3Error.NoSuchBucket](copying(a -> "src", missing -> "dst"))
          _ <- failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, missing)))
        yield assert(e.bucket == missing)
    yield succeed

  conformance("copyObject onto a target that was just deleted makes it anew"):
    for
      a <- newBucket()
      source <- putBytes(a, "src", bytes("new"))
      old <- putBytes(a, "dst", bytes("old"))
      _ <- delete(a -> "dst")
      _ <- failure[S3Error.NoSuchKey](copying(a -> "src", a -> "dst",
        precondition = Some(WritePrecondition.IfMatch(old.etag))))
      made <- copying(a -> "src", a -> "dst", precondition = Some(WritePrecondition.IfNoneMatch))
      _ <- delete(a -> "dst")
      again <- copying(a -> "src", a -> "dst")
      _ <- settle()
      text <- content(a, "dst")
      kept <- content(a, "src")
    yield assert(made.etag == source.etag && again.etag == source.etag && text == "new" && kept == "new")

  conformance("copyObject over another copy of the same object leaves every other copy intact"):
    val data = varied(9 << 20, 5)
    for
      a <- newBucket()
      source <- putBytes(a, "src", data, Original)
      _ <- copying(a -> "src", a -> "one")
      _ <- copying(a -> "src", a -> "two")
      _ <- copying(a -> "one", a -> "two")
      _ <- copying(a -> "src", a -> "one")
      _ <- settle()
      // Over its own source.
      back <- copying(a -> "two", a -> "src")
      _ <- delete(a -> "two")
      _ <- delete(a -> "src")
      _ <- settle()
      one <- readObject(a, "one")
      headed <- head(a -> "one")
    yield
      assert(back.etag == source.etag)
      assert(headed.etag == source.etag && one.sameElements(data))

  conformance("copies of one source made at once all succeed"):
    val data = varied(9 << 20, 6)
    for
      a <- newBucket()
      source <- putBytes(a, "src", data)
      made <- Future.sequence((1 to 4).map(i => copying(a -> "src", a -> s"copy$i")))
      _ <- delete(a -> "src")
      _ <- settle()
      _ <- oneAfterAnother(1 to 4): i =>
        readObject(a, s"copy$i").map(got => assert(got.sameElements(data)))
    yield assert(made.map(_.etag) == Vector.fill(4)(source.etag))

  for (name, size) <- Seq("a small" -> 3, "a one-segment" -> (1 << 20), "a large" -> (9 << 20)) do
    conformance(s"the copy of $name source being overwritten is the one selectSource last saw"):
      val (before, after) = (varied(size, 7), varied(size, 8))
      @volatile var seen: Option[ObjectInfo] = None
      @volatile var overwrite: Option[Future[ObjectInfo]] = None
      for
        a <- newBucket()
        old <- putBytes(a, "src", before, Original)
        // Started once the copy has read its source, and not awaited there, so that it lands during the copy.
        copy <- copying(a -> "src", a -> "dst", selectSource = info =>
          seen = Some(info)
          if overwrite.isEmpty then overwrite = Some(putBytes(a, "src", after, Replacement))
          Right(()))
        replaced <- overwrite.get
        _ <- settle()
        got <- readObject(a, "dst")
      yield
        val source = seen.get
        assert(source == old || source == replaced)
        assert(copy == source.copy(key = "dst", owner = Copier, lastModified = copy.lastModified))
        assert(got.sameElements(if source.etag == old.etag then before else after))
