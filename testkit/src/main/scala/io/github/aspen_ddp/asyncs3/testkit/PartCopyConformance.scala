package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import org.scalatest.Assertion
import scala.concurrent.Future

/** `uploadPartCopy`, on top of every other area's operations: from each kind of source that `CopyConformance` copies */
trait PartCopyConformance extends CopyConformance:

  private def copyPart(from: (String, String), to: UploadInfo, bucket: String, n: Int = 1,
    range: Option[ByteRange] = None): Future[PartInfo] =
    backend.uploadPartCopy(UploadPartCopyRequest(Always, Always, bucket, to.key, to.uploadId, n,
      CopySource(from._1, from._2), _ => Right(range)))

  private def partsOf(bucket: String, u: UploadInfo): Future[Vector[PartInfo]] =
    backend.listParts(ListPartsRequest(Always, bucket, u.key, u.uploadId)).map(_.parts)

  /** `part` is part `n`, holds `bytes`, and has the checksum of `algorithm` */
  private def isPart(part: PartInfo, n: Int, bytes: Array[Byte],
    algorithm: ChecksumAlgorithm = ChecksumAlgorithm.CRC64NVME): Assertion =
    val digests = digestsOf(bytes, Some(algorithm))
    assert(part.partNumber == n && part.size == bytes.length && part.etag == digests.md5Hex)
    assert(part.checksum.contains(Checksum(algorithm, digests.checksumBase64.get)))

  for kind <- kinds do

    conformance(s"a part copied from ${kind.name} holds its bytes, and outlives it"):
      val all = Array.concat(kind.parts()*)
      for
        a <- newBucket()
        b <- newBucket()
        _ <- make(kind, a, "src")
        u <- upload(b, "dst")
        copied <- copyPart(a -> "src", u, b)
        listed <- partsOf(b, u)
        _ <- backend.deleteObject(DeleteObjectRequest(Always, a, "src"))
        _ <- settle()
        info <- completeUpload(b, "dst", u.uploadId, copied)
        _ <- settle()
        read <- readObject(b, "dst")
      yield
        isPart(copied, 1, all)
        assert(listed == Vector(copied))
        assert(info.size == all.length && read.sameElements(all))

  for kind <- kinds.filter(_.parts().map(_.length).sum > (8 << 20) + 1) do

    conformance(s"ranges of ${kind.name} are copied exactly"):
      val all = Array.concat(kind.parts()*)
      val size = all.length.toLong
      val ranges = Seq(ByteRange(0, 0), ByteRange(size - 1, size - 1), ByteRange((8 << 20) - 1, 8 << 20),
        ByteRange((5 << 20) - 1, 5 << 20), ByteRange(1, size - 2), ByteRange(0, size - 1))
      for
        a <- newBucket()
        _ <- make(kind, a, "src")
        u <- upload(a, "dst")
        _ <- oneAfterAnother(ranges.zipWithIndex): (range, i) =>
          copyPart(a -> "src", u, a, i + 1, Some(range)).map: copied =>
            isPart(copied, i + 1, all.slice(range.first.toInt, range.last.toInt + 1))
      yield succeed

  conformance("a part copied from the object its upload replaces"):
    val (old, tail) = (varied(6 << 20, 1), bytes("tail"))
    for
      a <- newBucket()
      _ <- putBytes(a, "k", old)
      u <- upload(a, "k")
      copied <- copyPart(a -> "k", u, a)
      sent <- part(a, "k", u.uploadId, 2, tail)
      _ <- completeUpload(a, "k", u.uploadId, copied, sent)
      _ <- settle()
      read <- readObject(a, "k")
    yield assert(read.sameElements(old ++ tail))

  conformance("a copied part has the checksum of its upload's algorithm"):
    val data = varied(9 << 20, 2)
    for
      a <- newBucket()
      _ <- putBytes(a, "src", data, checksum = Some(ChecksumAlgorithm.CRC32))
      _ <- putBytes(a, "small", bytes("small"))
      u <- upload(a, "dst", Some(ChecksumAlgorithm.SHA256))
      copied <- copyPart(a -> "src", u, a)
      small <- copyPart(a -> "small", u, a, 2)
      done <- backend.completeMultipartUpload(CompleteUploadRequest(Always, a, "dst", u.uploadId,
        Vector(copied, small).map(p => CompletedPart(p.partNumber, p.etag, p.checksum.map(_.base64)))))
    yield
      isPart(copied, 1, data, ChecksumAlgorithm.SHA256)
      isPart(small, 2, bytes("small"), ChecksumAlgorithm.SHA256)
      assert(done.checksum.exists(_.algorithm == ChecksumAlgorithm.SHA256))

  conformance("a copied part replaces the part of its number, and a failed copy leaves it"):
    for
      a <- newBucket()
      _ <- putBytes(a, "src", bytes("copied"))
      u <- upload(a, "dst")
      sent <- part(a, "dst", u.uploadId, 1, bytes("sent"))
      _ <- failure[S3Error.NoSuchKey](copyPart(a -> "absent", u, a))
      _ <- failure[S3Error.InvalidRange](copyPart(a -> "src", u, a, range = Some(ByteRange(0, 6))))
      kept <- partsOf(a, u)
      copied <- copyPart(a -> "src", u, a)
      replaced <- partsOf(a, u)
    yield assert(kept == Vector(sent) && replaced == Vector(copied) && copied.etag != sent.etag)

  conformance("uploadPartCopy refused stores no part: a missing upload or source, select, a range too long"):
    val refusal = S3Error.PreconditionFailed("x-amz-copy-source-if-match")
    val missing = uniqueBucket()
    for
      a <- newBucket()
      source <- putBytes(a, "src", bytes("source"))
      _ <- putBytes(a, "empty", Array.emptyByteArray)
      u <- upload(a, "dst")
      noBucket <- failure[S3Error.NoSuchBucket](copyPart(missing -> "src", u, a))
      noKey <- failure[S3Error.NoSuchKey](copyPart(a -> "absent", u, a))
      _ <- failure[S3Error.NoSuchUpload](copyPart(a -> "src", u.copy(uploadId = "none"), a))
      _ <- failure[S3Error.NoSuchUpload](copyPart(a -> "src", u.copy(key = "other"), a))
      _ <- failure[S3Error.NoSuchUpload](copyPart(a -> "absent", u.copy(uploadId = "none"), a))
      seen = scala.collection.mutable.ArrayBuffer.empty[ObjectInfo]
      refused <- failure[S3Error.PreconditionFailed](backend.uploadPartCopy(UploadPartCopyRequest(Always, Always, a,
        "dst", u.uploadId, 1, CopySource(a, "src"), info => { seen += info; Left(refusal) })))
      _ <- failure[S3Error.InvalidRange](copyPart(a -> "src", u, a, range = Some(ByteRange(5, 6))))
      _ <- failure[S3Error.InvalidRange](copyPart(a -> "empty", u, a, range = Some(ByteRange(0, 0))))
      stored <- partsOf(a, u)
    yield
      assert(noBucket.bucket == missing && noKey.key == "absent" && refused == refusal)
      assert(seen.nonEmpty && seen.forall(_ == source))
      assert(stored.isEmpty)
