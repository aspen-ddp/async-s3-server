package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.Assertion
import scala.concurrent.Future

/** `listObjectParts`: the parts an object was made of, numbered by their places in it, with the info of the object
  * they are of.
  */
trait AttributesConformance extends MultipartConformance:

  private val Sha = Some(ChecksumAlgorithm.SHA256)

  private def listing(bucket: String, key: String, afterPart: Int = 0, maxParts: Int = 1000,
    select: ObjectInfo => Either[S3Error, Unit] = _ => Right(()), authorize: Authorize = Always)
    : Future[ListObjectPartsResult] =
    backend.listObjectParts(ListObjectPartsRequest(authorize, bucket, key, select, afterPart, maxParts))

  /** Uploads `key` in `parts`, each of its number, with SHA256 checksums if `summed`; the parts it must then list. */
  private def uploaded(bucket: String, key: String, summed: Boolean, parts: (Int, Array[Byte])*)
    : Future[Vector[ObjectPart]] =
    val algorithm = if summed then Sha else None
    for
      begun <- upload(bucket, key, algorithm)
      sent <- oneAfterAnother(parts)((n, data) => part(bucket, key, begun.uploadId, n, data, algorithm))
      _ <- completeUpload(bucket, key, begun.uploadId, sent*)
    yield
      assert(sent.forall(_.checksum.isDefined == summed))
      sent.zipWithIndex.map((p, i) => ObjectPart(i + 1, p.size, p.checksum))

  private def threeParts(bucket: String, key: String): Future[Vector[ObjectPart]] =
    uploaded(bucket, key, summed = true, 1 -> mib(5, 1), 3 -> mib(5, 2), 7 -> bytes("end"))

  /** Asserts that `key` lists `parts`, and that `select` saw the info answered, which is the object's. */
  private def lists(bucket: String, key: String, parts: Vector[ObjectPart]): Future[Assertion] =
    @volatile var seen = Option.empty[ObjectInfo]
    for
      info <- backend.headObject(HeadObjectRequest(Always, bucket, key))
      listed <- listing(bucket, key, select = info =>
        seen = Some(info)
        Right(()))
    yield
      assert(listed == ListObjectPartsResult(info, parts, truncated = false), key)
      assert(seen.contains(info), key)

  conformance("listObjectParts lists the parts of a multipart object and of its copy, numbered by their places"):
    for
      bucket <- newBucket()
      parts <- threeParts(bucket, "source")
      _ <- lists(bucket, "source", parts)
      _ <- backend.copyObject(CopyObjectRequest(Always, Always, bucket, "copy", CopySource(bucket, "source"),
        ObjectOwner))
      _ <- lists(bucket, "copy", parts)
      _ <- backend.deleteObject(DeleteObjectRequest(Always, bucket, "source"))
      _ <- settle()
      _ <- lists(bucket, "copy", parts)
    yield succeed

  conformance("listObjectParts lists an upload of one part, and nothing of an object put whole"):
    for
      bucket <- newBucket()
      _ <- oneAfterAnother(Seq(true, false)): summed =>
        for
          small <- uploaded(bucket, "small", summed, 4 -> bytes("one"))
          _ <- lists(bucket, "small", small)
          large <- uploaded(bucket, "large", summed, 1 -> mib(6, 1))
          _ <- lists(bucket, "large", large)
        yield ()
      _ <- putBytes(bucket, "put", bytes("body"), checksum = Sha)
      _ <- lists(bucket, "put", Vector.empty)
      page <- listing(bucket, "put", maxParts = 0)
    yield assert(page.parts.isEmpty && !page.truncated)

  conformance("listObjectParts lists the parts of the object that is there now"):
    for
      bucket <- newBucket()
      _ <- threeParts(bucket, "k")
      _ <- putBytes(bucket, "k", bytes("put"))
      _ <- lists(bucket, "k", Vector.empty)
      parts <- uploaded(bucket, "k", summed = true, 1 -> mib(5, 3), 2 -> bytes("other end"))
      _ <- lists(bucket, "k", parts)
    yield succeed

  conformance("listObjectParts pages with afterPart and maxParts"):
    for
      bucket <- newBucket()
      parts <- threeParts(bucket, "k")
      _ <- oneAfterAnother(for after <- 0 to 4; max <- 0 to 4 yield (after, max)): (after, max) =>
        listing(bucket, "k", after, max).map: page =>
          val following = parts.drop(after)
          assert(page.parts == following.take(max), s"$max after $after")
          assert(page.truncated == (max > 0 && following.size > max), s"$max after $after")
          assert(page.info.partsCount.contains(3), s"$max after $after")
    yield succeed

  conformance("a listObjectParts that select refuses fails with its error"):
    for
      bucket <- newBucket()
      _ <- uploaded(bucket, "uploaded", summed = true, 1 -> bytes("one"))
      _ <- putBytes(bucket, "put", bytes("body"))
      // The default page, an empty one and one past the last part: `select` is called for each
      pages = Seq((0, 1000), (0, 0), (2, 1000))
      _ <- oneAfterAnother(for key <- Seq("uploaded", "put"); page <- pages yield (key, page)):
        case (key, (after, max)) =>
          failure[S3Error.PreconditionFailed](
            listing(bucket, key, after, max, select = _ => Left(S3Error.PreconditionFailed("If-Match"))))
    yield succeed

  conformance("listObjectParts is checked before it reads anything, and of a missing object or bucket fails"):
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    val selected = AtomicInteger()
    def select(info: ObjectInfo): Either[S3Error, Unit] =
      selected.incrementAndGet()
      Right(())
    val missing = uniqueBucket()
    for
      bucket <- newBucket()
      _ <- uploaded(bucket, "k", summed = true, 1 -> bytes("one"))
      _ <- failure[S3Error.AccessDenied](listing(bucket, "k", select = select, authorize = refuse))
      _ <- failure[S3Error.AccessDenied](listing(bucket, "none", select = select, authorize = refuse))
      _ <- failure[S3Error.NoSuchKey](listing(bucket, "none", select = select))
      _ <- failure[S3Error.NoSuchBucket](listing(missing, "k", select = select))
    yield assert(selected.get == 0)
