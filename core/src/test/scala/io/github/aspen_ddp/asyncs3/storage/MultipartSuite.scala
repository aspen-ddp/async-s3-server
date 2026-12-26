package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Instant
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite

class MultipartSuite extends AnyFunSuite:
  import ChecksumAlgorithm.*
  import Multipart.*

  private val MiB = 1L << 20

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)
  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString
  private def md5Hex(s: String): String = hex(md5(s.getBytes(UTF_8)))
  private def b64(bytes: Array[Byte]): String = Base64.getEncoder.encodeToString(bytes)

  private def digest(alg: ChecksumAlgorithm, bytes: Array[Byte]): Array[Byte] =
    val d = alg.newDigest()
    d.update(ByteBuffer.wrap(bytes))
    d.result()

  private val upload = UploadInfo("k", "u", Instant.EPOCH, AccountId.hashOf("o"))

  /** A part whose ETag is the MD5 of its number, of the given size, without real bytes. */
  private def part(n: Int, size: Long, checksum: Option[Checksum] = None): PartInfo =
    PartInfo(n, md5Hex(n.toString), size, Instant.EPOCH, checksum)

  /** A part made of real bytes, with a checksum of `alg`. */
  private def realPart(n: Int, bytes: Array[Byte], alg: ChecksumAlgorithm): PartInfo =
    PartInfo(n, hex(md5(bytes)), bytes.length.toLong, Instant.EPOCH, Some(Checksum(alg, b64(digest(alg, bytes)))))

  private def stored(parts: PartInfo*): Map[Int, PartInfo] = parts.map(p => p.partNumber -> p).toMap

  private def request(parts: PartInfo*): CompleteUploadRequest =
    CompleteUploadRequest(Always, "b", "k", "u", parts.map(p => CompletedPart(p.partNumber, p.etag)).toVector)

  private def failure[E <: S3Error](r: Either[S3Error, Completion])(using ct: scala.reflect.ClassTag[E]): E =
    r match
      case Left(ct(e)) => e
      case other => fail(s"expected ${ct.runtimeClass.getSimpleName}, got $other")

  test("etag is the MD5 of the parts' MD5s, with the part count"):
    val a = md5("a".getBytes(UTF_8))
    val b = md5("b".getBytes(UTF_8))
    assert(etag(Seq(hex(a), hex(b))).contains(hex(md5(a ++ b)) + "-2"))
    assert(etag(Seq("xyz")).isEmpty)

  test("complete joins the listed parts in order"):
    val (p1, p2, p3) = (part(1, 5 * MiB), part(2, 5 * MiB), part(3, 1))
    val c = complete(upload, stored(p1, p2, p3), request(p1, p2, p3)).toOption.get
    assert(c.parts == Vector(p1, p2, p3))
    assert(c.size == 10 * MiB + 1)
    assert(etag(Seq(p1.etag, p2.etag, p3.etag)).contains(c.etag))
    assert(c.checksum.isEmpty)

  test("parts out of order are InvalidPartOrder"):
    val (p1, p2) = (part(1, 5 * MiB), part(2, 5 * MiB))
    failure[S3Error.InvalidPartOrder](complete(upload, stored(p1, p2), request(p2, p1)))
    failure[S3Error.InvalidPartOrder](complete(upload, stored(p1, p2), request(p1, p2, p1)))

  test("a part number given again in a row keeps its last entry"):
    val (p1, p2) = (part(1, 5 * MiB), part(2, 3))
    val stale = p1.copy(etag = "f" * 32)
    val c = complete(upload, stored(p1, p2), request(stale, p1, p2)).toOption.get
    assert(c.parts == Vector(p1, p2) && c.etag == etag(Seq(p1.etag, p2.etag)).get)
    failure[S3Error.InvalidPart](complete(upload, stored(p1, p2), request(p1, stale, p2)))

  test("a part not uploaded, or with another ETag, is InvalidPart"):
    val p1 = part(1, 5 * MiB)
    failure[S3Error.InvalidPart](complete(upload, stored(p1), request(p1, part(4, 1))))
    failure[S3Error.InvalidPart](complete(upload, stored(p1), request(p1.copy(etag = "f" * 32))))

  test("a part checksum that differs from the stored one is InvalidPart"):
    val p1 = realPart(1, "abc".getBytes(UTF_8), CRC32)
    val r = CompleteUploadRequest(Always, "b", "k", "u", Vector(CompletedPart(1, p1.etag, Some("AAAAAA=="))))
    failure[S3Error.InvalidPart](complete(upload, stored(p1), r))
    val same = CompleteUploadRequest(Always, "b", "k", "u",
      Vector(CompletedPart(1, p1.etag, p1.checksum.map(_.base64))))
    assert(complete(upload, stored(p1), same).isRight)

  test("every part but the last must be at least 5 MiB"):
    val (p1, p2) = (part(1, 5 * MiB - 1), part(2, 1))
    val e = failure[S3Error.EntityTooSmall](complete(upload, stored(p1, p2), request(p1, p2)))
    assert(e.proposedSize == 5 * MiB - 1 && e.minSizeAllowed == 5242880L)
    assert(complete(upload, stored(p2), request(p2)).isRight)

  test("a subset of the parts may be completed"):
    val (p1, p2, p3) = (part(1, 5 * MiB), part(2, 5 * MiB), part(3, 7))
    val c = complete(upload, stored(p1, p2, p3), request(p1, p3)).toOption.get
    assert(c.parts == Vector(p1, p3) && c.size == 5 * MiB + 7)

  test("objectSize must equal the total"):
    val (p1, p2) = (part(1, 5 * MiB), part(2, 3))
    val total = 5 * MiB + 3
    failure[S3Error.InvalidRequest](complete(upload, stored(p1, p2), request(p1, p2).copy(objectSize = Some(total + 1))))
    assert(complete(upload, stored(p1, p2), request(p1, p2).copy(objectSize = Some(total))).isRight)

  private val bigA = Array.fill[Byte]((5 * MiB).toInt)(1)
  private val smallB = "tail".getBytes(UTF_8)

  test("a composite checksum digests the parts' digests"):
    val up = upload.copy(checksumAlgorithm = Some(SHA256), checksumType = Some(ChecksumType.Composite))
    val (p1, p2) = (realPart(1, bigA, SHA256), realPart(2, smallB, SHA256))
    val c = complete(up, stored(p1, p2), request(p1, p2)).toOption.get
    val expected = b64(digest(SHA256, digest(SHA256, bigA) ++ digest(SHA256, smallB)))
    assert(c.checksum.contains(Checksum(SHA256, expected, ChecksumType.Composite)))

  test("a full-object CRC checksum combines the parts' CRCs"):
    val up = upload.copy(checksumAlgorithm = Some(CRC32), checksumType = Some(ChecksumType.FullObject))
    val (p1, p2) = (realPart(1, bigA, CRC32), realPart(2, smallB, CRC32))
    val c = complete(up, stored(p1, p2), request(p1, p2)).toOption.get
    assert(c.checksum.contains(Checksum(CRC32, b64(digest(CRC32, bigA ++ smallB)), ChecksumType.FullObject)))

  test("a request checksum must match"):
    val up = upload.copy(checksumAlgorithm = Some(SHA256), checksumType = Some(ChecksumType.Composite))
    val (p1, p2) = (realPart(1, bigA, SHA256), realPart(2, smallB, SHA256))
    val computed = complete(up, stored(p1, p2), request(p1, p2)).toOption.get.checksum.get
    val sent = Checksum(SHA256, computed.base64)
    assert(complete(up, stored(p1, p2), request(p1, p2).copy(checksum = Some(sent))).isRight)
    failure[S3Error.BadDigest](complete(up, stored(p1, p2),
      request(p1, p2).copy(checksum = Some(Checksum(SHA256, b64(new Array[Byte](32)))))))
    failure[S3Error.BadDigest](complete(up, stored(p1, p2),
      request(p1, p2).copy(checksum = Some(Checksum(CRC32, computed.base64)))))
    val plain = (part(1, 5 * MiB), part(2, 1))
    failure[S3Error.InvalidRequest](complete(upload, stored(plain._1, plain._2),
      request(plain._1, plain._2).copy(checksum = Some(sent))))

  test("partChecksum requires the upload's algorithm"):
    val bytes = "abc".getBytes(UTF_8)
    def digests(alg: Option[ChecksumAlgorithm]) =
      BodyDigests(3, md5(bytes), alg.map(a => a -> digest(a, bytes)))
    val up = upload.copy(checksumAlgorithm = Some(CRC32), checksumType = Some(ChecksumType.Composite))
    assert(partChecksum(up, digests(Some(CRC32))) == Right(Some(Checksum(CRC32, b64(digest(CRC32, bytes))))))
    partChecksum(up, digests(Some(SHA1))) match
      case Left(e: S3Error.InvalidRequest) => assert(e.getMessage.contains("crc32") && e.getMessage.contains("sha1"))
      case other => fail(s"got $other")
    partChecksum(up, digests(None)) match
      case Left(e: S3Error.InvalidRequest) => assert(e.getMessage.contains("crc32") && e.getMessage.contains("null"))
      case other => fail(s"got $other")
    assert(partChecksum(upload, digests(Some(SHA1))) == Right(Some(Checksum(SHA1, b64(digest(SHA1, bytes))))))
    assert(partChecksum(upload, digests(None)) == Right(None))

  test("a completion naming no parts is MalformedXML"):
    val full = upload.copy(checksumAlgorithm = Some(CRC64NVME), checksumType = Some(ChecksumType.FullObject))
    failure[S3Error.MalformedXML](complete(upload, stored(part(1, 1)), CompleteUploadRequest(Always, "b", "k", "u",
      Vector.empty)))
    failure[S3Error.MalformedXML](complete(full, Map.empty, CompleteUploadRequest(Always, "b", "k", "u", Vector.empty)))

  test("a checksum type sent with the completion must be the upload's"):
    val up = upload.copy(checksumAlgorithm = Some(SHA256), checksumType = Some(ChecksumType.Composite))
    val p1 = realPart(1, smallB, SHA256)
    failure[S3Error.InvalidRequest](complete(up, stored(p1), request(p1).copy(checksumType = Some(ChecksumType.FullObject))))
    assert(complete(up, stored(p1), request(p1).copy(checksumType = Some(ChecksumType.Composite))).isRight)
    val plain = part(1, 1)
    failure[S3Error.InvalidRequest](complete(upload, stored(plain), request(plain).copy(checksumType = Some(ChecksumType.Composite))))
