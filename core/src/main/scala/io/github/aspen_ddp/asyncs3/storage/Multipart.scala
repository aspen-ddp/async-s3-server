package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm, CrcCombine}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.{Base64, HexFormat, Locale}

/** What a completion makes: the stored parts listed, in order, and the object's size, ETag and checksum. */
final case class Completion(parts: Vector[PartInfo], size: Long, etag: String, checksum: Option[Checksum])

/** The multipart logic every backend shares: checking a completion against the stored parts, the multipart
  * ETag, the object checksum, and a part's checksum against its upload.
  */
object Multipart:
  /** The least size of every part but the last in a completion. */
  val MinPartSize: Long = 5L << 20
  val MaxPartNumber = 10000
  /** The largest part. */
  val MaxPartSize: Long = 5L << 30

  private val Hex = HexFormat.of()

  /** `hex(md5(concatenated part MD5s))-N`; `None` unless every ETag is 32 hex digits. */
  def etag(partEtags: Seq[String]): Option[String] =
    if !partEtags.forall(e => e.length == 32 && e.forall(Character.digit(_, 16) >= 0)) then None
    else
      val md5 = MessageDigest.getInstance("MD5")
      partEtags.foreach(e => md5.update(Hex.parseHex(e)))
      Some(Hex.formatHex(md5.digest()) + "-" + partEtags.size)

  /** The checksum type of `upload`: as given, or the default for its algorithm (CRC64NVME full object, the
    * others composite). `None` without an algorithm.
    */
  def checksumType(upload: UploadInfo): Option[ChecksumType] =
    upload.checksumAlgorithm.map: alg =>
      upload.checksumType.getOrElse:
        if alg == ChecksumAlgorithm.CRC64NVME then ChecksumType.FullObject else ChecksumType.Composite

  /** The checksum to store with a part: the body's, which must be of the upload's algorithm when it has one (a
    * default the server computed is not the client's: it does not count). In an upload without an algorithm the
    * default is kept, for the object's default checksum.
    */
  def partChecksum(upload: UploadInfo, digests: BodyDigests): Either[S3Error, Option[Checksum]] =
    val computed = digests.checksum.map((alg, d) => Checksum(alg, alg.encode(d)))
    val sent = if digests.checksumDefaulted then None else computed
    upload.checksumAlgorithm match
      case Some(expected) if !sent.exists(_.algorithm == expected) =>
        def lower(a: ChecksumAlgorithm) = a.name.toLowerCase(Locale.ROOT)
        Left(S3Error.InvalidRequest(s"Checksum Type mismatch occurred, expected checksum Type: ${lower(expected)}, " +
          s"actual checksum Type: ${sent.fold("null")(c => lower(c.algorithm))}"))
      case Some(_) => Right(sent)
      case None => Right(computed)

  /** The parts a completion names: a part number repeated in a row counts once, with its last entry (rgw: a
    * client that re-sent a part lists both uploads, the later one last).
    */
  def latestParts(parts: Vector[CompletedPart]): Vector[CompletedPart] =
    parts.foldLeft(Vector.empty[CompletedPart]): (acc, p) =>
      if acc.lastOption.exists(_.partNumber == p.partNumber) then acc.init :+ p else acc :+ p

  /** Checks `request`'s parts (after [[latestParts]]) against `stored` and computes the object. In order: part
    * numbers ascending (`InvalidPartOrder`; none at all: `MalformedXML`); each part uploaded with that ETag and,
    * when sent, that checksum (`InvalidPart`); every part but the last at least [[MinPartSize]] (`EntityTooSmall`); `objectSize` equal to
    * the total (`InvalidRequest`); the request's checksum equal to the computed one (`BadDigest`).
    */
  def complete(upload: UploadInfo, stored: Map[Int, PartInfo], request: CompleteUploadRequest)
    : Either[S3Error, Completion] =
    val requested = latestParts(request.parts)
    val numbers = requested.map(_.partNumber)
    // The core refuses a body without parts; a backend calling this directly gets the same answer.
    if requested.isEmpty then Left(S3Error.MalformedXML())
    else if numbers.zip(numbers.drop(1)).exists((a, b) => a >= b) then Left(S3Error.InvalidPartOrder())
    else
      val found = requested.map: p =>
        stored.get(p.partNumber).filter: s =>
          s.etag == p.etag && p.checksum.forall(c => s.checksum.exists(_.base64 == c))
      if found.exists(_.isEmpty) then Left(S3Error.InvalidPart())
      else
        val parts = found.flatten
        val total = parts.iterator.map(_.size).sum
        for
          _ <- parts.dropRight(1).find(_.size < MinPartSize) match
            case Some(small) => Left(S3Error.EntityTooSmall(small.size, MinPartSize))
            case None => Right(())
          _ <- checkSize(request, total)
          _ <- checkType(request, checksumType(upload))
          checksum <- objectChecksum(upload, parts)
          // A whole-object checksum is checked against the algorithm the client chose, never S3's default.
          _ <- verify(checksum.filter(_ => upload.checksumAlgorithm.isDefined), request.checksum)
          etag <- etag(parts.map(_.etag)).toRight(S3Error.InvalidPart())
        yield Completion(parts, total, etag, checksum)

  /** A retried completion (rgw): when the upload is gone and `existing`, the key's object, is the one these
    * parts produced (same ETag), it is the answer, once the request's `objectSize` and checksum agree with it.
    * `None` if `existing` is not that object.
    */
  def retried(existing: ObjectInfo, request: CompleteUploadRequest): Option[Either[S3Error, ObjectInfo]] =
    if !etag(latestParts(request.parts).map(_.etag)).contains(existing.etag) then None
    else
      Some(
        for
          _ <- checkSize(request, existing.size)
          _ <- checkType(request, existing.checksum.map(_.checksumType))
          _ <- verify(existing.checksum, request.checksum)
        yield existing)

  /** `x-amz-checksum-type` on a completion, when sent, must be the upload's checksum type. */
  private def checkType(request: CompleteUploadRequest, uploads: Option[ChecksumType]): Either[S3Error, Unit] =
    def name(t: Option[ChecksumType]) = t.fold("null"):
      case ChecksumType.Composite => "COMPOSITE"
      case ChecksumType.FullObject => "FULL_OBJECT"
    request.checksumType match
      case Some(t) if !uploads.contains(t) =>
        Left(S3Error.InvalidRequest(s"The upload was created using the ${name(uploads)} checksum mode. " +
          s"The complete request must use the same checksum mode."))
      case _ => Right(())

  private def checkSize(request: CompleteUploadRequest, total: Long): Either[S3Error, Unit] =
    request.objectSize match
      case Some(size) if size != total =>
        Left(S3Error.InvalidRequest(
          s"The provided 'x-amz-mp-object-size' header value $size does not match what was computed: $total"))
      case _ => Right(())

  private def objectChecksum(upload: UploadInfo, parts: Vector[PartInfo]): Either[S3Error, Option[Checksum]] =
    (upload.checksumAlgorithm, checksumType(upload)) match
      case (Some(alg), Some(kind)) =>
        val digests = parts.map(_.checksum.filter(_.algorithm == alg).flatMap(c => alg.parse(c.base64)))
        if digests.exists(_.isEmpty) then Left(S3Error.InvalidPart())
        else
          val ds = digests.flatten
          kind match
            case ChecksumType.Composite =>
              val d = alg.newDigest()
              ds.foreach(x => d.update(ByteBuffer.wrap(x)))
              Right(Some(Checksum(alg, alg.encode(d.result()), ChecksumType.Composite)))
            case ChecksumType.FullObject =>
              val combined = ds.zip(parts).drop(1).foldLeft(ds.head): (acc, next) =>
                CrcCombine.combine(alg, acc, next._1, next._2.size)
              Right(Some(Checksum(alg, alg.encode(combined), ChecksumType.FullObject)))
      // No algorithm: S3's default, a full-object CRC64NVME, when every part has one (each part sent without a
      // checksum has the server's default).
      case _ =>
        val alg = ChecksumAlgorithm.CRC64NVME
        val digests = parts.map(_.checksum.filter(_.algorithm == alg).flatMap(c => alg.parse(c.base64)))
        if digests.exists(_.isEmpty) then Right(None)
        else
          val ds = digests.flatten
          val combined = ds.zip(parts).drop(1).foldLeft(ds.head): (acc, next) =>
            CrcCombine.combine(alg, acc, next._1, next._2.size)
          Right(Some(Checksum(alg, alg.encode(combined), ChecksumType.FullObject)))

  private def verify(computed: Option[Checksum], sent: Option[Checksum]): Either[S3Error, Unit] =
    (computed, sent) match
      case (_, None) => Right(())
      case (None, Some(_)) => Left(S3Error.InvalidRequest("The upload was created without a checksum algorithm"))
      case (Some(c), Some(s)) if c.algorithm == s.algorithm && c.base64 == s.base64 => Right(())
      case (Some(_), Some(s)) =>
        Left(S3Error.BadDigest(s"The ${s.algorithm.name} you specified did not match the calculated checksum."))
