package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, DeleteCondition, DeleteObjectsRequest, DeleteResult,
  HeadBucketRequest, ObjectIdentifier, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.{XmlReader, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{ExecutionContext, Future}

/** DeleteObjects (`POST /<bucket>?delete`): reads and verifies the `<Delete>` body, deletes up to 1000 keys with
  * one backend call, and answers `DeleteResult` with a `Deleted` (left out in quiet mode) or `Error` per key.
  */
final class DeleteObjectsOperation(backend: StorageBackend)(using ExecutionContext):
  import DeleteObjectsOperation.*

  def deleteObjects(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val bucket = request.resource match
      case Resource.Bucket(name) => name
      case other => throw IllegalArgumentException(s"not a bucket: $other")
    def authorize(id: ObjectIdentifier): Authorize = Authorization.authorizeAll(context.requester,
      Authorization.deleting(id.condition).map(Authorization.ofVersion(_, id.versionId)), bucket, Some(id.key),
      Authorization.expectedOwners(request))
    for
      // The bucket comes first, as in rgw: a missing one is NoSuchBucket whatever the body (S3Handler cancels it).
      // The requester's rights are judged by object, with the deletion.
      _ <- backend.headBucket(HeadBucketRequest(Authorization.ofExpectedOwner(request), bucket))
      _ <- if hasIntegrityHeader(request) then Future.unit else Future.failed(MissingDigest)
      // A body declared too long is refused before any of it is read.
      _ <- if context.contentLength.exists(_ > MaxDeleteBytes) then Future.failed(S3Error.MalformedXML())
        else Future.unit
      body <- ByteStream.readAll(request.http.body, MaxDeleteBytes)
        .recoverWith { case _: BodyTooLarge => Future.failed(S3Error.MalformedXML()) }
      _ <- context.digests // a body that did not verify deletes nothing
      (quiet, entries) <- parse(body).fold(Future.failed, Future.successful)
      checked = entries.map(identify)
      sent = checked.collect { case Right(id) => id }
      bypass = ObjectLockHeaders.bypass(request.http.headers, context.requester)
      results <- backend.deleteObjects(DeleteObjectsRequest(authorize, bucket, sent, bypass))
      _ <- if results.map(_._1) == sent then Future.unit
        else Future.failed(IllegalStateException(
          s"backend deleteObjects broke its contract: ${sent.size} identifiers sent, ${results.size} results " +
            "not one per identifier in order"))
    yield
      val fromBackend = results.iterator.map(_._2)
      val outcomes = checked.map:
        case Left(error) => Left(error)
        case Right(_) => fromBackend.next()
      S3Handler.xmlResponse(200, render(quiet, entries.zip(outcomes)))

object DeleteObjectsOperation:
  /** AWS requires `Content-MD5` or a checksum (header, or trailer named by `x-amz-trailer`) on DeleteObjects; rgw
    * does not.
    */
  private def hasIntegrityHeader(request: S3Request): Boolean =
    val hs = request.http.headers
    hs.contains("Content-MD5") || hs.contains("x-amz-trailer") ||
      hs.entries.exists((n, _) => ChecksumAlgorithm.fromHeader(n).isDefined)

  private def MissingDigest = S3Error.InvalidRequest(
    "Missing required header for this request: Content-MD5 OR x-amz-checksum-*")

  /** The most DeleteObjects body read: 1000 keys of 1024 bytes, with room for XML escaping. */
  val MaxDeleteBytes: Long = 8L << 20
  val MaxObjects = 1000
  /** The most elements parsed: room for `Object`, `Key`, `VersionId` and a few more per object. */
  val MaxElements: Int = 8 * MaxObjects

  /** A requested deletion: the key as sent, its `VersionId` (non-empty) as sent, and its conditions. */
  private final case class Entry(key: String, versionId: Option[String], condition: Option[DeleteCondition])

  /** Quiet mode and the entries, or a failure of the whole request. */
  private def parse(body: Array[Byte]): Either[S3Error, (Boolean, Vector[Entry])] =
    XmlReader.parse(body, MaxElements).flatMap: root =>
      val objects = root.childrenNamed("Object")
      if root.name != "Delete" || objects.isEmpty || objects.size > MaxObjects then Left(S3Error.MalformedXML())
      else
        val parsed = objects.map: o =>
          for
            key <- o.leafText("Key").flatMap(_.filter(_.nonEmpty).toRight(S3Error.MalformedXML()))
            versionId <- o.leafText("VersionId")
            condition <- DeleteConditions.fromXml(o)
          yield Entry(key, versionId.filter(_.nonEmpty), condition)
        parsed.collectFirst { case Left(error) => error }.toLeft:
          val quiet = root.child("Quiet").exists(_.text.trim.equalsIgnoreCase("true"))
          (quiet, parsed.collect { case Right(entry) => entry })

  /** The core's own per-key check, of the key's length; the backend judges the version id. */
  private def identify(entry: Entry): Either[S3Error, ObjectIdentifier] =
    val keyBytes = entry.key.getBytes(UTF_8).length
    if keyBytes > Router.MaxKeyBytes then Left(S3Error.KeyTooLongError(keyBytes, Router.MaxKeyBytes))
    else Right(ObjectIdentifier(entry.key, entry.versionId, entry.condition))

  private def render(quiet: Boolean, outcomes: Vector[(Entry, Either[S3Error, DeleteResult])]): Array[Byte] =
    val w = XmlWriter()
    w.open("DeleteResult", "xmlns" -> XmlWriter.S3Namespace)
    for (entry, outcome) <- outcomes do
      outcome match
        case Right(result) =>
          if !quiet then
            w.open("Deleted").leaf("Key", entry.key)
            entry.versionId.foreach(w.leaf("VersionId", _))
            if result.deleteMarker then
              w.leaf("DeleteMarker", "true")
              result.versionId.foreach(w.leaf("DeleteMarkerVersionId", _))
            w.close()
        case Left(error) =>
          w.open("Error").leaf("Key", entry.key)
          entry.versionId.foreach(w.leaf("VersionId", _))
          w.leaf("Code", error.code).leaf("Message", error.getMessage).close()
    w.close()
    w.toBytes
