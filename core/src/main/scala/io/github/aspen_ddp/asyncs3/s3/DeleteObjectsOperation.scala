package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{DeleteObjectsRequest, DeleteResult, ObjectIdentifier, StorageBackend}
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
    // A body declared too long is refused before any of it is read (S3Handler cancels it).
    if context.contentLength.exists(_ > MaxDeleteBytes) then Future.failed(S3Error.MalformedXML())
    else
      for
        body <- ByteStream.readAll(request.http.body, MaxDeleteBytes)
          .recoverWith { case _: BodyTooLarge => Future.failed(S3Error.MalformedXML()) }
        _ <- context.digests // a body that did not verify deletes nothing
        (quiet, entries) <- parse(body).fold(Future.failed, Future.successful)
        checked = entries.map(identify)
        results <- backend.deleteObjects(DeleteObjectsRequest(bucket, checked.collect { case Right(id) => id }))
      yield
        val fromBackend = results.iterator.map(_._2)
        val outcomes = checked.map:
          case Left(error) => Left(error)
          case Right(_) => fromBackend.next()
        S3Handler.xmlResponse(200, render(quiet, entries.zip(outcomes)))

object DeleteObjectsOperation:
  /** The most DeleteObjects body read: 1000 keys of 1024 bytes, with room for XML escaping. */
  val MaxDeleteBytes: Long = 8L << 20
  val MaxObjects = 1000
  /** The most elements parsed: room for `Object`, `Key`, `VersionId` and a few more per object. */
  val MaxElements: Int = 8 * MaxObjects

  /** A requested deletion: the key as sent, and its `VersionId` (non-empty) as sent. */
  private final case class Entry(key: String, versionId: Option[String])

  private val Conditions = Seq("ETag", "LastModifiedTime", "Size")

  /** Quiet mode and the entries, or a failure of the whole request. */
  private def parse(body: Array[Byte]): Either[S3Error, (Boolean, Vector[Entry])] =
    XmlReader.parse(body, MaxElements).flatMap: root =>
      val objects = root.childrenNamed("Object")
      if root.name != "Delete" || objects.isEmpty || objects.size > MaxObjects then Left(S3Error.MalformedXML())
      else
        val keys = objects.map(_.child("Key").map(_.text).filter(_.nonEmpty))
        if keys.exists(_.isEmpty) then Left(S3Error.MalformedXML())
        else if objects.exists(o => Conditions.exists(o.child(_).isDefined)) then
          Left(S3Error.NotImplemented("Conditional deletes are not implemented"))
        else
          val quiet = root.child("Quiet").exists(_.text.trim.equalsIgnoreCase("true"))
          val entries = objects.zip(keys).map: (o, key) =>
            Entry(key.get, o.child("VersionId").map(_.text).filter(_.nonEmpty))
          Right((quiet, entries))

  /** The core's own per-key checks: key length and version id (`null` is the current object). */
  private def identify(entry: Entry): Either[S3Error, ObjectIdentifier] =
    val keyBytes = entry.key.getBytes(UTF_8).length
    if keyBytes > Router.MaxKeyBytes then Left(S3Error.KeyTooLongError(keyBytes, Router.MaxKeyBytes))
    else if entry.versionId.exists(_ != "null") then Left(S3Error.InvalidArgument("Invalid version id specified"))
    else Right(ObjectIdentifier(entry.key))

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
