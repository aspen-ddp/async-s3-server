package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{HeadObjectRequest, ListObjectPartsRequest, ObjectInfo, ObjectPart,
  StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter
import scala.concurrent.{ExecutionContext, Future}

/** GetObjectAttributes: those of an object's attributes that the request names, without its data. */
final class AttributesOperation(backend: StorageBackend)(using ExecutionContext):
  import AttributesOperation.*

  /** The backend lists the object's parts only if they are asked for. Whether the requester may read the object is
    * judged before the conditions, so that who may not learns nothing of them.
    */
  def getObjectAttributes(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val (bucket, key) = request.resource match
      case Resource.Object(bucket, key) => (bucket, key)
      case other => throw IllegalArgumentException(s"not an object: $other")
    val headers = request.http.headers
    val checked =
      for
        _ <- MultipartOperations.refusedPartHeader(headers).toLeft(())
        wanted <- parseWanted(headers)
        maxParts <- ListOperations.parseCount(MaxPartsHeader, headers.get(MaxPartsHeader).map(_.trim))
        marker <- MultipartOperations.parseMarker(MarkerHeader, headers.get(MarkerHeader).map(_.trim))
      yield (wanted, maxParts, marker.getOrElse(0))
    checked match
      case Left(error) => Future.failed(error)
      case Right((wanted, maxParts, marker)) =>
        val versionId = ObjectOperations.versionIdOf(request)
        val read = JudgedRead(context.requester, key, Authorization.expectedOwners(request),
          Set(S3Action.GetObject, S3Action.GetObjectAttributes), versionId)
        def select(info: ObjectInfo): Either[S3Error, Unit] =
          read.found(info).flatMap(_ => Preconditions.check(headers, info))
        if wanted(Attribute.ObjectParts) then
          val list = ListObjectPartsRequest(read.authorize, bucket, key, select, marker, maxParts, versionId)
          ObjectOperations.unnamed(request)(read.hiding(backend.listObjectParts(list))).flatMap: listed =>
            if read.isJudged then
              Future.successful(result(listed.info, wanted, Page(marker, maxParts, listed.parts, listed.truncated)))
            else
              Future.failed(S3Error.AccessDenied())
        else
          val head = HeadObjectRequest(read.authorize, bucket, key, versionId)
          ObjectOperations.unnamed(request)(read.hiding(backend.headObject(head))).flatMap: info =>
            select(info) match
              case Left(error) => Future.failed(error)
              case Right(_) => Future.successful(result(info, wanted, Page(marker, maxParts, Vector.empty, false)))

object AttributesOperation:
  private val AttributesHeader = "x-amz-object-attributes"
  private val MaxPartsHeader = "x-amz-max-parts"
  private val MarkerHeader = "x-amz-part-number-marker"

  /** What may be asked for, by the names S3 uses, in the order of its answer. */
  private enum Attribute:
    case ETag, Checksum, ObjectParts, StorageClass, ObjectSize

  /** The parts after number `marker`, at most `maxParts`. */
  private final case class Page(marker: Int, maxParts: Int, parts: Vector[ObjectPart], truncated: Boolean)

  /** `x-amz-object-attributes`: names separated by commas, in one header or several. None, or one that is not exactly
    * an attribute's, is `InvalidArgument`.
    */
  private def parseWanted(headers: Headers): Either[S3Error, Set[Attribute]] =
    val sent = headers.getAll(AttributesHeader)
    val names = sent.flatMap(_.split(",", -1)).map(_.trim)
    val known = names.flatMap(name => Attribute.values.find(_.toString == name))
    Either.cond(names.nonEmpty && known.size == names.size, known.toSet, S3Error.InvalidArgument(
      s"$AttributesHeader must name one or more of ${Attribute.values.mkString(", ")}",
      Some(AttributesHeader -> sent.mkString(","))))

  private def result(info: ObjectInfo, wanted: Set[Attribute], page: Page): HttpResponse =
    val w = XmlWriter()
    w.open("GetObjectAttributesResponse", "xmlns" -> XmlWriter.S3Namespace)
    for attribute <- Attribute.values if wanted(attribute) do
      attribute match
        // Without the quotes it has everywhere else, as S3 does.
        case Attribute.ETag => w.leaf("ETag", info.etag)
        case Attribute.Checksum =>
          if info.checksum.isDefined then
            w.open("Checksum")
            MultipartOperations.checksumResult(w, info)
            w.close()
        case Attribute.ObjectParts => info.partsCount.foreach(objectParts(w, _, page))
        case Attribute.StorageClass => w.leaf("StorageClass", "STANDARD")
        case Attribute.ObjectSize => w.leaf("ObjectSize", info.size.toString)
    w.close()
    val response = S3Handler.xmlResponse(200, w.toBytes)
    val headers = response.headers.set("Last-Modified", S3Error.HttpDate.format(info.lastModified))
    response.copy(headers = Headers(headers.entries ++ ObjectHeaders.versionHeader(info.versionId)))

  /** `count` is of all the object's parts, whatever the page. */
  private def objectParts(w: XmlWriter, count: Int, page: Page): Unit =
    w.open("ObjectParts")
    w.leaf("PartsCount", count.toString).leaf("PartNumberMarker", page.marker.toString)
    page.parts.lastOption.foreach(p => w.leaf("NextPartNumberMarker", p.partNumber.toString))
    w.leaf("MaxParts", page.maxParts.toString).leaf("IsTruncated", page.truncated.toString)
    for p <- page.parts do
      w.open("Part").leaf("PartNumber", p.partNumber.toString).leaf("Size", p.size.toString)
      p.checksum.foreach(c => w.leaf("Checksum" + c.algorithm.name, c.base64))
      w.close()
    w.close()
