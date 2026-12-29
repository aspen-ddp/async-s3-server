package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.HttpResponse
import io.github.aspen_ddp.asyncs3.storage.{BucketVersioning, GetBucketVersioningRequest, HeadBucketRequest,
  PutBucketVersioningRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}
import scala.concurrent.{ExecutionContext, Future}

/** GetBucketVersioning, for the bucket's owner and who has a grant, and PutBucketVersioning, for the owner alone. */
final class VersioningOperations(backend: StorageBackend)(using ExecutionContext):

  def getBucketVersioning(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val authorize = Authorization.ofRequest(request, context, S3Action.GetBucketVersioning)
    backend.getBucketVersioning(GetBucketVersioningRequest(authorize, bucketOf(request))).map: versioning =>
      S3Handler.xmlResponse(200, VersioningDocument.render(versioning))

  /** The bucket is checked before the body is read, and again by the backend as it takes the setting. */
  def putBucketVersioning(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketOf(request)
    val authorize = Authorization.ofRequest(request, context, S3Action.PutBucketVersioning)
    for
      _ <- backend.headBucket(HeadBucketRequest(authorize, name))
      body <- SmallBody.read(request, context, VersioningDocument.MaxBytes, S3Error.MalformedXML())
      versioning <- VersioningDocument.parse(body).fold(Future.failed, Future.successful)
      _ <- backend.putBucketVersioning(PutBucketVersioningRequest(authorize, name, versioning))
    yield HttpResponse(200)

  private def bucketOf(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")

/** The `VersioningConfiguration` document of PutBucketVersioning and GetBucketVersioning. */
private[s3] object VersioningDocument:

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  private val Root = "VersioningConfiguration"
  private val Status = "Status"
  private val MfaDelete = "MfaDelete"
  private val Enabled = "Enabled"
  private val Disabled = "Disabled"

  /** The status of a document. Anything else in it, but an `MfaDelete` that asks for nothing, is refused: the shape and
    * the values first (`MalformedXML`, or `NotImplemented` for MFA delete), then that there is a status.
    */
  def parse(body: Array[Byte]): Either[S3Error, BucketVersioning] =
    for
      root <- XmlReader.parse(body)
      _ <- wellFormed(root.name == Root && !root.hasAttributes && holdsSettings(root))
      status <- root.leafText(Status)
      mfa <- root.leafText(MfaDelete)
      versioning <- status match
        case None => Right(None)
        case Some(text) => BucketVersioning.values.find(_.toString == text).map(Some(_)).toRight(S3Error.MalformedXML())
      _ <- mfa match
        case None | Some(Disabled) => Right(())
        case Some(Enabled) => Left(S3Error.NotImplemented("MFA delete is not implemented"))
        case Some(_) => Left(S3Error.MalformedXML())
      set <- versioning.toRight(S3Error.IllegalVersioningConfiguration("The Versioning element must be specified"))
    yield set

  /** `None`, versioning never set, is an empty document. */
  def render(versioning: Option[BucketVersioning]): Array[Byte] =
    val w = XmlWriter()
    val ns = "xmlns" -> XmlWriter.S3Namespace
    versioning match
      case None => w.empty(Root, ns)
      case Some(v) => w.open(Root, ns).leaf(Status, v.toString).close()
    w.toBytes

  /** `e` holds elements alone, `Status` and `MfaDelete`, each at most once and without attributes. */
  private def holdsSettings(e: XmlElement): Boolean =
    val names = e.children.map(_.name)
    e.text.isBlank && names.forall(Set(Status, MfaDelete)) && names.distinct.size == names.size &&
      !e.children.exists(_.hasAttributes)

  private def wellFormed(condition: Boolean): Either[S3Error, Unit] =
    Either.cond(condition, (), S3Error.MalformedXML())
