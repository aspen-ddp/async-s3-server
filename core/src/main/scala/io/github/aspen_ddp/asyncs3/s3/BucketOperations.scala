package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{BucketInfo, CreateBucketRequest, DeleteBucketRequest,
  HeadBucketRequest, ListBucketsRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.{XmlReader, XmlWriter}
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.Locale
import scala.concurrent.{ExecutionContext, Future}

/** The bucket operations: CreateBucket, DeleteBucket, HeadBucket, ListBuckets, GetBucketLocation and
  * GetBucketVersioning. The owner is the requester's account.
  */
final class BucketOperations(config: S3Config, backend: StorageBackend)(using ExecutionContext):
  import BucketOperations.MaxBuckets
  import BucketOperations.*

  private def bucketName(request: S3Request): String = request.resource match
    case Resource.Bucket(name) => name
    case other => throw IllegalArgumentException(s"not a bucket: $other")

  def createBucket(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val name = bucketName(request)
    val headers = request.http.headers
    def validated: Either[S3Error, Unit] =
      for
        _ <- BucketName.validate(name)
        _ <- AclHeaders.check(headers, onObject = false)
        // A body declared too long is refused before any of it is read.
        _ <- Either.cond(!context.contentLength.exists(_ > MaxConfigurationBytes), (), S3Error.MalformedXML())
        _ <- Either.cond(
          !headers.get("x-amz-bucket-object-lock-enabled").exists(_.trim.equalsIgnoreCase("true")), (),
          S3Error.NotImplemented("Object Lock is not implemented"))
      yield ()
    validated match
      case Left(error) =>
        request.http.body.cancel()
        Future.failed(error)
      case Right(()) =>
        ByteStream.readAll(request.http.body, MaxConfigurationBytes)
          .recoverWith { case _: BodyTooLarge => Future.failed(S3Error.MalformedXML()) }
          .flatMap(body => checkConfiguration(body).fold(Future.failed, Future.successful))
          .flatMap(_ => backend.createBucket(CreateBucketRequest(name, context.account)).map(_ => ()))
          .recover:
            // AWS's us-east-1 (and rgw) answer a re-create by the owner with success.
            case _: S3Error.BucketAlreadyOwnedByYou if config.region == "us-east-1" => ()
          .map(_ => HttpResponse(200, Headers("Location" -> s"/$name")))

  /** An empty body, or a `CreateBucketConfiguration` whose `LocationConstraint` (if any) is the handler's region. */
  private def checkConfiguration(body: Array[Byte]): Either[S3Error, Unit] =
    if body.isEmpty then Right(())
    else
      XmlReader.parse(body).flatMap: root =>
        if root.name != "CreateBucketConfiguration" then Left(S3Error.MalformedXML())
        else
          root.child("LocationConstraint").map(_.text.trim).filter(_.nonEmpty) match
            case Some(location) if location != config.region =>
              Left(S3Error.IllegalLocationConstraintException(location))
            case _ => Right(())

  def deleteBucket(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val authorize = Authorization.ofRequest(request, context, S3Action.DeleteBucket)
    backend.deleteBucket(DeleteBucketRequest(authorize, bucketName(request))).map(_ => HttpResponse(204))

  /** The request's bucket, which the requester must be allowed `action` on. */
  private def head(request: S3Request, context: RequestContext, action: S3Action): Future[BucketInfo] =
    backend.headBucket(HeadBucketRequest(Authorization.ofRequest(request, context, action), bucketName(request)))

  def headBucket(request: S3Request, context: RequestContext): Future[HttpResponse] =
    head(request, context, S3Action.ListBucket).map: _ =>
      HttpResponse(200, Headers("x-amz-bucket-region" -> config.region))

  /** The requester's buckets in name order, filtered by `prefix` and `bucket-region` (every bucket is in this
    * server's region), `max-buckets` (1 to 10000) at a time with a `ContinuationToken` while more remain. Without
    * `max-buckets`, every bucket in one response.
    */
  def listBuckets(request: S3Request, context: RequestContext): Future[HttpResponse] =
    val q = request.query
    val prefix = q.get("prefix").getOrElse("")
    val params =
      for
        max <- q.get("max-buckets") match
          case None => Right(None)
          case Some(v) =>
            v.toIntOption.filter(n => v.forall(_.isDigit) && n >= 1 && n <= MaxBuckets).map(Some(_))
              .toRight(S3Error.InvalidArgument(s"max-buckets must be an integer from 1 to $MaxBuckets",
                Some("max-buckets" -> v)))
        after <- ListOperations.decodeToken(q.get("continuation-token").getOrElse(""))
      yield (max, after)
    params match
      case Left(error) => Future.failed(error)
      case Right((max, after)) =>
        backend.listBuckets(ListBucketsRequest(context.account)).map: all =>
          val inRegion = q.get("bucket-region").forall(_ == config.region)
          val matching = all.filter(b => inRegion && b.name.startsWith(prefix) && after.forall(b.name > _))
            .sortBy(_.name)
          val page = max.fold(matching)(matching.take)
          val w = XmlWriter()
          w.open("ListAllMyBucketsResult", "xmlns" -> XmlWriter.S3Namespace)
          val id = context.account.toString
          w.open("Owner").leaf("ID", id).leaf("DisplayName", id).close()
          w.open("Buckets")
          for b <- page do
            w.open("Bucket")
              .leaf("Name", b.name)
              .leaf("CreationDate", IsoDate.format(b.created))
              .leaf("BucketRegion", config.region)
              .close()
          w.close()
          if page.length < matching.length then w.leaf("ContinuationToken", ListOperations.encodeToken(page.last.name))
          q.get("prefix").foreach(w.leaf("Prefix", _))
          w.close()
          S3Handler.xmlResponse(200, w.toBytes)

  def getBucketLocation(request: S3Request, context: RequestContext): Future[HttpResponse] =
    head(request, context, S3Action.GetBucketLocation).map: _ =>
      val w = XmlWriter()
      val ns = "xmlns" -> XmlWriter.S3Namespace
      // S3 answers us-east-1 with an empty constraint.
      if config.region == "us-east-1" then w.empty("LocationConstraint", ns)
      else w.open("LocationConstraint", ns).text(config.region).close()
      S3Handler.xmlResponse(200, w.toBytes)

  /** Buckets are never versioned in Phase 1: an empty `VersioningConfiguration`, as S3 answers for a bucket whose
    * versioning was never enabled.
    */
  def getBucketVersioning(request: S3Request, context: RequestContext): Future[HttpResponse] =
    head(request, context, S3Action.GetBucketVersioning).map: _ =>
      val w = XmlWriter()
      w.empty("VersioningConfiguration", "xmlns" -> XmlWriter.S3Namespace)
      S3Handler.xmlResponse(200, w.toBytes)

object BucketOperations:
  /** The largest `max-buckets` ListBuckets accepts, as S3. */
  val MaxBuckets = 10000

  /** The most CreateBucket body read (rgw's `rgw_max_put_param_size`). */
  val MaxConfigurationBytes: Long = 1L << 20

  /** S3's timestamp form in XML bodies (`CreationDate`, `LastModified`). */
  private[s3] val IsoDate = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.ROOT).withZone(ZoneOffset.UTC)
