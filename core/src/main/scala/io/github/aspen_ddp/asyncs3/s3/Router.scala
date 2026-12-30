package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.HttpRequest
import java.nio.charset.StandardCharsets.UTF_8

/** Decoded query parameters, in order. Names are case-sensitive; a parameter without `=` has the value `""`. */
final case class QueryParams(entries: Vector[(String, String)]):
  def get(name: String): Option[String] = entries.collectFirst { case (`name`, v) => v }
  def contains(name: String): Boolean = entries.exists(_._1 == name)

object QueryParams:
  val empty: QueryParams = QueryParams(Vector.empty)

  /** The names and values of `rawQuery`, undecoded: split on `&` (skipping empty pieces) and on each piece's first
    * `=`. The signature is computed from these too (`SigV4.canonicalQuery`), so what is signed is what is acted on.
    */
  private[asyncs3] def split(rawQuery: String): Iterator[(String, String)] =
    rawQuery.split('&').iterator.filter(_.nonEmpty).map: piece =>
      val eq = piece.indexOf('=')
      if eq < 0 then (piece, "") else (piece.substring(0, eq), piece.substring(eq + 1))

  /** Decodes each name and value of [[split]], with `+` as space. `None` if any fails to decode. */
  def parse(rawQuery: String): Option[QueryParams] =
    val pieces = split(rawQuery).map: (n, v) =>
      for name <- UriCodec.decode(n, plusIsSpace = true); value <- UriCodec.decode(v, plusIsSpace = true)
      yield name -> value
    val decoded = pieces.toVector
    if decoded.forall(_.isDefined) then Some(QueryParams(decoded.flatten)) else None

/** What a path-style request addresses. */
enum Resource:
  case Service
  case Bucket(name: String)
  case Object(bucket: String, key: String)

/** The operations served, named as S3's API actions. */
enum Operation:
  case ListBuckets, GetBucketLocation, GetBucketVersioning, CreateBucket, DeleteBucket, HeadBucket, ListObjects,
    ListObjectsV2, ListObjectVersions,
    ListMultipartUploads, DeleteObjects, GetObject, HeadObject, PutObject, DeleteObject, CreateMultipartUpload,
    UploadPart, CompleteMultipartUpload, AbortMultipartUpload, ListParts, CopyObject, UploadPartCopy, GetObjectTagging,
    PutObjectTagging, DeleteObjectTagging, GetObjectAttributes,
    GetBucketAcl, PutBucketAcl, GetObjectAcl, PutObjectAcl, GetBucketCors, PutBucketCors, DeleteBucketCors,
    GetBucketLifecycleConfiguration, PutBucketLifecycleConfiguration, DeleteBucketLifecycle,
    GetBucketPolicy, PutBucketPolicy, DeleteBucketPolicy, GetBucketPolicyStatus, GetPublicAccessBlock,
    PutPublicAccessBlock, DeletePublicAccessBlock, GetBucketOwnershipControls, PutBucketOwnershipControls,
    DeleteBucketOwnershipControls, PutBucketVersioning, GetObjectLockConfiguration, PutObjectLockConfiguration,
    GetObjectRetention, PutObjectRetention, GetObjectLegalHold, PutObjectLegalHold

/** `http` is the request to serve: its path is path-style, a presigned URL's `x-amz-*` parameters are among its
  * headers, and its body is the verified one. `received` is the request as the client sent it, for what must
  * show that; its body must not be read.
  */
final case class S3Request(
  operation: Operation,
  resource: Resource,
  query: QueryParams,
  http: HttpRequest,
  received: HttpRequest)

/** Maps a path-style request to an S3 operation. Operations the server does not have are `NotImplemented`. */
object Router:
  import S3Error.*

  val MaxKeyBytes = 1024

  private val Methods = Set("GET", "HEAD", "PUT", "POST", "DELETE")

  private val BucketSubresources = Seq(
    "acl", "policy", "policyStatus", "versioning", "versions", "tagging", "cors", "lifecycle", "website", "logging",
    "notification", "replication", "encryption", "object-lock", "ownershipControls", "publicAccessBlock",
    "accelerate", "requestPayment", "analytics", "metrics", "inventory", "intelligent-tiering")

  /** The subresources of a bucket that are served, each with its operation by method. */
  private val ServedBucketSubresources: Seq[(String, Map[String, Operation])] = Seq(
    "acl" -> Map("GET" -> Operation.GetBucketAcl, "PUT" -> Operation.PutBucketAcl),
    "cors" -> Map("GET" -> Operation.GetBucketCors, "PUT" -> Operation.PutBucketCors,
      "DELETE" -> Operation.DeleteBucketCors),
    "lifecycle" -> Map("GET" -> Operation.GetBucketLifecycleConfiguration,
      "PUT" -> Operation.PutBucketLifecycleConfiguration, "DELETE" -> Operation.DeleteBucketLifecycle),
    "object-lock" -> Map("GET" -> Operation.GetObjectLockConfiguration,
      "PUT" -> Operation.PutObjectLockConfiguration),
    "ownershipControls" -> Map("GET" -> Operation.GetBucketOwnershipControls,
      "PUT" -> Operation.PutBucketOwnershipControls, "DELETE" -> Operation.DeleteBucketOwnershipControls),
    "policy" -> Map("GET" -> Operation.GetBucketPolicy, "PUT" -> Operation.PutBucketPolicy,
      "DELETE" -> Operation.DeleteBucketPolicy),
    "policyStatus" -> Map("GET" -> Operation.GetBucketPolicyStatus),
    "publicAccessBlock" -> Map("GET" -> Operation.GetPublicAccessBlock, "PUT" -> Operation.PutPublicAccessBlock,
      "DELETE" -> Operation.DeletePublicAccessBlock),
    "versioning" -> Map("GET" -> Operation.GetBucketVersioning, "PUT" -> Operation.PutBucketVersioning),
    "versions" -> Map("GET" -> Operation.ListObjectVersions))

  private val ObjectSubresources = Seq("acl", "tagging", "retention", "legal-hold", "attributes", "torrent", "restore",
    "select")

  /** The subresources of an object that are served, each with its operation by method. */
  private val ServedObjectSubresources: Seq[(String, Map[String, Operation])] = Seq(
    "acl" -> Map("GET" -> Operation.GetObjectAcl, "PUT" -> Operation.PutObjectAcl),
    "attributes" -> Map("GET" -> Operation.GetObjectAttributes),
    "legal-hold" -> Map("GET" -> Operation.GetObjectLegalHold, "PUT" -> Operation.PutObjectLegalHold),
    "retention" -> Map("GET" -> Operation.GetObjectRetention, "PUT" -> Operation.PutObjectRetention),
    "tagging" -> Map("GET" -> Operation.GetObjectTagging, "PUT" -> Operation.PutObjectTagging,
      "DELETE" -> Operation.DeleteObjectTagging))

  def route(request: HttpRequest): Either[S3Error, S3Request] =
    for
      resource <- parseResource(request.rawPath)
      _ <- checkKeyLength(resource)
      query <- QueryParams.parse(request.rawQuery).toRight(InvalidURI())
      operation <- operation(request, resource, query)
    yield S3Request(operation, resource, query, request, request)

  /** The bucket that `rawPath`, a path-style one, names, decoded, and its key as sent (`""`: the bucket itself). `None`
    * for the service. Only the bucket is judged, not the key.
    */
  private[s3] def splitPath(rawPath: String): Either[S3Error, Option[(String, String)]] =
    val path = rawPath.stripPrefix("/")
    if path.isEmpty then Right(None)
    else
      val slash = path.indexOf('/')
      val (rawBucket, rawKey) =
        if slash < 0 then (path, "") else (path.substring(0, slash), path.substring(slash + 1))
      UriCodec.decode(rawBucket, plusIsSpace = false).filter(_.nonEmpty).toRight(InvalidURI())
        .map(bucket => Some((bucket, rawKey)))

  /** What `rawPath`, a path-style one, names, whatever the length of its key. */
  private[s3] def parseResource(rawPath: String): Either[S3Error, Resource] =
    splitPath(rawPath).flatMap:
      case None => Right(Resource.Service)
      case Some((bucket, rawKey)) =>
        UriCodec.decode(rawKey, plusIsSpace = false).toRight(InvalidURI()).map: key =>
          if key.isEmpty then Resource.Bucket(bucket) else Resource.Object(bucket, key)

  private def checkKeyLength(resource: Resource): Either[S3Error, Unit] = resource match
    case Resource.Object(_, key) =>
      val keyBytes = key.getBytes(UTF_8).length
      Either.cond(keyBytes <= MaxKeyBytes, (), KeyTooLongError(keyBytes, MaxKeyBytes))
    case _ => Right(())

  /** S3's name for the kind of `resource`, in errors. */
  private[s3] def resourceType(resource: Resource): String = resource match
    case Resource.Service => "SERVICE"
    case _: Resource.Bucket => "BUCKET"
    case _: Resource.Object => "OBJECT"

  private def operation(req: HttpRequest, resource: Resource, q: QueryParams): Either[S3Error, Operation] =
    import Operation.*
    val method = req.method
    def unsupported(names: Seq[String]): Option[S3Error] =
      names.find(q.contains).map(n => NotImplemented(s"The '$n' subresource is not implemented"))
    // One subresource is served at a time: any other in the query is refused.
    def servedOf(subresources: Seq[(String, Map[String, Operation])]): Option[(String, Operation)] =
      subresources.collectFirst:
        case (name, operations) if q.contains(name) && operations.contains(method) => name -> operations(method)

    if !Methods.contains(method) then Left(MethodNotAllowed(method, resourceType(resource)))
    else resource match
      case Resource.Service =>
        if method == "GET" then Right(ListBuckets) else Left(MethodNotAllowed(method, resourceType(resource)))

      case _: Resource.Bucket =>
        val served = servedOf(ServedBucketSubresources)
        unsupported(BucketSubresources.filterNot(served.map(_._1).contains)).toLeft(()).flatMap: _ =>
          (served, method) match
            // Before the other PUTs and DELETEs: a subresource's request must never create or delete the bucket.
            case (Some((_, operation)), _) => Right(operation)
            case (_, "GET") if q.contains("location") => Right(GetBucketLocation)
            case (_, "GET") if q.contains("uploads") => Right(ListMultipartUploads)
            case (_, "GET") if q.get("list-type").contains("2") => Right(ListObjectsV2)
            case (_, "GET") => Right(ListObjects)
            case (_, "HEAD") => Right(HeadBucket)
            case (_, "PUT") => Right(CreateBucket)
            case (_, "DELETE") => Right(DeleteBucket)
            case _ if q.contains("delete") => Right(DeleteObjects)
            case _ => Left(NotImplemented("POST object uploads are not implemented"))

      case _: Resource.Object =>
        val served = servedOf(ServedObjectSubresources)
        unsupported(ObjectSubresources.filterNot(served.map(_._1).contains)).toLeft(()).flatMap: _ =>
          (served, method) match
            // Before the other PUTs and DELETEs: a subresource's request must never write or delete the object.
            case (Some((_, operation)), _) => Right(operation)
            case (_, "GET") if q.contains("uploadId") => Right(ListParts)
            case (_, "GET") => Right(GetObject)
            case (_, "HEAD") => Right(HeadObject)
            case (_, "PUT") if req.headers.contains("x-amz-copy-source") =>
              if q.contains("uploadId") then Right(UploadPartCopy) else Right(CopyObject)
            // Any uploadId means UploadPart: its handler rejects a missing partNumber, where PutObject would
            // overwrite the whole object with one part.
            case (_, "PUT") if q.contains("uploadId") => Right(UploadPart)
            case (_, "PUT") => Right(PutObject)
            case (_, "DELETE") if q.contains("uploadId") => Right(AbortMultipartUpload)
            case (_, "DELETE") => Right(DeleteObject)
            case _ if q.contains("uploads") => Right(CreateMultipartUpload)
            case _ if q.contains("uploadId") => Right(CompleteMultipartUpload)
            case _ => Left(NotImplemented("POST on an object is not implemented"))
