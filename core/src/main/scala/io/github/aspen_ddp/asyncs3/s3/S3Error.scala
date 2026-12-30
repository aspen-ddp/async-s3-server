package io.github.aspen_ddp.asyncs3.s3

/** An S3 error: its code, HTTP status and message as S3 sends them. Backends fail Futures with these, and the
  * handler renders them as S3's XML error document. `extraFields` are additional child elements of `<Error>`.
  * They carry no stack trace, since misses such as `NoSuchKey` are frequent and expected.
  */
sealed abstract class S3Error(val code: String, val status: Int, message: String)
    extends Exception(message, null, false, false): // no stack trace: S3 errors are expected outcomes
  def extraFields: Seq[(String, String)] = Nil
  /** Response headers the error carries (a `304`'s `ETag` and `Last-Modified`). */
  def responseHeaders: Seq[(String, String)] = Nil

/** The Phase 1 errors, with codes, statuses and default messages from AWS's error-code list. */
object S3Error:
  final case class AccessDenied(message: String = "Access Denied") extends S3Error("AccessDenied", 403, message)

  /** A preflight refused. `responseHeaders`: the `Vary` of an answer that depends on the request's origin. */
  final case class AccessForbidden(
    message: String,
    method: String,
    resourceType: String,
    override val responseHeaders: Seq[(String, String)] = Nil)
      extends S3Error("AccessForbidden", 403, message):
    override def extraFields = Seq("Method" -> method, "ResourceType" -> resourceType)

  final case class AccessControlListNotSupported(message: String = "The bucket does not allow ACLs")
      extends S3Error("AccessControlListNotSupported", 400, message)

  final case class AuthorizationHeaderMalformed(message: String, region: Option[String] = None)
      extends S3Error("AuthorizationHeaderMalformed", 400, message):
    override def extraFields = region.map("Region" -> _).toSeq

  /** What `AuthorizationHeaderMalformed` is for the `Authorization` header, for a presigned URL's parameters. */
  final case class AuthorizationQueryParametersError(message: String, region: Option[String] = None)
      extends S3Error("AuthorizationQueryParametersError", 400, message):
    override def extraFields = region.map("Region" -> _).toSeq

  /** S3's `AccessDenied` for `x-amz-*` headers (or `host`) left out of the signature. */
  final case class HeadersNotSigned(headers: Seq[String])
      extends S3Error("AccessDenied", 403, "There were headers present in the request which were not signed"):
    override def extraFields = Seq("HeadersNotSigned" -> headers.mkString(", "))

  final case class BadDigest(message: String = "The Content-MD5 you specified did not match what we received.")
      extends S3Error("BadDigest", 400, message)

  /** A preflight without what makes it one. */
  final case class BadRequest(message: String) extends S3Error("BadRequest", 400, message)

  final case class BucketAlreadyExists(
    bucket: String,
    message: String = "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Please select a different name and try again.")
      extends S3Error("BucketAlreadyExists", 409, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class BucketAlreadyOwnedByYou(
    bucket: String,
    message: String = "Your previous request to create the named bucket succeeded and you already own it.")
      extends S3Error("BucketAlreadyOwnedByYou", 409, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class BucketNotEmpty(bucket: String, message: String = "The bucket you tried to delete is not empty")
      extends S3Error("BucketNotEmpty", 409, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class OperationAborted(
      message: String = "A conflicting conditional operation is currently in progress against this resource. Try again.")
      extends S3Error("OperationAborted", 409, message)

  final case class ServiceUnavailable(message: String = "Please reduce your request rate.")
      extends S3Error("ServiceUnavailable", 503, message)

  final case class EntityTooSmall(
    proposedSize: Long,
    minSizeAllowed: Long,
    message: String = "Your proposed upload is smaller than the minimum allowed object size.")
      extends S3Error("EntityTooSmall", 400, message):
    override def extraFields = Seq("ProposedSize" -> proposedSize.toString, "MinSizeAllowed" -> minSizeAllowed.toString)

  final case class EntityTooLarge(
    proposedSize: Long,
    maxSizeAllowed: Long,
    message: String = "Your proposed upload exceeds the maximum allowed object size.")
      extends S3Error("EntityTooLarge", 400, message):
    override def extraFields = Seq("ProposedSize" -> proposedSize.toString, "MaxSizeAllowed" -> maxSizeAllowed.toString)

  final case class IllegalLocationConstraintException(
    location: String,
    message: String = "")
      extends S3Error("IllegalLocationConstraintException", 400,
        if message.nonEmpty then message
        else s"The $location location constraint is incompatible for the region specific endpoint this request was sent to.")

  final case class IncompleteBody(message: String = "You did not provide the number of bytes specified by the Content-Length HTTP header.")
      extends S3Error("IncompleteBody", 400, message)

  final case class InternalError(message: String = "We encountered an internal error. Please try again.")
      extends S3Error("InternalError", 500, message)

  final case class InvalidAccessKeyId(
    accessKeyId: String,
    message: String = "The AWS access key Id you provided does not exist in our records.")
      extends S3Error("InvalidAccessKeyId", 403, message):
    override def extraFields = Seq("AWSAccessKeyId" -> accessKeyId)

  final case class InvalidArgument(message: String, argument: Option[(String, String)] = None)
      extends S3Error("InvalidArgument", 400, message):
    override def extraFields = argument.toSeq.flatMap((n, v) => Seq("ArgumentName" -> n, "ArgumentValue" -> v))

  final case class InvalidBucketAclWithObjectOwnership(
    message: String = "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting")
      extends S3Error("InvalidBucketAclWithObjectOwnership", 400, message)

  final case class InvalidBucketName(bucket: String, message: String = "The specified bucket is not valid.")
      extends S3Error("InvalidBucketName", 400, message):
    override def extraFields = Seq("BucketName" -> bucket)

  /** A signed `aws-chunked` chunk under 8 KiB that is not the last (`chunk` counts from 1). */
  final case class InvalidChunkSizeError(chunk: Int, badChunkSize: Long,
    message: String = "Only the last chunk is allowed to have a size less than 8192 bytes")
      extends S3Error("InvalidChunkSizeError", 403, message):
    override def extraFields = Seq("Chunk" -> chunk.toString, "BadChunkSize" -> badChunkSize.toString)

  final case class InvalidDigest(message: String = "The Content-MD5 you specified is not valid.")
      extends S3Error("InvalidDigest", 400, message)

  final case class InvalidPart(message: String = "One or more of the specified parts could not be found. The part may not have been uploaded, or the specified entity tag may not match the part's entity tag.")
      extends S3Error("InvalidPart", 400, message)

  final case class InvalidPartOrder(message: String = "The list of parts was not in ascending order. Parts must be ordered by part number.")
      extends S3Error("InvalidPartOrder", 400, message)

  final case class InvalidRange(
    rangeRequested: String,
    actualObjectSize: Long,
    message: String = "The requested range is not satisfiable")
      extends S3Error("InvalidRange", 416, message):
    override def extraFields = Seq("RangeRequested" -> rangeRequested, "ActualObjectSize" -> actualObjectSize.toString)

  final case class InvalidRequest(message: String) extends S3Error("InvalidRequest", 400, message)

  final case class InvalidTag(message: String) extends S3Error("InvalidTag", 400, message)

  final case class InvalidURI(message: String = "Couldn't parse the specified URI.")
      extends S3Error("InvalidURI", 400, message)

  final case class KeyTooLongError(size: Long, maxSizeAllowed: Long = 1024, message: String = "Your key is too long")
      extends S3Error("KeyTooLongError", 400, message):
    override def extraFields = Seq("Size" -> size.toString, "MaxSizeAllowed" -> maxSizeAllowed.toString)

  final case class MalformedACLError(
    message: String = "The XML you provided was not well-formed or did not validate against our published schema")
      extends S3Error("MalformedACLError", 400, message)

  final case class MalformedXML(message: String = "The XML you provided was not well-formed or did not validate against our published schema.")
      extends S3Error("MalformedXML", 400, message)

  final case class MalformedPolicy(message: String) extends S3Error("MalformedPolicy", 400, message)

  final case class MalformedTrailerError(message: String = "The request contained trailing data that was not well-formed or did not conform to our published schema.")
      extends S3Error("MalformedTrailerError", 400, message)

  final case class MetadataTooLarge(
    size: Long,
    maxSizeAllowed: Long,
    message: String = "Your metadata headers exceed the maximum allowed metadata size.")
      extends S3Error("MetadataTooLarge", 400, message):
    override def extraFields = Seq("Size" -> size.toString, "MaxSizeAllowed" -> maxSizeAllowed.toString)

  final case class MethodNotAllowed(
    method: String,
    resourceType: String,
    message: String = "The specified method is not allowed against this resource.")
      extends S3Error("MethodNotAllowed", 405, message):
    override def extraFields = Seq("Method" -> method, "ResourceType" -> resourceType)

  final case class MissingContentLength(message: String = "You must provide the Content-Length HTTP header.")
      extends S3Error("MissingContentLength", 411, message)

  final case class NoSuchBucket(bucket: String, message: String = "The specified bucket does not exist")
      extends S3Error("NoSuchBucket", 404, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class NoSuchBucketPolicy(bucket: String, message: String = "The bucket policy does not exist")
      extends S3Error("NoSuchBucketPolicy", 404, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class NoSuchCORSConfiguration(bucket: String, message: String = "The CORS configuration does not exist")
      extends S3Error("NoSuchCORSConfiguration", 404, message):
    override def extraFields = Seq("BucketName" -> bucket)

  /** `marker`: the id of the delete marker that is the key's current version, if one is, which the answer names. */
  final case class NoSuchKey(key: String, message: String = "The specified key does not exist.",
    marker: Option[String] = None)
      extends S3Error("NoSuchKey", 404, message):
    override def extraFields = Seq("Key" -> key)
    override def responseHeaders = marker.toSeq.flatMap(markerHeaders)

  final case class NoSuchVersion(key: String, versionId: String)
      extends S3Error("NoSuchVersion", 404, "The specified version does not exist."):
    override def extraFields = Seq("Key" -> key, "VersionId" -> versionId)

  /** A GET or HEAD of a delete marker by its id. */
  final case class DeleteMarkerRead(versionId: String, lastModified: java.time.Instant)
      extends S3Error("MethodNotAllowed", 405, "The specified method is not allowed against this resource."):
    override def responseHeaders = markerHeaders(versionId) :+ ("Last-Modified" -> HttpDate.format(lastModified))

  final case class IllegalVersioningConfiguration(message: String)
      extends S3Error("IllegalVersioningConfigurationException", 400, message)

  final case class InvalidRetentionPeriod(message: String = "The retention period is invalid.")
      extends S3Error("InvalidRetentionPeriod", 400, message)

  final case class InvalidBucketState(message: String = "The request is not valid for the current state of the bucket.")
      extends S3Error("InvalidBucketState", 409, message)

  final case class ObjectLockConfigurationNotFoundError(
    bucket: String,
    message: String = "Object Lock configuration does not exist for this bucket")
      extends S3Error("ObjectLockConfigurationNotFoundError", 404, message):
    override def extraFields = Seq("BucketName" -> bucket)

  /** A version that never had the retention or legal hold asked for. */
  final case class NoSuchObjectLockConfiguration(
    message: String = "The specified object does not have a ObjectLock configuration")
      extends S3Error("NoSuchObjectLockConfiguration", 404, message)

  final case class NoSuchLifecycleConfiguration(
    bucket: String,
    message: String = "The lifecycle configuration does not exist")
      extends S3Error("NoSuchLifecycleConfiguration", 404, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class OwnershipControlsNotFoundError(
    bucket: String,
    message: String = "The bucket ownership controls were not found")
      extends S3Error("OwnershipControlsNotFoundError", 404, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class NoSuchPublicAccessBlockConfiguration(
    bucket: String,
    message: String = "The public access block configuration was not found")
      extends S3Error("NoSuchPublicAccessBlockConfiguration", 404, message):
    override def extraFields = Seq("BucketName" -> bucket)

  final case class NoSuchUpload(
    uploadId: String,
    message: String = "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.")
      extends S3Error("NoSuchUpload", 404, message):
    override def extraFields = Seq("UploadId" -> uploadId)

  /** A GET or HEAD whose `If-None-Match` or `If-Modified-Since` held: `304` with the object's `ETag` (unquoted
    * here) and `Last-Modified`, and no body.
    */
  final case class NotModified(etag: String, lastModified: java.time.Instant)
      extends S3Error("NotModified", 304, "Not Modified"):
    override def responseHeaders =
      Seq("ETag" -> s"\"$etag\"", "Last-Modified" -> HttpDate.format(lastModified))

  final case class NotImplemented(message: String) extends S3Error("NotImplemented", 501, message)

  final case class PreconditionFailed(
    condition: String,
    message: String = "At least one of the pre-conditions you specified did not hold")
      extends S3Error("PreconditionFailed", 412, message):
    override def extraFields = Seq("Condition" -> condition)

  /** S3's `AccessDenied` for a presigned URL past its expiry: its `X-Amz-Expires` as sent, and when that was. */
  final case class RequestExpired(expiresSeconds: String, expires: String, serverTime: String)
      extends S3Error("AccessDenied", 403, "Request has expired"):
    override def extraFields =
      Seq("X-Amz-Expires" -> expiresSeconds, "Expires" -> expires, "ServerTime" -> serverTime)

  final case class RequestTimeTooSkewed(
    requestTime: String,
    serverTime: String,
    message: String = "The difference between the request time and the current time is too large.")
      extends S3Error("RequestTimeTooSkewed", 403, message):
    override def extraFields =
      Seq("RequestTime" -> requestTime, "ServerTime" -> serverTime, "MaxAllowedSkewMilliseconds" -> "900000")

  final case class SignatureDoesNotMatch(
    accessKeyId: String,
    stringToSign: String,
    signatureProvided: String,
    canonicalRequest: String,
    message: String = "The request signature we calculated does not match the signature you provided. Check your key and signing method.")
      extends S3Error("SignatureDoesNotMatch", 403, message):
    override def extraFields = Seq(
      "AWSAccessKeyId" -> accessKeyId,
      "StringToSign" -> stringToSign,
      "SignatureProvided" -> signatureProvided,
      "StringToSignBytes" -> spacedHex(stringToSign),
      "CanonicalRequest" -> canonicalRequest,
      "CanonicalRequestBytes" -> spacedHex(canonicalRequest))

  final case class XAmzContentSHA256Mismatch(
    clientComputed: String,
    s3Computed: String,
    message: String = "The provided 'x-amz-content-sha256' header does not match what was computed.")
      extends S3Error("XAmzContentSHA256Mismatch", 400, message):
    override def extraFields =
      Seq("ClientComputedContentSHA256" -> clientComputed, "S3ComputedContentSHA256" -> s3Computed)

  /** HTTP's date format (`Date`, `Last-Modified`), in GMT. */
  private[asyncs3] val HttpDate =
    java.time.format.DateTimeFormatter.ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", java.util.Locale.US)
      .withZone(java.time.ZoneOffset.UTC)

  /** The headers that say a delete marker answers, and which. */
  private def markerHeaders(versionId: String): Seq[(String, String)] =
    Seq("x-amz-delete-marker" -> "true", "x-amz-version-id" -> versionId)

  /** A byte string's bytes as two-digit lowercase hex separated by spaces, as AWS's `...Bytes` fields. */
  private def spacedHex(s: String): String = s.map(c => f"${c & 0xFF}%02x").mkString(" ")
