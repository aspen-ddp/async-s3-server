package io.github.aspen_ddp.asyncs3.storage

/** Whether a bucket keeps the versions of its objects. One whose versioning was never set is neither: S3 has no way
  * back to that.
  */
enum BucketVersioning:
  case Enabled, Suspended

object VersionIds:
  /** How the null version is named */
  val Null = "null"

final case class GetBucketVersioningRequest(authorize: Authorize, bucket: String)

/** `versioning` replaces the setting the bucket had. */
final case class PutBucketVersioningRequest(authorize: Authorize, bucket: String, versioning: BucketVersioning)
