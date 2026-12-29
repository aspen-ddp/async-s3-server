package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import java.time.Instant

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

/** Versions after (`afterKey`, `afterVersionId`), by key and then newest first; without `afterVersionId` after every
  * version of `afterKey`. Grouping, and skipping a group, as `ListObjectsRequest`. An `afterVersionId` counts only with
  * an `afterKey`; one that is no id is `InvalidArgument`. It need not name a version that is still there: the listing
  * goes on at the next older one. But for `null`: if the key's null version is gone, the key is listed from its newest
  * version. With an `afterVersionId` the group of `afterKey` is not skipped, as it is with `afterKey` alone: if
  * versions of it follow, its common prefix is listed again. A common prefix counts once towards `maxKeys` (0 to 1000;
  * 0 gives an empty page that is not truncated), each version once.
  */
final case class ListObjectVersionsRequest(authorize: Authorize, bucket: String, prefix: String = "",
  delimiter: Option[String] = None, afterKey: Option[String] = None, afterVersionId: Option[String] = None,
  maxKeys: Int = 1000)

/** A version of an object, or a delete marker. `isLatest`: it is the current version of its key */
enum ListedVersion:
  /** `info.versionId` is set, `null` in a bucket whose versioning was never set */
  case Object(info: ObjectInfo, isLatest: Boolean)
  case Marker(key: String, versionId: String, lastModified: Instant, owner: AccountId, isLatest: Boolean)

/** When `truncated`, `nextAfterKey` is the last key or common prefix returned and `nextAfterVersionId` the last
  * version's id (`None` if the page ended on a common prefix).
  */
final case class ListObjectVersionsResult(versions: Vector[ListedVersion], commonPrefixes: Vector[String],
  truncated: Boolean, nextAfterKey: Option[String], nextAfterVersionId: Option[String])
