package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.*
import scala.concurrent.Future

/** `inner`, but for reads, whose `authorize` (a copy's `authorizeSource`) sees `access` in place of the bucket's own.
  * UploadPartCopy is the default, which reads its source by `getObject`.
  */
class JudgedBackend(inner: InMemoryBackend, access: BucketAccess) extends StorageBackend:
  export inner.{copyObject as _, getObject as _, headBucket as _, headObject as _, listObjects as _, *}

  private def seen(authorize: Authorize): Authorize = _ => authorize(access)

  override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
    inner.copyObject(request.copy(authorizeSource = seen(request.authorizeSource)))
  def getObject(request: GetObjectRequest): Future[ObjectData] =
    inner.getObject(request.copy(authorize = seen(request.authorize)))
  def headBucket(request: HeadBucketRequest): Future[BucketInfo] =
    inner.headBucket(request.copy(authorize = seen(request.authorize)))
  def headObject(request: HeadObjectRequest): Future[ObjectInfo] =
    inner.headObject(request.copy(authorize = seen(request.authorize)))
  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] =
    inner.listObjects(request.copy(authorize = seen(request.authorize)))

object JudgedBackend:
  private val Someone = AccountId.hashOf("someone")
  private val ReadAll = Vector(KeyPattern("", prefix = true))

  /** A bucket of someone else's whose policy gives everyone `rules`. */
  def public(rules: PublicRules): BucketAccess = BucketAccess(Someone, publicRules = rules)

  /** Everyone may read every object, and list nothing. */
  val ReadOnly: BucketAccess = public(PublicRules(read = ReadAll))

  /** Everyone may read and list every object. */
  val Listed: BucketAccess = public(PublicRules(read = ReadAll, listAll = true))

  /** What gives `account` every object of a bucket, by name, and whether it is then told that `missing` is missing. */
  def readers(account: AccountId, missing: String): Seq[(String, BucketAccess, Boolean)] = Seq(
    ("owner", BucketAccess(account), true),
    ("read grant", BucketAccess(Someone, Map(account -> Set(Permission.Read))), true),
    ("read by everyone", ReadOnly, false),
    ("write grant, read by everyone", ReadOnly.copy(grants = Map(account -> Set(Permission.Write))), false),
    ("listing of all", Listed, true),
    ("listing of the key's prefix",
      public(PublicRules(read = ReadAll, listPrefixes = Vector(KeyPattern(missing.dropRight(1), prefix = true)))),
      true),
    ("listing of another prefix",
      public(PublicRules(read = ReadAll, listPrefixes = Vector(KeyPattern("other/", prefix = true)))), false))
