package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error

/** A right to a whole bucket, granted to an account that does not own it. `Write` does not include `Read`. */
enum Permission:
  case Read, Write

/** Who has access to a bucket: its owner, who may do everything, the accounts granted rights in it, and everyone, by
  * the `publicRules` of its policy and by its `acl`, as far as its public access block, if it has one, lets them.
  * `ownership` is its Object Ownership setting, `None` if it has none, and says whether ACLs count at all.
  * `objectLock` says whether Object Lock is on.
  */
final case class BucketAccess(
  owner: AccountId,
  grants: Map[AccountId, Set[Permission]] = Map.empty,
  publicRules: PublicRules = PublicRules.None,
  block: Option[PublicAccessBlock] = None,
  acl: CannedAcl = CannedAcl.Private,
  ownership: Option[ObjectOwnership] = Some(ObjectOwnership.BucketOwnerEnforced),
  objectLock: Boolean = false):
  def aclsEnabled: Boolean = !ownership.contains(ObjectOwnership.BucketOwnerEnforced)

/** The core's check of a request, which a backend calls on the bucket it is about to use ([[StorageBackend]] says
  * when): `Left` refuses the request. It is pure, and may be called repeatedly. A read's `Right` may leave the read to
  * the object's ACL, so it is not yet a pass: the object's info must be shown to `select` (`selectSource` for a copy's
  * source) again after any later call of the read's `authorize` in the same request, or the answer is refused.
  */
type Authorize = BucketAccess => Either[S3Error, Unit]

object Authorize:
  /** Refuses nothing: for tests, and for the lookup of a bucket's CORS rules for a browser, which has no account. */
  val Always: Authorize = _ => Right(())
