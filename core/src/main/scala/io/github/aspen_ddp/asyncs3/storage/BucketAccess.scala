package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error

/** A right to a whole bucket, granted to an account that does not own it. `Write` does not include `Read`. */
enum Permission:
  case Read, Write

/** Who has access to a bucket: its owner, who may do everything, and the accounts granted rights in it. */
final case class BucketAccess(owner: AccountId, grants: Map[AccountId, Set[Permission]] = Map.empty)

/** The core's check of a request, which a backend calls on the bucket it is about to use ([[StorageBackend]] says
  * when): `Left` refuses the request. It is pure, and may be called repeatedly.
  */
type Authorize = BucketAccess => Either[S3Error, Unit]

object Authorize:
  /** Refuses nothing: for tests, and for the lookup of a bucket's CORS rules for a browser, which has no account. */
  val Always: Authorize = _ => Right(())
