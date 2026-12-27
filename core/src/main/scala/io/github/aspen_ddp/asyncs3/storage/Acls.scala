package io.github.aspen_ddp.asyncs3.storage

/** The ACLs served, by their canned names: `private`, `public-read` and `authenticated-read`. */
enum CannedAcl:
  case Private, PublicRead, AuthenticatedRead

/** A bucket's Object Ownership setting, by its name in S3. Only `BucketOwnerEnforced` turns ACLs off. */
enum ObjectOwnership(val name: String):
  case BucketOwnerEnforced extends ObjectOwnership("BucketOwnerEnforced")
  case BucketOwnerPreferred extends ObjectOwnership("BucketOwnerPreferred")
  case ObjectWriter extends ObjectOwnership("ObjectWriter")

/** `bucketOwnerFullControl`: the write carried bucket-owner-full-control. PutObjectAcl never changes it. */
final case class ObjectAcl(canned: CannedAcl = CannedAcl.Private, bucketOwnerFullControl: Boolean = false)
