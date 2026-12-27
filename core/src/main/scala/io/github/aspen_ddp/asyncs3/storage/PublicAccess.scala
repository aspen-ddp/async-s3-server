package io.github.aspen_ddp.asyncs3.storage

/** Literal text, or with `prefix` everything that starts with it. */
final case class KeyPattern(text: String, prefix: Boolean):
  def matches(s: String): Boolean = if prefix then s.startsWith(text) else s == text

/** What a bucket's policy gives everyone: reading the objects whose keys match `read`; with `listAll` listing whatever
  * the prefix, else listing those prefixes that match `listPrefixes`; with `location`, the bucket's location; and
  * reading the tags of the objects whose keys match `readTags`, and the attributes of those that match
  * `readAttributes`, neither of which `read` gives.
  */
final case class PublicRules(
  read: Vector[KeyPattern] = Vector.empty,
  listAll: Boolean = false,
  listPrefixes: Vector[KeyPattern] = Vector.empty,
  location: Boolean = false,
  readTags: Vector[KeyPattern] = Vector.empty,
  readAttributes: Vector[KeyPattern] = Vector.empty):
  def isEmpty: Boolean = read.isEmpty && !listAll && listPrefixes.isEmpty && !location && readTags.isEmpty &&
    readAttributes.isEmpty

object PublicRules:
  /** Nothing: what a bucket without a policy gives. */
  val None: PublicRules = PublicRules()

/** A bucket's policy. `text` is the document as it was put; `rules` is all that it says. */
final case class BucketPolicy(text: String, rules: PublicRules)

/** The four settings of a bucket's public access block. */
final case class PublicAccessBlock(
  blockPublicAcls: Boolean = false,
  ignorePublicAcls: Boolean = false,
  blockPublicPolicy: Boolean = false,
  restrictPublicBuckets: Boolean = false)

object PublicAccessBlock:
  val All: PublicAccessBlock = PublicAccessBlock(true, true, true, true)
