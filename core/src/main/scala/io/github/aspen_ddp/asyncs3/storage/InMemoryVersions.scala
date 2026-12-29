package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import java.util.concurrent.ThreadLocalRandom
import scala.collection.mutable

/** The versions of a bucket's objects, newest first under each key, the newest being the current one. A version without
  * `content` is a delete marker. `ordinal` counts the writes, so it falls from the newest version to the oldest.
  * `noncurrentSince` is when another became current in its place, `None` for the current
  * one. Ids are never used again. Not thread safe: its bucket's lock guards it.
  */
private[storage] final class InMemoryVersions[A]:
  final case class Version(id: String, content: Option[A], millis: Long, owner: AccountId,
    noncurrentSince: Option[Long], ordinal: Long)

  /** No key has an empty list */
  private val keys = mutable.TreeMap.empty[String, List[Version]](using Listing.Utf8Order)
  private var count = 0L

  def current(key: String): Option[Version] = keys.get(key).map(_.head)

  def find(key: String, id: String): Option[Version] = keys.get(key).flatMap(_.find(_.id == id))

  /** Makes `content` the current version of `key`. With `state` `Enabled` it gets an id of its own, else it is the null
    * version, and the one `key` had, current or not, is gone. Every other version stays.
    */
  def write(key: String, content: Option[A], owner: AccountId, millis: Long, state: Option[BucketVersioning]): Version =
    count += 1
    val id = if state.contains(BucketVersioning.Enabled) then newId(count) else VersionIds.Null
    val made = Version(id, content, millis, owner, None, count)
    val older = keys.getOrElse(key, Nil).filterNot(v => id == VersionIds.Null && v.id == id) match
      case newest :: rest if newest.noncurrentSince.isEmpty => newest.copy(noncurrentSince = Some(millis)) :: rest
      case others => others
    keys(key) = made :: older
    made

  /** Removes the version `id` of `key`, if there is one. If it was current, the newest of the others becomes current.
    */
  def remove(key: String, id: String): Option[Version] =
    find(key, id).map: removed =>
      keys(key).filterNot(_.id == id) match
        case Nil => keys.remove(key)
        case newest :: rest => keys(key) = newest.copy(noncurrentSince = None) :: rest
      removed

  /** Changes the content of the version `id` of `key`, which must be there, where it is */
  def replace(key: String, id: String, content: A): Unit =
    keys(key) = keys(key).map(v => if v.id == id then v.copy(content = Some(content)) else v)

  /** The keys from `key` on, in `Listing.Utf8Order`, each with its versions */
  def iteratorFrom(key: String): Iterator[(String, List[Version])] = keys.iteratorFrom(key)

  def isEmpty: Boolean = keys.isEmpty

  /** Those of `versions`, a key's, that are older than the one `id`, a version id, names. An id of its own tells its
    * place, so its version need not be there any more. The null version's does not: if it is gone, all of them.
    */
  def olderThan(versions: List[Version], id: String): List[Version] =
    if id == VersionIds.Null then
      versions.dropWhile(_.id != id) match
        case _ :: older => older
        case Nil => versions
    else
      val ordinal = java.lang.Long.parseUnsignedLong(id.take(16), 16)
      versions.dropWhile(v => java.lang.Long.compareUnsigned(v.ordinal, ordinal) >= 0)

  /** The ordinal first, so that no id comes twice; then randomness, so that none can be guessed from another */
  private def newId(ordinal: Long): String = f"$ordinal%016x${ThreadLocalRandom.current().nextLong()}%016x"
