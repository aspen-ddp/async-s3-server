package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Requester
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BypassGovernance, CopySource, DeleteCondition, ObjectLock,
  ObjectMetadata, ObjectTags, WritePrecondition}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.Locale

/** The rules between a request and the backend, over values: of the HTTP operations, which take them from headers, and
  * of callers that make a request without HTTP.
  */
object RequestRules:
  /** Besides the ASCII letters and digits, the characters of a header name (RFC 9110, section 5.6.2). */
  private val NameSymbols = "!#$%&'*+-.^_`|~"

  /** A key is 1 to `Router.MaxKeyBytes` bytes of UTF-8. One with an unpaired surrogate has no UTF-8 form: it is
    * `InvalidArgument`, as is the empty one.
    */
  def checkKey(key: String): Either[S3Error, Unit] =
    if key.isEmpty then Left(S3Error.InvalidArgument("The key is empty"))
    else if !UTF_8.newEncoder().canEncode(key) then
      Left(S3Error.InvalidArgument("The key holds an unpaired surrogate"))
    else
      val bytes = key.getBytes(UTF_8).length
      Either.cond(bytes <= Router.MaxKeyBytes, (), S3Error.KeyTooLongError(bytes, Router.MaxKeyBytes))

  /** The metadata as a PUT would store it: names lowercased, as `ObjectHeaders.metadata`. What no header can carry is
    * `InvalidArgument`: a user name that is no header name; in any value a control character other than a tab, a space
    * or tab at either end, or an unpaired surrogate; and a character above U+00FF in a content header's. A server
    * would fail to send such an object's headers, or send other values.
    */
  def metadata(asked: ObjectMetadata): Either[S3Error, ObjectMetadata] =
    def refused(what: String) = Left(S3Error.InvalidArgument(s"No header can carry $what"))
    def blank(c: Char) = c == ' ' || c == '\t'
    def breaks(value: String) = value.exists(c => (c < ' ' && c != '\t') || c == '\u007f') ||
      value.headOption.exists(blank) || value.lastOption.exists(blank) || !UTF_8.newEncoder().canEncode(value)
    val content = Seq(
      "Content-Type" -> asked.contentType,
      "Content-Encoding" -> asked.contentEncoding,
      "Content-Disposition" -> asked.contentDisposition,
      "Content-Language" -> asked.contentLanguage,
      "Cache-Control" -> asked.cacheControl,
      "Expires" -> asked.expires)
    content.collectFirst { case (n, Some(v)) if breaks(v) || v.exists(_ > '\u00ff') => s"this $n" }
      .orElse(asked.user.collectFirst { case (n, _) if !isName(n) => s"the metadata name '$n'" })
      .orElse(asked.user.collectFirst { case (n, v) if breaks(v) => s"the value of the metadata '$n'" }) match
      case Some(what) => refused(what)
      case None => stored(asked)

  /** `asked` as it is stored, whatever it holds: user names lowercased, in first-appearance order, the values of one
    * name joined with `,`, and `aws-chunked` taken out of `Content-Encoding`. `MetadataTooLarge` if the names and
    * values are over `ObjectHeaders.MaxUserMetadataBytes`.
    */
  private[s3] def stored(asked: ObjectMetadata): Either[S3Error, ObjectMetadata] =
    val user = scala.collection.mutable.LinkedHashMap.empty[String, String]
    for (name, value) <- asked.user do
      val key = name.toLowerCase(Locale.ROOT)
      user(key) = user.get(key).fold(value)(_ + "," + value)
    val size = user.iterator.map((k, v) => k.length + v.getBytes(UTF_8).length).sum
    val max = ObjectHeaders.MaxUserMetadataBytes
    if size > max then Left(S3Error.MetadataTooLarge(size, max))
    else
      Right(asked.copy(contentEncoding = asked.contentEncoding.flatMap(withoutAwsChunked), user = user.toVector))

  private def isName(name: String): Boolean =
    name.nonEmpty && name.forall(c => (c < 0x80 && c.isLetterOrDigit) || NameSymbols.contains(c))

  /** The value as received when it has no `aws-chunked` coding; else the other codings joined with `, `. */
  private def withoutAwsChunked(v: String): Option[String] =
    val all = v.split(',').iterator.map(_.trim).filter(_.nonEmpty).toSeq
    val codings = all.filterNot(_.equalsIgnoreCase("aws-chunked"))
    if codings.isEmpty then None
    else if codings.length == all.length then Some(v)
    else Some(codings.mkString(", "))

  /** The retention date a write asks for must be after `now`, and before the year 10000, else `InvalidArgument`.
    * `until` must be in whole milliseconds, as `ObjectRetention` keeps it: a caller with a finer `Instant` truncates it
    * first.
    */
  def checkLock(lock: ObjectLock, now: Instant): Either[S3Error, Unit] =
    lock.retention.map(_.until) match
      case Some(until) if !until.isBefore(LockDates.End) =>
        Left(S3Error.InvalidArgument("The retain until date must be before the year 10000"))
      case Some(until) if !until.isAfter(now) =>
        // A date before the year 1 has no form to be named in
        Left(S3Error.InvalidArgument("The retain until date must be in the future",
          Option.when(!until.isBefore(LockDates.First))(ObjectLockHeaders.RetainUntil -> LockDates.render(until))))
      case _ => Right(())

  /** The check of a write of `key`: the requester's rights (`Authorization.writing`), then the ACL asked for, then, if
    * it asks for a `lock`, that the bucket has Object Lock. `expectedOwners` are as for `Authorization.authorize`.
    */
  def ofPut(requester: Requester, bucket: String, key: String, precondition: Option[WritePrecondition],
    acl: Option[AskedAcl], tags: ObjectTags, lock: ObjectLock, expectedOwners: Seq[String] = Nil): Authorize =
    val rights = Authorization.authorizeAll(requester, Authorization.writing(precondition, acl, tags, lock), bucket,
      Some(key), expectedOwners)
    val taking = Authorization.alsoTaking(rights, acl, onObject = true)
    if lock == ObjectLock.None then taking else Authorization.alsoTakingLocks(taking)

  /** The check of a delete of `key`, or of the version of it that `versionId` names (`Authorization.deleting`). */
  def ofDelete(requester: Requester, bucket: String, key: String, versionId: Option[String],
    condition: Option[DeleteCondition], expectedOwners: Seq[String] = Nil): Authorize =
    val actions = Authorization.deleting(condition).map(Authorization.ofVersion(_, versionId))
    Authorization.authorizeAll(requester, actions, bucket, Some(key), expectedOwners)

  /** Whether a delete that `asked` to bypass governance does: only if the requester has the right to. */
  def bypass(requester: Requester, asked: Boolean): BypassGovernance =
    access => asked && Authorization.allows(requester, S3Action.BypassGovernanceRetention, access)

  /** A copy of `source` onto itself without new `metadata` is `InvalidRequest`, unless it names a version, which is how
    * an old one is restored.
    */
  def checkOntoItself(source: CopySource, bucket: String, key: String, metadata: Option[ObjectMetadata])
    : Either[S3Error, Unit] =
    Either.cond(
      metadata.isDefined || source.versionId.isDefined || source.bucket != bucket || source.key != key, (),
      S3Error.InvalidRequest("This copy request is illegal because it is trying to copy an object to itself " +
        "without changing the object's metadata."))
