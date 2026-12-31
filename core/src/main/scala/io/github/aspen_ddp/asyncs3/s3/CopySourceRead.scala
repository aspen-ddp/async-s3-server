package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Requester
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CopySource, ObjectInfo, ObjectTags}
import scala.concurrent.{ExecutionContext, Future}

/** One copy's read of `source`, which the requester must be allowed (`JudgedRead`), and whose bucket's owner must be
  * each of `expectedOwners`. `tags` are those that replace the source's, `None` if the copy takes them. The source's
  * info must be judged (`select`) before anything else is done with it, and the copy must not be answered unless
  * `isJudged`.
  */
final class CopySourceRead(requester: Requester, source: CopySource, tags: Option[ObjectTags],
  expectedOwners: Seq[String] = Nil):
  private val read = JudgedRead(requester, source.key, expectedOwners, versionId = source.versionId)

  /** The check of the source's bucket. */
  val authorize: Authorize = read.authorize

  /** What a copy of the whole source judges it by, in order: that the requester may read it, that they may take its
    * tags, `conditions`, and S3's limit on what one copy copies.
    */
  def select(info: ObjectInfo, conditions: ObjectInfo => Either[S3Error, Unit] = _ => Right(()))
    : Either[S3Error, Unit] =
    for
      _ <- found(info)
      _ <- mayTakeTags(info)
      _ <- conditions(info)
      _ <- CopySourceRead.checkSize(info.size, ObjectOperations.MaxPutBytes)
    yield ()

  /** `JudgedRead.found`, alone for a copy of a part of the source. */
  private[s3] def found(info: ObjectInfo): Either[S3Error, Unit] = read.found(info)

  /** `copying`, which reads the source: a missing one is hidden as `JudgedRead.hiding` says, and a delete marker named
    * by its id is `InvalidRequest`.
    */
  def reading[T](copying: => Future[T])(using ExecutionContext): Future[T] =
    read.hiding(copying).recoverWith:
      case _: S3Error.DeleteMarkerRead => Future.failed(S3Error.InvalidRequest(
        "The source of a copy request may not specifically refer to a delete marker by version id."))

  /** Whether a copy may have the tags of `info`: always if it replaces the source's, else only if there are none or the
    * requester may read them. Of the source, before the copy; and of the copy, whose backend may not have asked. Only
    * for a requester found to be allowed the object itself, as the refusal tells that it has tags.
    */
  def mayTakeTags(info: ObjectInfo): Either[S3Error, Unit] =
    def needed = Authorization.ofVersion(S3Action.GetObjectTagging, source.versionId).name
    Either.cond(tags.isDefined || info.tags.isEmpty || read.maySeeTags, (), S3Error.AccessDenied(
      s"Access Denied: the source has tags, which you may not read ($needed). To copy it without them, send " +
        "x-amz-tagging-directive: REPLACE."))

  /** As `JudgedRead.isJudged`. */
  def isJudged: Boolean = read.isJudged

object CopySourceRead:
  /** `InvalidRequest` for more than `max` bytes of a source. */
  private[s3] def checkSize(size: Long, max: Long): Either[S3Error, Unit] =
    Either.cond(size <= max, (), S3Error.InvalidRequest(
      s"The specified copy source is larger than the maximum allowable size for a copy source: $max"))
