package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Requester}
import io.github.aspen_ddp.asyncs3.storage.*
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

/** A copy's read of its source, whether HTTP's or not. */
class CopySourceReadSuite extends AnyFunSuite:
  given ExecutionContext = ExecutionContext.global

  private val Owner = AccountId.hashOf("owner")
  private val Other = AccountId.hashOf("other")

  private val Private = BucketAccess(Owner)
  /** Everyone may read every object, and neither list nor see tags. */
  private val ReadOnly = Private.copy(publicRules = PublicRules(read = Vector(KeyPattern("", prefix = true))))

  private val Tags = ObjectTags.of(Seq("a" -> "b")).fold(throw _, identity)
  private val TooLarge = (5L << 30) + 1

  private def info(size: Long = 3, tags: ObjectTags = ObjectTags.Empty): ObjectInfo =
    ObjectInfo("k", size, "abc", Instant.parse("2026-12-06T08:09:10Z"), Owner, tags = tags)

  private def read(requester: Requester, access: BucketAccess, replaced: Option[ObjectTags] = None,
    versionId: Option[String] = None): CopySourceRead =
    val source = CopySourceRead(requester, CopySource("bucket", "k", versionId), replaced)
    source.authorize(access)
    source

  private def failure(source: CopySourceRead, error: S3Error): Throwable =
    Await.result(source.reading(Future.failed[Unit](error)).failed, 5.seconds)

  test("a missing source is AccessDenied for who may not list and NoSuchKey for who may"):
    val missing = S3Error.NoSuchKey("k")
    assert(failure(read(Other, ReadOnly), missing) == S3Error.AccessDenied())
    assert(failure(read(Owner, Private), missing) == missing)
    // Thrown, not failed
    assert(Await.result(read(Other, ReadOnly).reading[Unit](throw missing).failed, 5.seconds) ==
      S3Error.AccessDenied())

  test("DeleteMarkerRead becomes InvalidRequest"):
    val marker = S3Error.DeleteMarkerRead("v", Instant.parse("2026-12-06T08:09:10Z"))
    assert(failure(read(Owner, Private, versionId = Some("v")), marker).isInstanceOf[S3Error.InvalidRequest])
    assert(failure(read(Other, ReadOnly, versionId = Some("v")), marker) == S3Error.AccessDenied())

  test("tags without the right are AccessDenied unless replaced"):
    val tagged = info(tags = Tags)
    val copying = read(Other, ReadOnly)
    assert(copying.select(tagged).left.exists(_.isInstanceOf[S3Error.AccessDenied]))
    assert(copying.mayTakeTags(tagged).left.exists(_.getMessage.contains("s3:GetObjectTagging")))
    assert(copying.select(info()) == Right(()))
    assert(read(Other, ReadOnly, replaced = Some(ObjectTags.Empty)).select(tagged) == Right(()))
    assert(read(Owner, Private).select(tagged) == Right(()))

  test("a source over 5 GiB is InvalidRequest"):
    val source = read(Owner, Private)
    assert(source.select(info(size = 5L << 30)) == Right(()))
    assert(source.select(info(size = TooLarge)).left.exists(_.isInstanceOf[S3Error.InvalidRequest]))

  test("conditions is judged after the tags and before the size"):
    val failed = S3Error.PreconditionFailed("x-amz-copy-source-if-match")
    var judged = 0
    def conditions(seen: ObjectInfo): Either[S3Error, Unit] =
      judged += 1
      Left(failed)
    assert(read(Other, ReadOnly).select(info(TooLarge, Tags), conditions).left
      .exists(_.isInstanceOf[S3Error.AccessDenied]))
    assert(judged == 0)
    assert(read(Owner, Private).select(info(TooLarge, Tags), conditions) == Left(failed))
    assert(judged == 1)

  test("nothing of the source is judged for who may not read it"):
    val source = read(Other, Private)
    var judged = false
    assert(source.select(info(TooLarge, Tags), _ => { judged = true; Right(()) }) == Left(S3Error.AccessDenied()))
    assert(!judged && !source.isJudged)

  test("another expected owner of the source's bucket refuses"):
    val source = CopySourceRead(Owner, CopySource("bucket", "k"), None, Seq(Other.toString))
    assert(source.authorize(Private) == Left(S3Error.AccessDenied()))
    assert(!source.isJudged)
    val expected = CopySourceRead(Owner, CopySource("bucket", "k"), None, Seq(Owner.toString))
    assert(expected.authorize(Private) == Right(()))
    assert(expected.isJudged)
