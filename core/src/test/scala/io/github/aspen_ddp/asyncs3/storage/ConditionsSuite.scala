package io.github.aspen_ddp.asyncs3.storage

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

/** The checks of write preconditions and delete conditions, which every backend uses. */
class ConditionsSuite extends AnyFunSuite:

  private val existing = ObjectInfo("k", 3, "abc", Instant.parse("2026-12-06T08:09:10.123Z"), AccountId.hashOf("o"))

  test("IfNoneMatch: proceeds over nothing, 412 over an object"):
    assert(WritePrecondition.IfNoneMatch.check("k", None) == Right(()))
    assert(WritePrecondition.IfNoneMatch.check("k", Some(existing)) ==
      Left(S3Error.PreconditionFailed("If-None-Match")))

  test("IfMatch: the ETag or *, 412 for another, NoSuchKey over nothing"):
    for tag <- Seq("abc", "*") do assert(WritePrecondition.IfMatch(tag).check("k", Some(existing)) == Right(()))
    assert(WritePrecondition.IfMatch("x").check("k", Some(existing)) == Left(S3Error.PreconditionFailed("If-Match")))
    for tag <- Seq("abc", "*") do
      assert(WritePrecondition.IfMatch(tag).check("k", None) == Left(S3Error.NoSuchKey("k")))

  test("DeleteCondition: every condition set must hold; times compare at whole seconds"):
    val time = Instant.parse("2026-12-06T08:09:10Z")
    assert(DeleteCondition(Some("abc"), Some(time), Some(3)).check(existing) == Right(()))
    assert(DeleteCondition(Some("*")).check(existing) == Right(()))
    assert(DeleteCondition(Some("")).check(existing) == Left(S3Error.PreconditionFailed("If-Match")))
    assert(DeleteCondition(lastModified = Some(time.plusSeconds(1))).check(existing) ==
      Left(S3Error.PreconditionFailed("x-amz-if-match-last-modified-time")))
    assert(DeleteCondition(Some("abc"), size = Some(4)).check(existing) ==
      Left(S3Error.PreconditionFailed("x-amz-if-match-size")))

  test("DeleteCondition: an empty one is refused, as no condition is None"):
    assertThrows[IllegalArgumentException](DeleteCondition())
