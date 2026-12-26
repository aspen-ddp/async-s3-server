package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.ByteRange
import org.scalatest.funsuite.AnyFunSuite

class RangeRequestSuite extends AnyFunSuite:

  private def r(h: String, size: Long) = RangeRequest.parse(h).map(_.resolve(size, h))

  test("first-last, first- and -suffix resolve within the object"):
    assert(r("bytes=0-4", 11).contains(Right(ByteRange(0, 4))))
    assert(r("bytes=4-", 11).contains(Right(ByteRange(4, 10))))
    assert(r("bytes=-7", 11).contains(Right(ByteRange(4, 10))))
    assert(r("bytes=3145728-5242880", 8388608).contains(Right(ByteRange(3145728, 5242880))))

  test("last past the end is clipped; a suffix longer than the object is all of it"):
    assert(r("bytes=5-100", 11).contains(Right(ByteRange(5, 10))))
    assert(r("bytes=-100", 11).contains(Right(ByteRange(0, 10))))

  test("unsatisfiable ranges are InvalidRange carrying the header and the size"):
    assert(r("bytes=40-50", 11).contains(Left(S3Error.InvalidRange("bytes=40-50", 11))))
    assert(r("bytes=11-", 11).contains(Left(S3Error.InvalidRange("bytes=11-", 11))))
    assert(r("bytes=-0", 11).contains(Left(S3Error.InvalidRange("bytes=-0", 11))))
    for h <- Seq("bytes=0-0", "bytes=-5", "bytes=40-50") do
      assert(r(h, 0).contains(Left(S3Error.InvalidRange(h, 0))), h)

  test("the unit is case-insensitive and spaces around the parts are allowed"):
    assert(RangeRequest.parse("Bytes = 1 - 2").contains(RangeRequest.FromTo(1, Some(2))))

  test("anything but one well-formed byte range is ignored"):
    for h <- Seq("", "bytes", "bytes=", "bytes=-", "bytes=a-b", "bytes=5-2", "bytes=0-1,3-4", "items=0-1",
        "bytes=0-99999999999999999999", "bytes=1--2", "bytes=+1-2") do
      assert(RangeRequest.parse(h).isEmpty, h)

  test("a copy source's range is first-last, both given"):
    assert(RangeRequest.parseCopySource("bytes=0-0").contains(ByteRange(0, 0)))
    assert(RangeRequest.parseCopySource("bytes=5-100").contains(ByteRange(5, 100)))
    for h <- Seq("", "0-2", "bytes=0", "bytes=5-", "bytes=-5", "bytes=3-2", "bytes=0-2,3-5", "bytes=0-bar",
        "bytes=0-99999999999999999999", "Bytes=0-5", "bytes = 0-5", "bytes= 0-5", "bytes=0 - 5", "bytes=0-5 ") do
      assert(RangeRequest.parseCopySource(h).isEmpty, h)
