package io.github.aspen_ddp.asyncs3.s3

import org.scalatest.funsuite.AnyFunSuite

class BucketNameSuite extends AnyFunSuite:

  test("valid names"):
    for n <- Seq("abc", "a" * 63, "my.bucket-1", "0abc", "a-b", "1.2.3", "a.b.c.d.e") do
      assert(BucketName.validate(n) == Right(()), n)

  test("invalid names are InvalidBucketName naming the bucket"):
    for n <- Seq("ab", "a" * 64, "Abc", "a_b", "-abc", "abc-", ".abc", "abc.", "a..b", "a.-b", "a-.b", "ab c",
        "abç", "192.168.5.123", "xn--abc", "sthree-abc", "amzn-s3-demo-abc", "abc-s3alias", "abc--ol-s3",
        "abc.mrap", "abc--x-s3", "abc--table-s3") do
      assert(BucketName.validate(n) == Left(S3Error.InvalidBucketName(n)), n)
