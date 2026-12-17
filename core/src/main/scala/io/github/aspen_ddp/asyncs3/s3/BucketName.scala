package io.github.aspen_ddp.asyncs3.s3

/** S3's rules for a new bucket's name (general-purpose buckets): AWS's requirements as rgw enforces them, plus
  * AWS's reserved prefixes and suffixes.
  */
object BucketName:
  private val ReservedPrefixes = Seq("xn--", "sthree-", "amzn-s3-demo-")
  private val ReservedSuffixes = Seq("-s3alias", "--ol-s3", ".mrap", "--x-s3", "--table-s3")
  private val IpAddress = """\d+\.\d+\.\d+\.\d+""".r

  private def letterOrDigit(c: Char): Boolean = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')

  def validate(name: String): Either[S3Error.InvalidBucketName, Unit] =
    val valid =
      name.length >= 3 && name.length <= 63 &&
        name.forall(c => letterOrDigit(c) || c == '.' || c == '-') &&
        letterOrDigit(name.head) && letterOrDigit(name.last) &&
        !name.contains("..") && !name.contains(".-") && !name.contains("-.") &&
        !IpAddress.matches(name) &&
        !ReservedPrefixes.exists(name.startsWith) && !ReservedSuffixes.exists(name.endsWith)
    Either.cond(valid, (), S3Error.InvalidBucketName(name))
