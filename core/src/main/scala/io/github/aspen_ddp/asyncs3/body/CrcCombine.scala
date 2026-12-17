package io.github.aspen_ddp.asyncs3.body

/** Joins CRCs: the CRC of `a ++ b` from the CRCs of `a` and `b` and the length of `b`, without the bytes. Used for
  * full-object checksums of multipart uploads. This is zlib's (1.2.12+) `crc32_combine`: multiply `crc(a)` by
  * x^(8 * lengthB) modulo the polynomial, from a table of x^(2^k) built once per algorithm, so a combine costs a few
  * polynomial multiplications whatever the length. It holds for the reflected CRCs S3 uses whose initial value and
  * final xor are all ones: CRC32, CRC32C and CRC64NVME. Digests are big-endian, as [[ChecksumAlgorithm]] gives them.
  */
object CrcCombine:

  /** A reflected CRC: bit `width - 1` is x^0. `powers(k)` is x^(2^k) mod the polynomial. */
  private final class Crc(val width: Int, poly: Long):
    private val top = 1L << (width - 1)

    /** `a * b` modulo the polynomial. */
    def multiply(a: Long, b0: Long): Long =
      var m = top
      var b = b0
      var p = 0L
      var done = false
      while !done do
        if (a & m) != 0 then
          p ^= b
          if (a & (m - 1)) == 0 then done = true
        if !done then
          m >>>= 1
          if m == 0 then done = true
          b = if (b & 1) != 0 then (b >>> 1) ^ poly else b >>> 1
      p

    // x^(2^k) for k up to 3 + 64: enough for any bit count of a Long byte length.
    private val powers: Array[Long] =
      val t = new Array[Long](68)
      t(0) = top >>> 1 // x^1
      for k <- 1 until t.length do t(k) = multiply(t(k - 1), t(k - 1))
      t

    /** x^(n * 2^k) mod the polynomial. */
    def xPower(n0: Long, k0: Int): Long =
      var p = top // x^0
      var n = n0
      var k = k0
      while n != 0 do
        if (n & 1) != 0 then p = multiply(powers(k), p)
        n >>>= 1
        k += 1
      p

  private lazy val Crc32 = Crc(32, 0xEDB88320L)
  private lazy val Crc32c = Crc(32, 0x82F63B78L)
  private lazy val Crc64Nvme = Crc(64, 0x9A6C9329AC4BC9B5L)

  def combine(algorithm: ChecksumAlgorithm, crcA: Array[Byte], crcB: Array[Byte], lengthB: Long): Array[Byte] =
    val crc = algorithm match
      case ChecksumAlgorithm.CRC32 => Crc32
      case ChecksumAlgorithm.CRC32C => Crc32c
      case ChecksumAlgorithm.CRC64NVME => Crc64Nvme
      case other => throw IllegalArgumentException(s"${other.name} is not a CRC that combines")
    val bytes = crc.width / 8
    require(crcA.length == bytes && crcB.length == bytes, "digest length does not match the algorithm")
    require(lengthB >= 0, s"negative length: $lengthB")
    // x^(8 * lengthB) = x^(lengthB * 2^3).
    val result = crc.multiply(crc.xPower(lengthB, 3), toLong(crcA)) ^ toLong(crcB)
    Array.tabulate(bytes)(i => (result >>> (8 * (bytes - 1 - i))).toByte)

  private def toLong(bytes: Array[Byte]): Long = bytes.foldLeft(0L)((acc, b) => (acc << 8) | (b & 0xFFL))
