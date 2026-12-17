package io.github.aspen_ddp.asyncs3.body

/** Joins CRCs: the CRC of `a ++ b` from the CRCs of `a` and `b` and the length of `b`, without the bytes. Used for
  * full-object checksums of multipart uploads. This is zlib's `crc32_combine` (applying the operator of `lengthB`
  * zero bytes by repeated squaring over GF(2)), for the reflected CRCs S3 uses whose initial value and final xor
  * are all ones: CRC32, CRC32C and CRC64NVME. Digests are big-endian, as [[ChecksumAlgorithm]] produces them.
  */
object CrcCombine:

  def combine(algorithm: ChecksumAlgorithm, crcA: Array[Byte], crcB: Array[Byte], lengthB: Long): Array[Byte] =
    val (width, poly) = algorithm match
      case ChecksumAlgorithm.CRC32 => (32, 0xEDB88320L)
      case ChecksumAlgorithm.CRC32C => (32, 0x82F63B78L)
      case ChecksumAlgorithm.CRC64NVME => (64, 0x9A6C9329AC4BC9B5L)
      case other => throw IllegalArgumentException(s"${other.name} is not a CRC that combines")
    require(crcA.length == width / 8 && crcB.length == width / 8, "digest length does not match the algorithm")
    require(lengthB >= 0, s"negative length: $lengthB")
    val result = combine(width, poly, toLong(crcA), toLong(crcB), lengthB)
    Array.tabulate(width / 8)(i => (result >>> (8 * (width / 8 - 1 - i))).toByte)

  private def toLong(bytes: Array[Byte]): Long = bytes.foldLeft(0L)((acc, b) => (acc << 8) | (b & 0xFFL))

  private def times(mat: Array[Long], vector: Long): Long =
    var sum = 0L
    var vec = vector
    var i = 0
    while vec != 0 do
      if (vec & 1) != 0 then sum ^= mat(i)
      vec >>>= 1
      i += 1
    sum

  private def square(target: Array[Long], mat: Array[Long]): Unit =
    for n <- mat.indices do target(n) = times(mat, mat(n))

  private def combine(width: Int, poly: Long, crcA: Long, crcB: Long, lengthB: Long): Long =
    if lengthB == 0 then crcA
    else
      val odd = new Array[Long](width)
      val even = new Array[Long](width)
      // The operator for one zero bit, then squared to two and four bits.
      odd(0) = poly
      for n <- 1 until width do odd(n) = 1L << (n - 1)
      square(even, odd)
      square(odd, even)
      var crc = crcA
      var len = lengthB
      var done = false
      // Each pass squares the operator to the next power of two bytes and applies it where `len` has a one bit.
      while !done do
        square(even, odd)
        if (len & 1) != 0 then crc = times(even, crc)
        len >>>= 1
        if len == 0 then done = true
        else
          square(odd, even)
          if (len & 1) != 0 then crc = times(odd, crc)
          len >>>= 1
          if len == 0 then done = true
      crc ^ crcB
