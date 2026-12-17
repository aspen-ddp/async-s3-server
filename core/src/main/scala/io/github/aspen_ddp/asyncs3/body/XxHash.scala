package io.github.aspen_ddp.asyncs3.body

import java.lang.Long.rotateLeft
import java.nio.ByteBuffer

/** xxHash (https://github.com/Cyan4973/xxHash), seed 0, streaming: XXH64, and XXH3 with its default secret in its 64-
  * and 128-bit forms. A port of the reference's scalar code paths. Digests are the canonical big-endian form, as S3's
  * `XXHASH64`, `XXHASH3` and `XXHASH128` checksums carry them.
  */
private[body] object XxHash:

  inline val P32_1 = 0x9E3779B1L
  inline val P32_2 = 0x85EBCA77L
  inline val P32_3 = 0xC2B2AE3DL
  inline val P64_1 = 0x9E3779B185EBCA87L
  inline val P64_2 = 0xC2B2AE3D27D4EB4FL
  inline val P64_3 = 0x165667B19E3779F9L
  inline val P64_4 = 0x85EBCA77C2B2AE63L
  inline val P64_5 = 0x27D4EB2F165667C5L
  inline val MX1 = 0x165667919E3779F9L
  inline val MX2 = 0x9FB21C651E98DF25L

  def readLE64(b: Array[Byte], i: Int): Long =
    (b(i) & 0xFFL) | (b(i + 1) & 0xFFL) << 8 | (b(i + 2) & 0xFFL) << 16 | (b(i + 3) & 0xFFL) << 24 |
      (b(i + 4) & 0xFFL) << 32 | (b(i + 5) & 0xFFL) << 40 | (b(i + 6) & 0xFFL) << 48 | (b(i + 7) & 0xFFL) << 56

  def readLE32(b: Array[Byte], i: Int): Long =
    (b(i) & 0xFFL) | (b(i + 1) & 0xFFL) << 8 | (b(i + 2) & 0xFFL) << 16 | (b(i + 3) & 0xFFL) << 24

  def bigEndian(values: Long*): Array[Byte] =
    val out = ByteBuffer.allocate(8 * values.length)
    values.foreach(out.putLong)
    out.array()

  /** The high 64 bits of the unsigned 128-bit product. */
  def multiplyHighUnsigned(a: Long, b: Long): Long =
    Math.multiplyHigh(a, b) + ((a >> 63) & b) + ((b >> 63) & a)

  def mul128Fold64(a: Long, b: Long): Long = (a * b) ^ multiplyHighUnsigned(a, b)

  def xxh64Avalanche(h0: Long): Long =
    var h = h0
    h ^= h >>> 33
    h *= P64_2
    h ^= h >>> 29
    h *= P64_3
    h ^ (h >>> 32)

  def xxh3Avalanche(h0: Long): Long =
    var h = h0 ^ (h0 >>> 37)
    h *= MX1
    h ^ (h >>> 32)

  def rrmxmx(h0: Long, len: Long): Long =
    var h = h0 ^ rotateLeft(h0, 49) ^ rotateLeft(h0, 24)
    h *= MX2
    h ^= (h >>> 35) + len
    h *= MX2
    h ^ (h >>> 28)

  /** The 192-byte default secret. */
  val Secret: Array[Byte] = Array(
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
  ).map(_.toByte)

  inline val SecretSize = 192
  inline val SecretSizeMin = 136
  inline val StripeLen = 64
  inline val ConsumeRate = 8
  inline val MidsizeMax = 240
  inline val BufferSize = 256
  /** `secretLimit`: the last stripe's secret offset. */
  inline val SecretLimit = SecretSize - StripeLen
  inline val StripesPerBlock = SecretLimit / ConsumeRate

  def secret64(i: Int): Long = readLE64(Secret, i)

/** XXH64, seed 0. */
final class XxHash64Digest extends ChecksumDigest:
  import XxHash.*

  private var v1 = P64_1 + P64_2
  private var v2 = P64_2
  private var v3 = 0L
  private var v4 = -P64_1
  private val buffer = new Array[Byte](32)
  private var buffered = 0
  private var total = 0L

  private def round(acc: Long, input: Long): Long = rotateLeft(acc + input * P64_2, 31) * P64_1

  private def stripe(b: Array[Byte], i: Int): Unit =
    v1 = round(v1, readLE64(b, i))
    v2 = round(v2, readLE64(b, i + 8))
    v3 = round(v3, readLE64(b, i + 16))
    v4 = round(v4, readLE64(b, i + 24))

  def update(buf: ByteBuffer): Unit =
    val b = buf.duplicate()
    val bytes = new Array[Byte](b.remaining())
    b.get(bytes)
    total += bytes.length
    var i = 0
    if buffered > 0 then
      val n = math.min(32 - buffered, bytes.length)
      System.arraycopy(bytes, 0, buffer, buffered, n)
      buffered += n
      i = n
      if buffered == 32 then
        stripe(buffer, 0)
        buffered = 0
    while bytes.length - i >= 32 do
      stripe(bytes, i)
      i += 32
    if i < bytes.length then
      System.arraycopy(bytes, i, buffer, 0, bytes.length - i)
      buffered = bytes.length - i

  def result(): Array[Byte] =
    def merge(h: Long, v: Long): Long = (h ^ round(0, v)) * P64_1 + P64_4
    var h =
      if total >= 32 then
        merge(merge(merge(merge(
          rotateLeft(v1, 1) + rotateLeft(v2, 7) + rotateLeft(v3, 12) + rotateLeft(v4, 18), v1), v2), v3), v4)
      else P64_5
    h += total
    var i = 0
    while buffered - i >= 8 do
      h ^= round(0, readLE64(buffer, i))
      h = rotateLeft(h, 27) * P64_1 + P64_4
      i += 8
    if buffered - i >= 4 then
      h ^= readLE32(buffer, i) * P64_1
      h = rotateLeft(h, 23) * P64_2 + P64_3
      i += 4
    while i < buffered do
      h ^= (buffer(i) & 0xFFL) * P64_5
      h = rotateLeft(h, 11) * P64_1
      i += 1
    bigEndian(xxh64Avalanche(h))

/** XXH3 with the default secret and seed 0: the 64-bit hash, or the 128-bit one when `wide`. */
final class Xxh3Digest(wide: Boolean) extends ChecksumDigest:
  import XxHash.*

  private val acc = Array(P32_3, P64_1, P64_2, P64_3, P64_4, P32_2, P64_5, P32_1)
  private val buffer = new Array[Byte](BufferSize)
  private var buffered = 0
  private var stripesSoFar = 0
  private var total = 0L

  def update(buf: ByteBuffer): Unit =
    val b = buf.duplicate()
    val input = new Array[Byte](b.remaining())
    b.get(input)
    total += input.length
    val len = input.length
    if len <= BufferSize - buffered then
      System.arraycopy(input, 0, buffer, buffered, len)
      buffered += len
    else
      var i = 0
      if buffered > 0 then
        val load = BufferSize - buffered
        System.arraycopy(input, 0, buffer, buffered, load)
        i = load
        stripesSoFar = Xxh3Digest.consumeStripes(acc, stripesSoFar, buffer, 0, BufferSize / StripeLen)
        buffered = 0
      if len - i > BufferSize then
        val stripes = (len - 1 - i) / StripeLen
        stripesSoFar = Xxh3Digest.consumeStripes(acc, stripesSoFar, input, i, stripes)
        i += stripes * StripeLen
        System.arraycopy(input, i - StripeLen, buffer, BufferSize - StripeLen, StripeLen)
      System.arraycopy(input, i, buffer, 0, len - i)
      buffered = len - i

  def result(): Array[Byte] =
    if total > MidsizeMax then
      val a = acc.clone()
      val lastStripe =
        if buffered >= StripeLen then
          Xxh3Digest.consumeStripes(a, stripesSoFar, buffer, 0, (buffered - 1) / StripeLen)
          java.util.Arrays.copyOfRange(buffer, buffered - StripeLen, buffered)
        else
          val catchup = StripeLen - buffered
          val s = new Array[Byte](StripeLen)
          System.arraycopy(buffer, BufferSize - catchup, s, 0, catchup)
          System.arraycopy(buffer, 0, s, catchup, buffered)
          s
      Xxh3Digest.accumulate512(a, lastStripe, 0, SecretLimit - 7)
      val low = Xxh3Digest.mergeAccs(a, 11, total * P64_1)
      if wide then bigEndian(Xxh3Digest.mergeAccs(a, SecretSize - StripeLen - 11, ~(total * P64_2)), low)
      else bigEndian(low)
    else
      val n = total.toInt
      if wide then
        val (lo, hi) = Xxh3Digest.short128(buffer, n)
        bigEndian(hi, lo)
      else bigEndian(Xxh3Digest.short64(buffer, n))

private object Xxh3Digest:
  import XxHash.*

  def accumulate512(acc: Array[Long], input: Array[Byte], at: Int, secretAt: Int): Unit =
    var lane = 0
    while lane < 8 do
      val data = readLE64(input, at + lane * 8)
      val key = data ^ secret64(secretAt + lane * 8)
      acc(lane ^ 1) += data
      acc(lane) += (key & 0xFFFFFFFFL) * (key >>> 32)
      lane += 1

  def scramble(acc: Array[Long]): Unit =
    var lane = 0
    while lane < 8 do
      var a = acc(lane)
      a ^= a >>> 47
      a ^= secret64(SecretLimit + lane * 8)
      acc(lane) = a * P32_1
      lane += 1

  /** Accumulates `stripes` stripes of `input` from `at`, scrambling at each block's end; the new stripe count. */
  def consumeStripes(acc: Array[Long], soFar: Int, input: Array[Byte], at: Int, stripes: Int): Int =
    var pos = at
    var left = stripes
    var done = soFar
    while left > 0 do
      val n = math.min(left, StripesPerBlock - done)
      var s = 0
      while s < n do
        accumulate512(acc, input, pos + s * StripeLen, (done + s) * ConsumeRate)
        s += 1
      pos += n * StripeLen
      left -= n
      done += n
      if done == StripesPerBlock then
        scramble(acc)
        done = 0
    done

  def mergeAccs(acc: Array[Long], secretAt: Int, start: Long): Long =
    var r = start
    var i = 0
    while i < 4 do
      r += mul128Fold64(acc(2 * i) ^ secret64(secretAt + 16 * i), acc(2 * i + 1) ^ secret64(secretAt + 16 * i + 8))
      i += 1
    xxh3Avalanche(r)

  private def mix16B(in: Array[Byte], i: Int, secretAt: Int, seed: Long): Long =
    mul128Fold64(readLE64(in, i) ^ (secret64(secretAt) + seed), readLE64(in, i + 8) ^ (secret64(secretAt + 8) - seed))

  def short64(in: Array[Byte], len: Int): Long =
    if len > 240 then throw IllegalArgumentException(s"$len bytes is not a short input")
    else if len > 128 then
      var a = len * P64_1
      for i <- 0 until 8 do a += mix16B(in, 16 * i, 16 * i, 0)
      var end = mix16B(in, len - 16, SecretSizeMin - 17, 0)
      a = xxh3Avalanche(a)
      for i <- 8 until len / 16 do end += mix16B(in, 16 * i, 16 * (i - 8) + 3, 0)
      xxh3Avalanche(a + end)
    else if len > 16 then
      var a = len * P64_1
      if len > 32 then
        if len > 64 then
          if len > 96 then
            a += mix16B(in, 48, 96, 0)
            a += mix16B(in, len - 64, 112, 0)
          a += mix16B(in, 32, 64, 0)
          a += mix16B(in, len - 48, 80, 0)
        a += mix16B(in, 16, 32, 0)
        a += mix16B(in, len - 32, 48, 0)
      a += mix16B(in, 0, 0, 0)
      a += mix16B(in, len - 16, 16, 0)
      xxh3Avalanche(a)
    else if len > 8 then
      val lo = readLE64(in, 0) ^ (secret64(24) ^ secret64(32))
      val hi = readLE64(in, len - 8) ^ (secret64(40) ^ secret64(48))
      xxh3Avalanche(len + java.lang.Long.reverseBytes(lo) + hi + mul128Fold64(lo, hi))
    else if len >= 4 then
      val input64 = readLE32(in, len - 4) + (readLE32(in, 0) << 32)
      rrmxmx(input64 ^ (secret64(8) ^ secret64(16)), len)
    else if len > 0 then
      val combined = ((in(0) & 0xFFL) << 16) | ((in(len >> 1) & 0xFFL) << 24) | (in(len - 1) & 0xFFL) | (len.toLong << 8)
      xxh64Avalanche(combined ^ (readLE32(Secret, 0) ^ readLE32(Secret, 4)))
    else xxh64Avalanche(secret64(56) ^ secret64(64))

  /** `(low64, high64)` of the 128-bit hash of a short input. */
  def short128(in: Array[Byte], len: Int): (Long, Long) =
    def mix32B(acc: (Long, Long), i1: Int, i2: Int, secretAt: Int, seed: Long): (Long, Long) =
      val lo = (acc._1 + mix16B(in, i1, secretAt, seed)) ^ (readLE64(in, i2) + readLE64(in, i2 + 8))
      val hi = (acc._2 + mix16B(in, i2, secretAt + 16, seed)) ^ (readLE64(in, i1) + readLE64(in, i1 + 8))
      (lo, hi)
    def finish(acc: (Long, Long)): (Long, Long) =
      val lo = acc._1 + acc._2
      val hi = acc._1 * P64_1 + acc._2 * P64_4 + len * P64_2
      (xxh3Avalanche(lo), -xxh3Avalanche(hi))
    if len > 240 then throw IllegalArgumentException(s"$len bytes is not a short input")
    else if len > 128 then
      var acc = (len * P64_1, 0L)
      var i = 32
      while i < 160 do
        acc = mix32B(acc, i - 32, i - 16, i - 32, 0)
        i += 32
      acc = (xxh3Avalanche(acc._1), xxh3Avalanche(acc._2))
      i = 160
      while i <= len do
        acc = mix32B(acc, i - 32, i - 16, 3 + i - 160, 0)
        i += 32
      finish(mix32B(acc, len - 16, len - 32, SecretSizeMin - 17 - 16, 0))
    else if len > 16 then
      var acc = (len * P64_1, 0L)
      if len > 32 then
        if len > 64 then
          if len > 96 then acc = mix32B(acc, 48, len - 64, 96, 0)
          acc = mix32B(acc, 32, len - 48, 64, 0)
        acc = mix32B(acc, 16, len - 32, 32, 0)
      finish(mix32B(acc, 0, len - 16, 0, 0))
    else if len > 8 then
      val bitflipl = secret64(32) ^ secret64(40)
      val bitfliph = secret64(48) ^ secret64(56)
      val inLo = readLE64(in, 0)
      var inHi = readLE64(in, len - 8)
      val m = inLo ^ inHi ^ bitflipl
      var mLo = m * P64_1
      var mHi = multiplyHighUnsigned(m, P64_1)
      mLo += (len - 1).toLong << 54
      inHi ^= bitfliph
      mHi += inHi + (inHi & 0xFFFFFFFFL) * (P32_2 - 1)
      mLo ^= java.lang.Long.reverseBytes(mHi)
      val hLo = mLo * P64_2
      val hHi = multiplyHighUnsigned(mLo, P64_2) + mHi * P64_2
      (xxh3Avalanche(hLo), xxh3Avalanche(hHi))
    else if len >= 4 then
      val input64 = readLE32(in, 0) + (readLE32(in, len - 4) << 32)
      val keyed = input64 ^ (secret64(16) ^ secret64(24))
      val k = P64_1 + (len.toLong << 2)
      var lo = keyed * k
      var hi = multiplyHighUnsigned(keyed, k)
      hi += lo << 1
      lo ^= hi >>> 3
      lo ^= lo >>> 35
      lo *= MX2
      lo ^= lo >>> 28
      (lo, xxh3Avalanche(hi))
    else if len > 0 then
      val combinedl = ((in(0) & 0xFFL) << 16) | ((in(len >> 1) & 0xFFL) << 24) | (in(len - 1) & 0xFFL) | (len.toLong << 8)
      val combinedh = Integer.rotateLeft(Integer.reverseBytes(combinedl.toInt), 13) & 0xFFFFFFFFL
      (xxh64Avalanche(combinedl ^ (readLE32(Secret, 0) ^ readLE32(Secret, 4))),
        xxh64Avalanche(combinedh ^ (readLE32(Secret, 8) ^ readLE32(Secret, 12))))
    else (xxh64Avalanche(secret64(64) ^ secret64(72)), xxh64Avalanche(secret64(80) ^ secret64(88)))
