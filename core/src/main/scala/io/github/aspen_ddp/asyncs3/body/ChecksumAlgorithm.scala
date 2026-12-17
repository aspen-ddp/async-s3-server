package io.github.aspen_ddp.asyncs3.body

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.{Base64, Locale}
import java.util.zip.{CRC32 as JCRC32, CRC32C as JCRC32C, Checksum}

/** A running digest. `update` reads the buffer's remaining bytes and leaves its position unchanged; `result` gives
  * the digest's bytes (big-endian for the CRCs) and is called once.
  */
trait ChecksumDigest:
  def update(buf: ByteBuffer): Unit
  def result(): Array[Byte]

/** The checksums S3 accepts in `x-amz-checksum-*` headers and trailers. `name` is S3's spelling (as in
  * `x-amz-sdk-checksum-algorithm`); `digestLength` is the digest's size in bytes.
  */
enum ChecksumAlgorithm(val name: String, val digestLength: Int):
  case CRC32 extends ChecksumAlgorithm("CRC32", 4)
  case CRC32C extends ChecksumAlgorithm("CRC32C", 4)
  case CRC64NVME extends ChecksumAlgorithm("CRC64NVME", 8)
  case SHA1 extends ChecksumAlgorithm("SHA1", 20)
  case SHA256 extends ChecksumAlgorithm("SHA256", 32)
  case SHA512 extends ChecksumAlgorithm("SHA512", 64)
  case MD5 extends ChecksumAlgorithm("MD5", 16)
  case XXHASH64 extends ChecksumAlgorithm("XXHASH64", 8)
  case XXHASH3 extends ChecksumAlgorithm("XXHASH3", 8)
  case XXHASH128 extends ChecksumAlgorithm("XXHASH128", 16)

  def headerName: String = "x-amz-checksum-" + name.toLowerCase(Locale.ROOT)

  def newDigest(): ChecksumDigest = this match
    case CRC32 => ChecksumAlgorithm.crc(new JCRC32, 4)
    case CRC32C => ChecksumAlgorithm.crc(new JCRC32C, 4)
    case CRC64NVME => new Crc64Nvme
    case SHA1 => ChecksumAlgorithm.messageDigest("SHA-1")
    case SHA256 => ChecksumAlgorithm.messageDigest("SHA-256")
    case SHA512 => ChecksumAlgorithm.messageDigest("SHA-512")
    case MD5 => ChecksumAlgorithm.messageDigest("MD5")
    case XXHASH64 => new XxHash64Digest
    case XXHASH3 => new Xxh3Digest(wide = false)
    case XXHASH128 => new Xxh3Digest(wide = true)

  /** The digest a Base64 value carries, if it is strict Base64 of exactly `digestLength` bytes. */
  def parse(base64: String): Option[Array[Byte]] =
    try Some(Base64.getDecoder.decode(base64)).filter(_.length == digestLength)
    catch case _: IllegalArgumentException => None

  def encode(digest: Array[Byte]): String = Base64.getEncoder.encodeToString(digest)

object ChecksumAlgorithm:
  def fromName(s: String): Option[ChecksumAlgorithm] =
    values.find(_.name == s.toUpperCase(Locale.ROOT))

  def fromHeader(name: String): Option[ChecksumAlgorithm] =
    values.find(_.headerName == name.toLowerCase(Locale.ROOT))

  private def crc(c: Checksum, bytes: Int): ChecksumDigest = new ChecksumDigest:
    def update(buf: ByteBuffer): Unit = c.update(buf.duplicate())
    def result(): Array[Byte] = Crc64Nvme.bigEndian(c.getValue, bytes)

  private def messageDigest(algorithm: String): ChecksumDigest = new ChecksumDigest:
    private val md = MessageDigest.getInstance(algorithm)
    def update(buf: ByteBuffer): Unit = md.update(buf.duplicate())
    def result(): Array[Byte] = md.digest()

/** CRC-64/NVME: reflected, polynomial 0xad93d23594c93659, init and final xor all ones. The JDK has none. */
/** CRC-64/NVME, sliced by 8: eight bytes per step through eight tables (the JDK has no CRC64 to call). */
final class Crc64Nvme extends ChecksumDigest:
  import Crc64Nvme.T
  private var crc = -1L

  def update(buf: ByteBuffer): Unit =
    val b = buf.duplicate().order(java.nio.ByteOrder.LITTLE_ENDIAN)
    var c = crc
    while b.remaining() >= 8 do
      val x = c ^ b.getLong()
      c = T(1792 + (x & 0xFF).toInt) ^ T(1536 + ((x >>> 8) & 0xFF).toInt) ^ T(1280 + ((x >>> 16) & 0xFF).toInt) ^
        T(1024 + ((x >>> 24) & 0xFF).toInt) ^ T(768 + ((x >>> 32) & 0xFF).toInt) ^ T(512 + ((x >>> 40) & 0xFF).toInt) ^
        T(256 + ((x >>> 48) & 0xFF).toInt) ^ T((x >>> 56).toInt)
    while b.hasRemaining do
      c = T(((c ^ b.get()) & 0xFF).toInt) ^ (c >>> 8)
    crc = c

  def result(): Array[Byte] = Crc64Nvme.bigEndian(~crc, 8)

object Crc64Nvme:
  private val Reflected = 0x9a6c9329ac4bc9b5L

  /** Eight tables of 256, end to end: `T(i)` is the byte table; `T(256 * k + i)` the CRC of byte `i` followed by
    * `k` zero bytes.
    */
  private val T: Array[Long] =
    val t0 = Array.tabulate(256): i =>
      var c = i.toLong
      for _ <- 0 until 8 do c = if (c & 1) != 0 then (c >>> 1) ^ Reflected else c >>> 1
      c
    Array.iterate(t0, 8)(prev => Array.tabulate(256)(i => t0((prev(i) & 0xFF).toInt) ^ (prev(i) >>> 8))).flatten

  private[body] def bigEndian(value: Long, bytes: Int): Array[Byte] =
    Array.tabulate(bytes)(i => (value >>> (8 * (bytes - 1 - i))).toByte)
