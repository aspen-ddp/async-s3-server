package io.github.aspen_ddp.asyncs3.body

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class ChecksumAlgorithmSuite extends AnyFunSuite:
  import ChecksumAlgorithm.*

  // Computed in Python (zlib, hashlib, bitwise CRC32C / CRC64NVME); the CRCs of 123456789 are the catalogue checks.
  private val vectors: Seq[(String, Array[Byte], Map[ChecksumAlgorithm, String])] = Seq(
    ("123456789", "123456789".getBytes(UTF_8), Map(
      CRC32 -> "y/Q5Jg==", CRC32C -> "4waSgw==", CRC64NVME -> "rosUhgp5mIg=",
      SHA1 -> "98O8HYCOBHMq32eZZczDTKeuNEE=", SHA256 -> "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU=")),
    ("empty", Array.emptyByteArray, Map(
      CRC32 -> "AAAAAA==", CRC32C -> "AAAAAA==", CRC64NVME -> "AAAAAAAAAAA=",
      SHA1 -> "2jmj7l5rSw0yVb/vlWAYkK/YBwk=", SHA256 -> "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=")),
    ("a * 66560", Array.fill(66560)('a'.toByte), Map(
      CRC32 -> "sK4Y7A==", CRC32C -> "sOO8/Q==", CRC64NVME -> "pRf+emrnL+A=",
      SHA1 -> "qOlv5ixdz2jRNhlSLmgH6iaTKRI=", SHA256 -> "zWnTiHxq+SZLEA17dgIzEzXZqn4718MM3G1vS/uzyIg=")))

  for (label, data, expected) <- vectors; (alg, value) <- expected do
    test(s"$alg of $label in one buffer"):
      val d = alg.newDigest()
      d.update(ByteBuffer.wrap(data))
      assert(alg.encode(d.result()) == value)

    test(s"$alg of $label one byte per buffer"):
      val d = alg.newDigest()
      data.foreach(b => d.update(ByteBuffer.wrap(Array(b))))
      assert(alg.encode(d.result()) == value)

  test("update leaves the buffer's position unchanged"):
    for alg <- ChecksumAlgorithm.values do
      val buf = ByteBuffer.wrap("xx123456789".getBytes(UTF_8))
      buf.position(2)
      alg.newDigest().update(buf)
      assert(buf.position() == 2 && buf.remaining() == 9, alg)

  test("names and header names"):
    assert(CRC64NVME.headerName == "x-amz-checksum-crc64nvme")
    assert(fromHeader("X-Amz-Checksum-CRC64NVME") == Some(CRC64NVME))
    assert(fromHeader("x-amz-checksum-md5") == Some(MD5))
    assert(fromHeader("x-amz-checksum-sha384") == None)
    assert(fromName("xxhash128") == Some(XXHASH128))
    assert(fromName("SHA384") == None)
    assert(fromName("crc32c") == Some(CRC32C))
    assert(fromName("SHA256") == Some(SHA256))
    assert(fromName("MD5") == Some(MD5))

  test("parse accepts only Base64 of the digest's length"):
    assert(CRC32.parse("y/Q5Jg==").map(_.toSeq) == Some(Seq(0xcb, 0xf4, 0x39, 0x26).map(_.toByte)))
    assert(CRC32.parse("y/Q5").isEmpty)
    assert(CRC32.parse("rosUhgp5mIg=").isEmpty)
    assert(CRC64NVME.parse("rosUhgp5mIg=").isDefined)
    assert(CRC32.parse("!!!!").isEmpty)
    assert(CRC32.parse("").isEmpty)
