package io.github.aspen_ddp.asyncs3.body

import java.nio.ByteBuffer
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Random

class CrcCombineSuite extends AnyFunSuite:
  import ChecksumAlgorithm.*

  private def crc(alg: ChecksumAlgorithm, bytes: Array[Byte]): Array[Byte] =
    val d = alg.newDigest()
    d.update(ByteBuffer.wrap(bytes))
    d.result()

  private val data = Array.tabulate[Byte](1000)(_ => Random.nextInt(256).toByte)

  for alg <- Seq(CRC32, CRC32C, CRC64NVME); split <- Seq(0, 1, 500, 1000) do
    test(s"$alg of two pieces split at $split combines into the CRC of the whole"):
      val (a, b) = data.splitAt(split)
      val combined = CrcCombine.combine(alg, crc(alg, a), crc(alg, b), b.length.toLong)
      assert(combined.toSeq == crc(alg, data).toSeq)

  test("CRC64NVME combines across a long second piece"):
    val b = Array.fill[Byte](5 << 20)(7)
    val a = data
    val combined = CrcCombine.combine(CRC64NVME, crc(CRC64NVME, a), crc(CRC64NVME, b), b.length.toLong)
    assert(combined.toSeq == crc(CRC64NVME, a ++ b).toSeq)

  test("only CRCs combine"):
    assertThrows[IllegalArgumentException]:
      CrcCombine.combine(SHA256, Array.emptyByteArray, Array.emptyByteArray, 0)
