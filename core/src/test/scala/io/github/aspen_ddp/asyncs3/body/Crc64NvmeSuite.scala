package io.github.aspen_ddp.asyncs3.body

import java.nio.ByteBuffer
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Random

/** The table-sliced CRC64NVME against the plain byte-at-a-time definition, over lengths, offsets, chunkings and
  * heap and direct buffers.
  */
class Crc64NvmeSuite extends AnyFunSuite:

  private val Reflected = 0x9a6c9329ac4bc9b5L

  private def reference(bytes: Array[Byte]): Array[Byte] =
    var c = -1L
    for b <- bytes do
      c ^= b & 0xFFL
      for _ <- 0 until 8 do c = if (c & 1) != 0 then (c >>> 1) ^ Reflected else c >>> 1
    ByteBuffer.allocate(8).putLong(~c).array()

  private def digest(bytes: Array[Byte], chunk: Int, direct: Boolean, offset: Int): Array[Byte] =
    val d = Crc64Nvme()
    var i = 0
    while i < bytes.length do
      val n = math.min(chunk, bytes.length - i)
      val buf =
        if direct then
          val b = ByteBuffer.allocateDirect(offset + n)
          b.position(offset); b.put(bytes, i, n); b.position(offset); b
        else ByteBuffer.wrap(new Array[Byte](offset) ++ bytes.slice(i, i + n), offset, n)
      d.update(buf)
      assert(buf.position() == offset)
      i += n
    d.result()

  test("matches the bitwise definition at every length to 300, whole and chunked, heap and direct, any offset"):
    val rnd = Random(7)
    for len <- (0 to 300) ++ Seq(1023, 4096, 65537) do
      val bytes = Array.fill(len)(rnd.nextInt().toByte)
      val want = reference(bytes).toSeq
      for chunk <- Seq(Int.MaxValue, 1, 7, 8, 9, 64); direct <- Seq(false, true); offset <- Seq(0, 3) do
        assert(digest(bytes, chunk, direct, offset).toSeq == want, s"len $len chunk $chunk direct $direct off $offset")
