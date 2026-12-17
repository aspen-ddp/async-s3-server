package io.github.aspen_ddp.asyncs3.body

import java.nio.ByteBuffer
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite

/** XXH64, XXH3-64 and XXH3-128 (seed 0, canonical big-endian digests) against vectors from the reference
  * implementation (Python `xxhash` 3.x, which bundles xxHash's C code), over every XXH3 length branch, fed whole and
  * in chunks of several sizes.
  */
class XxHashSuite extends AnyFunSuite:

  private val Vectors: Seq[(Int, String, String, String)] = Seq(
    (0, "70bbN1HY6Zk=", "LQaABTjTlMI=", "maoG0wFHmNhgAcMkRo1Jfw=="),
    (1, "qWx/DOhYu7c=", "TFzKRdD0gR8=", "SVtiBz73DKRMXMpF0PSBHw=="),
    (2, "rDeMWZPNX5o=", "p+JQyXcQ/yc=", "ErKEeqDeWqqn4lDJdxD/Jw=="),
    (3, "VuaVdjKkh/k=", "FfcJOxc9AFw=", "RvZsuTU4FWUV9wk7Fz0AXA=="),
    (4, "xg0VseP/jwQ=", "3KAS+VgRtrk=", "f+/u/7TQ6rO5h8pdkkFXKg=="),
    (5, "gIgVhYYk3U4=", "spDK/HslQ0U=", "L7sWcStL8dV1KoaYI1P08w=="),
    (7, "r778PWxvmo4=", "dWGGnCPaPBs=", "kZTvvdsNdSyQ2NQOi1ypxA=="),
    (8, "PaXHqiaWg+A=", "3sappDV1mC4=", "gDxnWoRsxsJWu4Ns621Lqg=="),
    (9, "Sxepup4hXAk=", "y+OTOZ8X/70=", "1GVWhy0jDyJDdmc1gDEBVA=="),
    (15, "rio365NXyqc=", "VF4ZmQRx3Dc=", "LGEuAO1PE9lXHfFzve0uIw=="),
    (16, "oZrUKbArxBM=", "fkhMGNdIldA=", "ZQ/jCMVmdH34U92UYU36Bw=="),
    (17, "/p8P637u3Ak=", "IIveXuK+1Ac=", "GCFzALUTLVp4w0n+gbLybA=="),
    (31, "SnTzoaOa1KE=", "qTdlKwEZyhE=", "p1kecGabc/hF6GLhrJIWJA=="),
    (32, "jVfWpGccxD0=", "A98KxSVdFEY=", "MiD/X+UHs8BXJuB5cWxqYg=="),
    (33, "Ysn9Ie2FdmQ=", "GZo2ISLXH0Y=", "kaTFatG5HYg7JSdTAMi0Tg=="),
    (63, "XDIKDScHBX8=", "dtTuwfCShH8=", "ROGYDrFE5siH5rspVTuOMQ=="),
    (64, "e7q7xFcp0X4=", "3TBwKrRrN0U=", "+b+nfaCJGpY2xfflR0JrxA=="),
    (65, "85gMNLrmXcE=", "+rNrhRuUziA=", "VkLF045ueH3Q0deIRZCjMA=="),
    (96, "Gksgc4UFG1U=", "0kXNJUFYKYI=", "WYYdGts+UaJjRRvgee3XBw=="),
    (97, "uAFu7/OSvl0=", "YOPh0NQ3hbM=", "CRL2aFeXWxP6QTi33ETkWw=="),
    (127, "SCL05n9g6pE=", "qRXtY5bbjMA=", "MRe2gQh7TvSKArH3XFVqww=="),
    (128, "clpbmzvt/pQ=", "+Stw6qIaYog=", "tPh7mdLbilEeBPrZ8MrLTQ=="),
    (129, "KPyDYmQ2J9c=", "+PdnE/K7YPo=", "aIFjNlDNiSTFG8iHl2rvYw=="),
    (159, "hqljO8iJEuo=", "oye3yuJ8jhA=", "I9c9LPqDxLBHEJgPWEMvHQ=="),
    (160, "wcgSn85kH6o=", "yQkR/870YeI=", "wAC3iN9tu8T2YYFOZmlzkQ=="),
    (192, "X5kogkhNkQs=", "CEAo+gbwHTA=", "1EecqkvqDc7Y1vvUdQFiNg=="),
    (239, "iP3XKFlG0rM=", "yqm3pYhGR0U=", "dayy7Nlws5lt9cdhNWpQVw=="),
    (240, "1DBSCuPtL8Y=", "zMc3UXLEHwM=", "3leqsx53ov+T4XODP3WrZg=="),
    (241, "0/UEltW/J+A=", "CztjCUjOSgA=", "krmRpxkvPwgLO2MJSM5KAA=="),
    (255, "LD20u1Z/cx4=", "iZMhcGhs3Zo=", "Pmi35BXOflyJkyFwaGzdmg=="),
    (256, "fB/3sdV8ENU=", "7IW3W6/mynQ=", "JO4wYzylLGrshbdbr+bKdA=="),
    (257, "b/FYl2WHhOA=", "Eu8P9jOEFFk=", "D4SaTz4ztsIS7w/2M4QUWQ=="),
    (320, "C1mX0cssCG0=", "c98HIKorQPM=", "pT1o+OeRlBtz3wcgqitA8w=="),
    (511, "oxanDTlee7I=", "D+yPturh34s=", "97GSie11aEMP7I+26uHfiw=="),
    (512, "F72YZsHIzlg=", "78LlLRwv+6o=", "IIDH02p+pLvvwuUtHC/7qg=="),
    (1023, "RHi0S/hKNd8=", "8NMwziszAPs=", "jo7XVqofAfrw0zDOKzMA+w=="),
    (1024, "FJqkSXLNrgA=", "I7yIDr8NKcY=", "TBcnHJBt95IjvIgOvw0pxg=="),
    (1025, "LJ0LA4tKSzU=", "wJ/fvDmMfYI=", "cKTrG5aR13/An9+8OYx9gg=="),
    (2047, "lqeAcFilpuQ=", "xJ8bNtlVYR4=", "fTRN8jHg+RLEnxs22VVhHg=="),
    (2048, "alMe8tZVlOw=", "Gfb5yYczE3M=", "sxiXaxd6OMcZ9vnJhzMTcw=="),
    (4096, "4hF0voLceNk=", "o8GfgXTN4Ls=", "SdOEKzPVHoqjwZ+BdM3guw=="),
    (8191, "XwCChQe2AMU=", "5WbaGY7Dc2s=", "dgRuj5C+lnTlZtoZjsNzaw=="),
    (10000, "s5H4KXuPFQA=", "RB8B2XEb6+0=", "1T6Am+IeYW1EHwHZcRvr7Q=="),
    (65537, "7IDyL8rP+FI=", "1rVJo/0dQRI=", "pyYsWF0GX1XWtUmj/R1BEg==")
  )

  private def data(n: Int): Array[Byte] = Array.tabulate(n)(i => ((i * 31 + 7) & 0xFF).toByte)

  private def digest(alg: ChecksumAlgorithm, bytes: Array[Byte], chunk: Int): String =
    val d = alg.newDigest()
    var i = 0
    while i < bytes.length do
      val n = math.min(chunk, bytes.length - i)
      d.update(ByteBuffer.wrap(bytes, i, n))
      i += n
    if bytes.isEmpty then d.update(ByteBuffer.allocate(0))
    Base64.getEncoder.encodeToString(d.result())

  private val Chunks = Seq(Int.MaxValue, 1, 3, 63, 64, 65, 100, 255, 256, 257, 1000, 4096)

  for (alg, pick) <- Seq[(ChecksumAlgorithm, ((Int, String, String, String)) => String)](
      (ChecksumAlgorithm.XXHASH64, _._2), (ChecksumAlgorithm.XXHASH3, _._3), (ChecksumAlgorithm.XXHASH128, _._4)) do
    test(s"${alg.name} matches the reference at every length, whole and chunked"):
      for v <- Vectors; chunk <- Chunks do
        assert(digest(alg, data(v._1), chunk) == pick(v), s"length ${v._1}, chunks of $chunk")

  test("update leaves the buffer's position alone"):
    val buf = ByteBuffer.wrap(data(300))
    val d = ChecksumAlgorithm.XXHASH3.newDigest()
    d.update(buf)
    assert(buf.position() == 0)

  test("SHA512, MD5 and the XXHASH family on s3-tests' 1024 bytes of 'A'"):
    val a = Array.fill[Byte](1024)('A')
    assert(digest(ChecksumAlgorithm.SHA512, a, 100) ==
      "bO7Eq5ubilg55mUGSAieJjtmRdS+PhkSv4Z8Dj4XT5dqOfVEbEvR1X2DfWMZsSMQP+L+4vWQOAqD/k0O2YCZ7w==")
    assert(digest(ChecksumAlgorithm.MD5, a, 100) == "1HsSe8LeLWh93ILaw1TEFQ==")
    assert(digest(ChecksumAlgorithm.XXHASH64, a, 100) == "Np5GGlTsOCc=")
    assert(digest(ChecksumAlgorithm.XXHASH3, a, 100) == "TTWtCOnXfA0=")
    assert(digest(ChecksumAlgorithm.XXHASH128, a, 100) == "kZHSD0DXTkZNNa0I6dd8DQ==")
