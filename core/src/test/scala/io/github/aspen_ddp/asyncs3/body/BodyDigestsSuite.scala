package io.github.aspen_ddp.asyncs3.body

import io.github.aspen_ddp.asyncs3.http.ByteStream
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext}
import scala.util.Random

class BodyDigestsSuite extends AnyFunSuite:
  given ExecutionContext = ExecutionContext.global

  test("the digests of bytes are those of a stream of them"):
    for length <- Seq(0, 1, 5000, 1000000) do
      val bytes = Random(length).nextBytes(length)
      val stream = DigestStream(ByteStream(bytes), None, Some(ChecksumAlgorithm.CRC64NVME), None, defaulted = true)
      Await.result(ByteStream.readAll(stream, length + 1), 5.seconds)
      val streamed = Await.result(stream.digests, 5.seconds)
      val of = BodyDigests.of(bytes)
      assert(of.length == length)
      assert(of.md5.toSeq == streamed.md5.toSeq, length)
      assert(of.checksum.map((algorithm, d) => (algorithm, d.toSeq)) ==
        streamed.checksum.map((algorithm, d) => (algorithm, d.toSeq)), length)
      assert(of.checksumDefaulted == streamed.checksumDefaulted && of.checksumDefaulted, length)
