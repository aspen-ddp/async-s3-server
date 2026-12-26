package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{Authorize, GetObjectRequest, HeadObjectRequest, InMemoryBackend,
  StorageBackend}
import io.github.aspen_ddp.asyncs3.xml.TestXml
import org.scalatest.funsuite.AnyFunSuite

/** A backend that throws, where it should fail its Future, tells no more than one that does not. */
class JudgedReadSuite extends AnyFunSuite with HandlerTesting:

  /** Judges a read on what `ReadOnly` gives, and then throws `error`. */
  private class Throwing(inner: InMemoryBackend, error: S3Error) extends StorageBackend:
    export inner.{getObject as _, headObject as _, *}
    def getObject(request: GetObjectRequest) = judged(request.authorize)
    def headObject(request: HeadObjectRequest) = judged(request.authorize)
    private def judged(authorize: Authorize): Nothing =
      throw authorize(JudgedBackend.ReadOnly).fold(identity, _ => error)

  private def answer(method: String, error: S3Error) =
    val handler = S3Handler(S3Config(), provider, Throwing(InMemoryBackend(clock), error), clock)
    run(handler, method, "/bucket/missing")

  test("a missing key that is thrown is hidden too"):
    val (r, body) = answer("GET", S3Error.NoSuchKey("missing"))
    assert(r.status == 403)
    assert(TestXml.child(TestXml.parse(body), "Code").contains("AccessDenied"))
    assert(answer("HEAD", S3Error.NoSuchKey("missing"))._1.status == 403)

  test("another error that is thrown stays as it is"):
    assert(answer("GET", S3Error.NoSuchBucket("bucket"))._1.status == 404)
