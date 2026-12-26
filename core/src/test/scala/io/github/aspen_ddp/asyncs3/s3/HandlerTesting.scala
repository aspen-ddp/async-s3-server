package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.{AccountId, CredentialProvider, Credentials, SigV4, TestSigner}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest, HttpResponse}
import java.nio.ByteBuffer
import java.time.{Clock, Instant, ZoneOffset}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

/** Signing and sending helpers shared by the handler suites. */
trait HandlerTesting:
  given ExecutionContext = ExecutionContext.global

  protected val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10Z"), ZoneOffset.UTC)

  protected val Creds = credentialsOf("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
  protected val Other = credentialsOf("AKIAOTHEREXAMPLE0000", "otherSecretKeyEXAMPLEotherSecretKeyEXAMPL")
  protected val provider = CredentialProvider.static(Creds, Other)

  /** A key with an account of its own. */
  private def credentialsOf(accessKeyId: String, secret: String): Credentials =
    Credentials(accessKeyId, secret, AccountId.hashOf(accessKeyId))

  /** A body of which nothing may be read. */
  protected class UnreadBody extends ByteStream:
    @volatile var reads = 0
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      reads += 1
      Future.successful(None)
    def cancel(): Unit = cancelled = true

  /** A request signed with `creds`. A path that cannot be decoded is signed as `/` and then put back. */
  protected def signed(method: String, path: String, query: String = "", region: String = "us-east-1",
    at: Instant = clock.instant(), payload: String = SigV4.UnsignedPayload,
    body: ByteStream = ByteStream.empty, headers: Headers = Headers.empty, creds: Credentials = Creds): HttpRequest =
    val canSign = SigV4.canonicalUri(path).isDefined
    val r = HttpRequest(method, if canSign then path else "/", query, headers, body)
    TestSigner.sign(r, creds, region, at, payload).copy(rawPath = path)

  /** A request whose URL is presigned with `creds`, to work for `expires` seconds from `at`; it signs `headers`. */
  protected def presigned(method: String, path: String, query: String = "", at: Instant = clock.instant(),
    expires: String = "3600", body: ByteStream = ByteStream.empty, headers: Headers = Headers.empty,
    creds: Credentials = Creds): HttpRequest =
    TestSigner.presign(HttpRequest(method, path, query, headers, body), creds, "us-east-1", at, expires)

  protected def send(handler: S3Handler, request: HttpRequest): (HttpResponse, Array[Byte]) =
    val r = Await.result(handler.handle(request), 5.seconds)
    (r, Await.result(ByteStream.readAll(r.body, 1 << 20), 5.seconds))

  protected def run(handler: S3Handler, method: String, path: String, query: String = "",
    region: String = "us-east-1"): (HttpResponse, Array[Byte]) =
    send(handler, signed(method, path, query, region))
