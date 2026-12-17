package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.http.HttpRequest
import java.time.{Instant, ZoneOffset}
import java.util.Locale
import java.time.format.DateTimeFormatter

/** Signs requests the way an SDK does, for tests: SigV4 in the `Authorization` header, service `s3`. */
object TestSigner:
  private val AmzDate = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  /** Sets `x-amz-date`, adds `x-amz-content-sha256` (unless present) and `Host: localhost` (unless present), and
    * signs every header (lowercased, sorted) with `credentials` for `region` at `at`.
    */
  def sign(request: HttpRequest, credentials: Credentials, region: String, at: Instant,
    payloadHash: String = SigV4.UnsignedPayload): HttpRequest =
    val amzDate = AmzDate.format(at)
    var headers = request.headers.set("x-amz-date", amzDate)
    if !headers.contains("x-amz-content-sha256") then headers = headers.add("x-amz-content-sha256", payloadHash)
    if !headers.contains("host") then headers = headers.add("Host", "localhost")
    val signed = headers.entries.map(_._1.toLowerCase(Locale.ROOT)).filterNot(_ == "authorization").distinct.sorted
    val creq = SigV4.canonicalRequest(request.method, SigV4.canonicalUri(request.rawPath).get,
      SigV4.canonicalQuery(request.rawQuery).get, headers, signed, headers.get("x-amz-content-sha256").get)
    val date = amzDate.take(8)
    val scope = SigV4.scope(date, region, "s3")
    val sig = SigV4.signature(SigV4.signingKey(credentials.secretAccessKey, date, region, "s3"),
      SigV4.stringToSign(amzDate, scope, creq))
    val auth = s"${SigV4.Algorithm} Credential=${credentials.accessKeyId}/$scope, " +
      s"SignedHeaders=${signed.mkString(";")}, Signature=$sig"
    request.copy(headers = headers.set("Authorization", auth))
