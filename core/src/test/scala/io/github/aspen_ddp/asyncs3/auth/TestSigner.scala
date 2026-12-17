package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.http.HttpRequest
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.ISO_8859_1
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

  /** The `ChunkSigning` that verifies the aws-chunked body of `signed` (a request this object signed). */
  def chunkSigning(signed: HttpRequest, credentials: Credentials, region: String): ChunkSigning =
    val amzDate = signed.headers.get("x-amz-date").get
    val date = amzDate.take(8)
    val seed = signed.headers.get("Authorization").get.split("Signature=")(1)
    ChunkSigning(credentials.accessKeyId, SigV4.signingKey(credentials.secretAccessKey, date, region, "s3"), amzDate,
      SigV4.scope(date, region, "s3"), seed, "")

  /** An aws-chunked body: one chunk per array, then the final chunk, `trailer` (if any) and the empty line. With
    * `signing`, every chunk and the trailer are signed as an SDK signs them.
    */
  def awsChunked(data: Seq[Array[Byte]], signing: Option[ChunkSigning], trailer: Option[(String, String)])
    : Array[Byte] =
    val out = new ByteArrayOutputStream()
    def write(s: String): Unit = out.write(s.getBytes(ISO_8859_1))
    var previous = signing.map(_.seedSignature).getOrElse("")
    def chunk(bytes: Array[Byte]): Unit =
      write(bytes.length.toHexString)
      signing.foreach: s =>
        previous = SigV4.signature(s.signingKey,
          SigV4.chunkStringToSign(s.amzDate, s.scope, previous, SigV4.sha256Hex(bytes)))
        write(s";chunk-signature=$previous")
      write("\r\n")
      if bytes.nonEmpty then
        out.write(bytes)
        write("\r\n")
    data.filter(_.nonEmpty).foreach(chunk)
    chunk(Array.emptyByteArray)
    trailer.foreach: (name, value) =>
      write(s"$name:$value\r\n")
      signing.foreach: s =>
        val sts = SigV4.trailerStringToSign(s.amzDate, s.scope, previous, s"$name:$value\n")
        write(s"x-amz-trailer-signature:${SigV4.signature(s.signingKey, sts)}\r\n")
    write("\r\n")
    out.toByteArray
