package io.github.aspen_ddp.asyncs3.auth

import io.github.aspen_ddp.asyncs3.body.{ChecksumAlgorithm, TrailingChecksum}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpRequest}
import io.github.aspen_ddp.asyncs3.s3.{QueryParams, S3Error}
import io.github.aspen_ddp.asyncs3.s3.S3Error.*
import java.nio.charset.StandardCharsets.US_ASCII
import java.security.MessageDigest
import java.util.Locale
import java.time.format.{DateTimeFormatter, DateTimeParseException, ResolverStyle}
import java.time.temporal.ChronoUnit
import java.time.{Clock, Duration, Instant, LocalDateTime, ZoneOffset, ZonedDateTime}
import scala.concurrent.{ExecutionContext, Future}

/** A request whose signature verified: the caller's access key id and its account, and the body to read in place of
  * the request's (checked against a signed `x-amz-content-sha256` as it streams, or decoded from `aws-chunked`). For
  * an aws-chunked body, `decodedLength` is `x-amz-decoded-content-length` and `trailing` its trailing checksum, if any.
  */
final case class Authenticated(
  accessKeyId: String,
  account: AccountId,
  body: ByteStream,
  decodedLength: Option[Long] = None,
  trailing: Option[TrailingChecksum] = None)

/** Verifies SigV4 in the `Authorization` header for service `s3` in `region`. Failures are S3's errors. Every
  * check that needs no credentials comes first, so a malformed request never reaches the provider.
  */
final class SigV4Authenticator(region: String, credentials: CredentialProvider, clock: Clock)(using ExecutionContext):
  import SigV4Authenticator.*

  def authenticate(request: HttpRequest): Future[Authenticated] =
    Future.delegate:
      check(request) match
        case Left(e) => Future.failed(e)
        case Right(c) =>
          credentials.lookup(c.accessKeyId).flatMap:
            case None => Future.failed(InvalidAccessKeyId(c.accessKeyId))
            case Some(creds) => verify(request, c, creds)

  private def verify(request: HttpRequest, c: Checked, creds: Credentials): Future[Authenticated] =
    val creq = SigV4.canonicalRequest(request.method, c.canonicalUri, c.canonicalQuery, request.headers,
      c.signedHeaders, c.payloadHash)
    val scope = SigV4.scope(c.date, region, Service)
    val sts = SigV4.stringToSign(c.amzDate, scope, creq)
    val key = SigV4.signingKey(creds.secretAccessKey, c.date, region, Service)
    val expected = SigV4.signature(key, sts)
    if !MessageDigest.isEqual(expected.getBytes(US_ASCII), c.signature.getBytes(US_ASCII)) then
      Future.failed(SignatureDoesNotMatch(c.accessKeyId, sts, c.signature, creq))
    else
      c.streaming match
        case Some(s) =>
          val signing = Option.when(c.payloadHash != UnsignedTrailer)(
            ChunkSigning(c.accessKeyId, key, c.amzDate, scope, expected, creq))
          val body = AwsChunkedStream(request.body, signing, s.trailer, s.decodedLength)
          Future.successful(Authenticated(c.accessKeyId, creds.account, body, Some(s.decodedLength),
            s.trailer.map(TrailingChecksum(_, () => body.trailerValue))))
        case None if c.payloadHash == SigV4.UnsignedPayload =>
          Future.successful(Authenticated(c.accessKeyId, creds.account, request.body))
        case None if c.payloadHash.startsWith("STREAMING-") =>
          Future.failed(NotImplemented(s"x-amz-content-sha256 '${c.payloadHash}' is not implemented"))
        case None =>
          val body = PayloadSha256Stream(request.body, c.payloadHash)
          Future.successful(Authenticated(c.accessKeyId, creds.account, body))

  /** Every check that needs no credentials, in S3's order; the first failure wins. */
  private def check(request: HttpRequest): Either[S3Error, Checked] =
    val headers = request.headers
    for
      auth <- headers.get("Authorization").toRight(unauthenticated(request))
      _ <- queryMechanism(request).map(_ => InvalidArgument(OneMechanism, Some("Authorization" -> auth))).toLeft(())
      parts <- if auth.startsWith(Prefix) then components(auth.substring(Prefix.length))
               else Left(InvalidRequest(UnsupportedMechanism))
      (credential, signedList, signature) = parts
      scope <- credential.split("/", -1) match
        case Array(akid, date, r, s, t) if Seq(akid, date, r, s, t).forall(_.nonEmpty) => Right((akid, date, r, s, t))
        case _ => Left(malformed(MalformedCredential))
      (akid, date, r, s, t) = scope
      _ <- if r != region then Left(malformed(s"the region '$r' is wrong; expecting '$region'", Some(region)))
           else if s != Service then Left(malformed(s"incorrect service \"$s\". This endpoint belongs to \"$Service\"."))
           else if t != Terminal then Left(malformed(s"incorrect terminal \"$t\". This endpoint uses \"$Terminal\"."))
           else Right(())
      time <- requestTime(request)
      (sentTime, amzDate, instant) = time
      _ <- if date != amzDate.take(8) then
             Left(malformed(s"Invalid credential date \"$date\". This date is not the same as X-Amz-Date: \"${amzDate.take(8)}\"."))
           else Right(())
      _ <- skew(sentTime, instant)
      payloadHash <- payload(headers.get("x-amz-content-sha256"))
      streaming <- streamingHeaders(headers, payloadHash)
      signed = signedList.split(";", -1).toSeq
      _ <- if signed.exists(_.isEmpty) then Left(malformed(ThreeComponents)) else Right(())
      _ <- unsigned(request, signed)
      uri <- SigV4.canonicalUri(request.rawPath).toRight(InvalidURI())
      query <- SigV4.canonicalQuery(request.rawQuery).toRight(InvalidURI())
    yield Checked(akid, date, amzDate, signed, signature, payloadHash, streaming, uri, query)

  private def unauthenticated(request: HttpRequest): S3Error =
    queryMechanism(request) match
      case Some(QueryAuth.Presigned) => NotImplemented("Presigned URLs are not implemented")
      case Some(QueryAuth.SigV2) => InvalidRequest(UnsupportedMechanism)
      case None => AccessDenied()

  /** The query-string authentication the request carries, if any: presigned SigV4, or SigV2. */
  private def queryMechanism(request: HttpRequest): Option[QueryAuth] =
    val q = QueryParams.parse(request.rawQuery).getOrElse(QueryParams.empty)
    if Seq("X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Signature").exists(q.contains) then Some(QueryAuth.Presigned)
    else if q.contains("AWSAccessKeyId") && q.contains("Signature") then Some(QueryAuth.SigV2)
    else None

  /** `Credential`, `SignedHeaders` and `Signature`, each exactly once, in any order. */
  private def components(rest: String): Either[S3Error, (String, String, String)] =
    val pairs = rest.split(",", -1).toSeq.map(_.trim).map: part =>
      val eq = part.indexOf('=')
      if eq < 0 then (part, "") else (part.substring(0, eq), part.substring(eq + 1))
    val names = pairs.map(_._1)
    if names.sorted != Seq("Credential", "Signature", "SignedHeaders") then Left(malformed(ThreeComponents))
    else
      val m = pairs.toMap
      Right((m("Credential"), m("SignedHeaders"), m("Signature")))

  /** The time as sent, as `amzDate` for the string to sign, and as an instant. */
  private def requestTime(request: HttpRequest): Either[S3Error, (String, String, Instant)] =
    val noDate = AccessDenied("AWS authentication requires a valid Date or x-amz-date header")
    request.headers.get("x-amz-date") match
      case Some(v) =>
        try Right((v, v, LocalDateTime.parse(v, AmzDateFormat).toInstant(ZoneOffset.UTC)))
        catch case _: DateTimeParseException => Left(noDate)
      case None =>
        request.headers.get("Date") match
          case None => Left(noDate)
          case Some(v) =>
            try
              val instant = ZonedDateTime.parse(v, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant
              Right((v, AmzDateFormat.format(instant.atOffset(ZoneOffset.UTC)), instant))
            catch case _: DateTimeParseException => Left(noDate)

  private def skew(sentTime: String, instant: Instant): Either[S3Error, Unit] =
    val now = clock.instant()
    if Duration.between(instant, now).abs().compareTo(MaxSkew) > 0 then
      Left(RequestTimeTooSkewed(sentTime, DateTimeFormatter.ISO_INSTANT.format(now.truncatedTo(ChronoUnit.SECONDS))))
    else Right(())

  private def payload(value: Option[String]): Either[S3Error, String] =
    value match
      case None => Left(InvalidRequest("Missing required header for this request: x-amz-content-sha256"))
      case Some(v) if v == SigV4.UnsignedPayload || StreamingPayloads.contains(v) || isSha256Hex(v) => Right(v)
      case Some(v) =>
        Left(InvalidArgument(
          "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, STREAMING-UNSIGNED-PAYLOAD-TRAILER, " +
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD, STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER, " +
            "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD, STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER " +
            "or a valid sha256 value.",
          Some("x-amz-content-sha256" -> v)))

  /** For a payload this decodes as aws-chunked: `x-amz-decoded-content-length`, and `x-amz-trailer` for a
    * `-TRAILER` payload. `x-amz-trailer` is refused with any payload but those (ECDSA payloads are left alone).
    */
  private def streamingHeaders(headers: Headers, payloadHash: String): Either[S3Error, Option[Streaming]] =
    val trailerHeader = headers.get("x-amz-trailer")
    if Decoded.contains(payloadHash) then
      for
        length <- headers.get("x-amz-decoded-content-length") match
          case None => Left(MissingContentLength())
          case Some(v) =>
            v.toLongOption.filter(n => n >= 0 && v.forall(_.isDigit)).toRight(InvalidArgument(
              "x-amz-decoded-content-length must be a non-negative integer",
              Some("x-amz-decoded-content-length" -> v)))
        trailer <-
          if payloadHash.endsWith("-TRAILER") then
            trailerHeader.flatMap(t => ChecksumAlgorithm.fromHeader(t.trim)).map(Some(_))
              .toRight(InvalidRequest(TrailerNames))
          else if trailerHeader.isDefined then Left(InvalidRequest(TrailerOnly))
          else Right(None)
      yield Some(Streaming(length, trailer))
    else if trailerHeader.isDefined && !payloadHash.startsWith("STREAMING-AWS4-ECDSA") then
      Left(InvalidRequest(TrailerOnly))
    else Right(None)

  /** `host` and every `x-amz-*` header but `x-amz-content-sha256` (already the payload hash) must be signed. */
  private def unsigned(request: HttpRequest, signed: Seq[String]): Either[S3Error, Unit] =
    val names = request.headers.entries.map(_._1.toLowerCase(Locale.ROOT))
    val required = "host" +: names.filter(n => n.startsWith("x-amz-") && n != "x-amz-content-sha256")
    val missing = required.distinct.filterNot(signed.contains).sorted
    if missing.isEmpty then Right(()) else Left(HeadersNotSigned(missing))

  private def malformed(detail: String, region: Option[String] = None): S3Error =
    AuthorizationHeaderMalformed(s"The authorization header is malformed; $detail", region)

object SigV4Authenticator:
  /** The largest difference allowed between the request's time and the server's, as in S3 and rgw. */
  val MaxSkew: Duration = Duration.ofMinutes(15)

  private val Service = "s3"
  private val Terminal = "aws4_request"
  private val Prefix = SigV4.Algorithm + " "
  private val AmzDateFormat =
    DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss'Z'").withResolverStyle(ResolverStyle.STRICT)

  private val UnsupportedMechanism =
    "The authorization mechanism you have provided is not supported. Please use AWS4-HMAC-SHA256."
  private val OneMechanism = "Only one auth mechanism allowed; only the X-Amz-Algorithm query parameter, " +
    "Signature query string parameter or the Authorization header should be specified"
  private val ThreeComponents =
    "the authorization header requires three components: Credential, SignedHeaders, and Signature."
  private val MalformedCredential =
    "the Credential is mal-formed; expecting \"<YOUR-AKID>/YYYYMMDD/REGION/SERVICE/aws4_request\"."

  private val StreamingPayloads = Set(
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
    "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD",
    "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER")

  private val UnsignedTrailer = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"

  /** The payloads decoded as aws-chunked here; the ECDSA ones (SigV4a) are not implemented. */
  private val Decoded = Set(
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", UnsignedTrailer)

  private val TrailerNames = "x-amz-trailer must name one of " +
    ChecksumAlgorithm.values.map(_.headerName).mkString(", ")
  private val TrailerOnly = "x-amz-trailer is only allowed with a STREAMING-*-TRAILER x-amz-content-sha256"

  private final case class Streaming(decodedLength: Long, trailer: Option[ChecksumAlgorithm])

  private enum QueryAuth:
    case Presigned, SigV2

  private def isSha256Hex(v: String): Boolean =
    v.length == 64 && v.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))

  private final case class Checked(
    accessKeyId: String,
    date: String,
    amzDate: String,
    signedHeaders: Seq[String],
    signature: String,
    payloadHash: String,
    streaming: Option[Streaming],
    canonicalUri: String,
    canonicalQuery: String)
