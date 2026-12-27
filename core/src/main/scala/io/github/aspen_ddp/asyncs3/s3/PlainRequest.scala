package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.SigV4Authenticator.{PresignParameters, PresignedTrailer}
import io.github.aspen_ddp.asyncs3.http.{Headers, HttpRequest}
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.Locale

/** Rewrites a request whose signature has verified, or which has none, to the plain form the operations read: the
  * bucket in the path, and a presigned URL's `x-amz-*` parameters in the headers. Never apply it before a signature is
  * verified: that is of the request as sent.
  */
private[s3] object PlainRequest:

  private val HeaderPrefix = "x-amz-"

  /** What verifying the signature used up, and the session token, which means nothing here. */
  private val NotHeaders =
    PresignParameters.map(_.toLowerCase(Locale.ROOT)) ++ Set("x-amz-content-sha256", "x-amz-security-token")

  /** The plain form of `request`, whose bucket the hostname may name under `baseDomains`. */
  def of(request: HttpRequest, presigned: Boolean, baseDomains: Seq[String]): Either[S3Error, HttpRequest] =
    for
      pathStyle <- withHostBucket(request, baseDomains)
      plain <- if presigned then withQueryHeaders(pathStyle) else Right(pathStyle)
    yield plain

  /** `request` with the bucket its hostname names, if any, in front of its path, which is otherwise as sent. A bucket
    * with a character that no hostname has is `InvalidURI`: in the path, a `/` or an escape would name another one. So
    * is a path that does not start with `/`, unless it is empty (the bucket): `%2Fk` is signed as `/k` is, but would be
    * another key.
    */
  private def withHostBucket(request: HttpRequest, baseDomains: Seq[String]): Either[S3Error, HttpRequest] =
    hostBucket(request, baseDomains).flatMap:
      case None => Right(request)
      case Some(_) if request.rawPath.nonEmpty && !request.rawPath.startsWith("/") => Left(S3Error.InvalidURI())
      case Some(bucket) =>
        val path = if request.rawPath.isEmpty then "/" else request.rawPath
        Right(request.copy(rawPath = "/" + bucket + path))

  /** The bucket that the hostname of `request` names, if any. */
  private def hostBucket(request: HttpRequest, baseDomains: Seq[String]): Either[S3Error, Option[String]] =
    val bucket = BaseDomains.bucketOf(request.headers, baseDomains)
    Either.cond(bucket.forall(_.forall(isHostnameChar)), bucket, S3Error.InvalidURI())

  /** The bucket that the hostname or the path of `request` names, if any, whatever is wrong with the rest. */
  def bucketOf(request: HttpRequest, baseDomains: Seq[String]): Option[String] =
    hostBucket(request, baseDomains).toOption.flatMap: named =>
      named.orElse(Router.splitPath(request.rawPath).toOption.flatten.map((bucket, _) => bucket))

  /** A presigned `request` with the `x-amz-*` parameters of its query (names in any case) as headers too; its path and
    * query stay as they are. SDKs move headers there when they presign. The checksum parameters are ignored, as on AWS:
    * the JavaScript SDK signs an empty body's CRC32 into every PUT's URL.
    *
    * A name or value that no header could have is `InvalidArgument`: metadata is sent back in response headers. A name
    * given different values, in the query or as a header, is `InvalidRequest`, so none of them is silently ignored.
    * `x-amz-trailer` is refused as the header is: it would pass for a checksum of the body, and verify nothing.
    */
  def withQueryHeaders(request: HttpRequest): Either[S3Error, HttpRequest] =
    for
      parameters <- headerParameters(request.rawQuery)
      headers <- merged(request.headers, parameters)
    yield request.copy(headers = headers)

  /** The parameters that stand for headers, in order, names lowercased. */
  private def headerParameters(rawQuery: String): Either[S3Error, Vector[(String, String)]] =
    val parameters = QueryParams.split(rawQuery).toVector.flatMap: (rawName, rawValue) =>
      decode(rawName) match
        case None => Some(Left(S3Error.InvalidURI()))
        case Some(name) => Option.when(isHeader(name.toLowerCase(Locale.ROOT)))(headerParameter(name, rawValue))
    parameters.collectFirst { case Left(error) => error }.toLeft(parameters.collect { case Right(p) => p })

  private def isHeader(name: String): Boolean =
    name.startsWith(HeaderPrefix) && !NotHeaders.contains(name) &&
      !name.startsWith("x-amz-checksum-") && name != "x-amz-sdk-checksum-algorithm"

  private def headerParameter(name: String, rawValue: String): Either[S3Error, (String, String)] =
    for
      _ <- Either.cond(name.forall(isTokenChar), (),
        S3Error.InvalidArgument("The name of an x-amz-* query parameter is not a valid header name"))
      _ <- Either.cond(!name.equalsIgnoreCase("x-amz-trailer"), (), PresignedTrailer)
      value <- decode(rawValue).toRight(S3Error.InvalidURI())
      // Before trimming, which would take a control character off either end.
      _ <- Either.cond(!value.exists(isForbiddenControl), (),
        S3Error.InvalidArgument(s"The value of the query parameter $name contains a control character"))
    yield name.toLowerCase(Locale.ROOT) -> value.trim

  /** `headers` and each parameter they do not hold already, once. */
  private def merged(headers: Headers, parameters: Vector[(String, String)]): Either[S3Error, Headers] =
    val inQuery = parameters.groupMap(_._1)(_._2)
    val names = parameters.map(_._1).distinct
    names.find(name => (inQuery(name) ++ headers.getAll(name).map(_.trim)).distinct.size > 1) match
      case Some(name) => Left(S3Error.InvalidRequest(s"$name is given more than once, with different values"))
      case None =>
        val added = names.filterNot(headers.contains).map(name => name -> inQuery(name).head)
        Right(Headers(headers.entries ++ added))

  /** Percent-decodes to a byte string, as header values are. */
  private def decode(s: String): Option[String] =
    UriCodec.decodeBytes(s, plusIsSpace = true).map(new String(_, ISO_8859_1))

  /** What a lowercased hostname is made of, with the `_` that some have. */
  private def isHostnameChar(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'

  /** RFC 9110's `tchar`, what header names are made of. */
  private[s3] def isTokenChar(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || "!#$%&'*+-.^_`|~".indexOf(c) >= 0

  private def isForbiddenControl(c: Char): Boolean = (c < ' ' && c != '\t') || c == '\u007f'
