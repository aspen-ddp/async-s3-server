package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{Headers, HttpRequest, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CorsConfiguration, GetBucketCorsRequest, StorageBackend}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

/** What the CORS rules of a bucket do to responses: the answers to preflights, and the headers of every other response
  * to a request with an `Origin`. The rules are looked up for whoever asks, as a browser that asks has no account: what
  * is found is used only to match.
  */
private[s3] final class CorsResponses(backend: StorageBackend, baseDomains: Seq[String])(using ExecutionContext):
  import CorsResponses.*

  /** The answer to `request`, an `OPTIONS`, which is not authenticated: no signature is looked at, nor the rest of the
    * query, nor whether the key exists or is too long. The body is cancelled unread. A bucket that is missing and one
    * without rules are refused alike, so that names cannot be probed.
    */
  def preflight(request: HttpRequest): Future[HttpResponse] =
    request.body.cancel()
    val asked =
      for
        resource <- resourceOf(request)
        _ <- Either.cond(request.headers.contains(Origin), (),
          S3Error.BadRequest("Insufficient information. Origin request header needed."))
        method = request.headers.get(RequestMethod)
        allowed <- method.filter(CorsDocument.Methods.contains)
          .toRight(S3Error.BadRequest(s"Invalid $RequestMethod: ${method.getOrElse("null")}"))
      yield (resource, allowed)
    asked match
      case Left(error) => Future.failed(error)
      case Right((resource, method)) =>
        def refused(message: String, headers: (String, String)*) =
          S3Error.AccessForbidden(message, method, Router.resourceType(resource), headers)
        val rules = bucketOf(resource).fold(Future.successful(None))(lookup).recover:
          case _: S3Error.NoSuchBucket => None
        rules.flatMap:
          case None => Future.failed(refused("CORSResponse: CORS is not enabled for this bucket."))
          case Some(configuration) =>
            corsHeaders(configuration, request, method, CorsMatching.requestedHeaders(request.headers)) match
              case Some(headers) => Future.successful(HttpResponse(200, Headers((headers :+ CorsMatching.Vary)*)))
              case None =>
                Future.failed(refused("CORSResponse: This CORS request is not allowed.", CorsMatching.Vary))

  /** `answer`, the response to `request`, which is not a preflight, with the headers that the rules of its bucket give
    * it. The lookup of the rules starts before `answer` is evaluated, and changes nothing but the headers: if it fails,
    * there are none. Without an `Origin`, or a bucket, there is no lookup; a key that is refused does not matter.
    */
  def decorate(request: HttpRequest, requestId: String)(answer: => Future[HttpResponse]): Future[HttpResponse] =
    val bucket =
      if request.headers.contains(Origin) then PlainRequest.bucketOf(request, baseDomains)
      else None
    bucket match
      case None => answer
      case Some(name) =>
        // Off the caller's thread, which may be the network's, as the operation is.
        Future.delegate:
          val rules = lookup(name).transform:
            case Success(found) => Success(found)
            case Failure(e) =>
              logFailure(e, request, requestId)
              Success(None)
          for
            response <- answer
            found <- rules
          yield found.fold(response)(withHeaders(response, _, request))

  private def withHeaders(response: HttpResponse, rules: CorsConfiguration, request: HttpRequest): HttpResponse =
    val method = request.headers.get(RequestMethod).getOrElse(request.method)
    val added = corsHeaders(rules, request, method, Vector.empty).getOrElse(Vector.empty) :+ CorsMatching.Vary
    response.copy(headers = Headers(response.headers.entries ++ added))

  /** The headers, but `Vary`, by the first rule that allows the request, if one does. Several `Origin` headers, or an
    * empty one, are no origin, which not even `*` allows.
    */
  private def corsHeaders(rules: CorsConfiguration, request: HttpRequest, method: String, requested: Vector[String])
    : Option[Vector[(String, String)]] =
    request.headers.getAll(Origin) match
      case Vector(origin) if origin.nonEmpty =>
        CorsMatching.rule(rules, origin, method, requested).map(CorsMatching.responseHeaders(_, origin, requested))
      case _ => None

  /** The rules of `bucket`. An exception thrown by the backend is a failed lookup too. */
  private def lookup(bucket: String): Future[Option[CorsConfiguration]] =
    try backend.getBucketCors(GetBucketCorsRequest(Authorize.Always, bucket))
    catch case NonFatal(e) => Future.failed(e)

  /** What the URI and the hostname of `request` name; its query is not read. */
  private def resourceOf(request: HttpRequest): Either[S3Error, Resource] =
    PlainRequest.of(request, presigned = false, baseDomains).flatMap(plain => Router.parseResource(plain.rawPath))

  private def logFailure(failure: Throwable, request: HttpRequest, requestId: String): Unit = failure match
    case _: S3Error.NoSuchBucket => ()
    case _ =>
      System.err.println(
        s"Request $requestId (${request.method} ${request.rawPath}): the lookup of CORS rules failed: $failure")
      // An S3Error has no stack trace, and is no surprise.
      if !failure.isInstanceOf[S3Error] then failure.printStackTrace()

private object CorsResponses:
  private val Origin = "Origin"
  private val RequestMethod = "Access-Control-Request-Method"

  private def bucketOf(resource: Resource): Option[String] = resource match
    case Resource.Service => None
    case Resource.Bucket(name) => Some(name)
    case Resource.Object(bucket, _) => Some(bucket)
