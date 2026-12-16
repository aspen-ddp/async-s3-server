package io.github.aspen_ddp.asyncs3.http

import scala.concurrent.Future

/** A request as seen on the wire. `rawPath` and `rawQuery` are undecoded, as SigV4 needs them; `rawQuery` is `""`
  * when absent.
  */
final case class HttpRequest(method: String, rawPath: String, rawQuery: String, headers: Headers, body: ByteStream)

/** A response. `contentLength` defaults to `Some(0)`, so a response with a body must set it; `None` means chunked
  * transfer encoding.
  */
final case class HttpResponse(
  status: Int,
  headers: Headers = Headers.empty,
  body: ByteStream = ByteStream.empty,
  contentLength: Option[Long] = Some(0))

trait HttpHandler:
  def handle(request: HttpRequest): Future[HttpResponse]
