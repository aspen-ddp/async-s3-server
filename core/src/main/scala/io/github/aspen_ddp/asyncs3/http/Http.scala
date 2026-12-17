package io.github.aspen_ddp.asyncs3.http

import scala.concurrent.Future

/** A request as seen on the wire. `rawPath` and `rawQuery` are undecoded, as SigV4 needs them; `rawQuery` is `""`
  * when absent. Both are byte strings: each char is one byte of the request target (U+0000 to U+00FF, i.e.
  * ISO-8859-1), so a client's unescaped UTF-8 arrives as several chars. Header values are byte strings in the same
  * way (SigV4 signs the bytes the client sent). Adapters must keep this contract.
  */
final case class HttpRequest(method: String, rawPath: String, rawQuery: String, headers: Headers, body: ByteStream)

/** A response. `contentLength` defaults to `Some(0)`, so a response with a body must set it; `None` means chunked
  * transfer encoding. A response that never has a body (to HEAD, or status 1xx, 204, 205, 304) ignores
  * `contentLength` and `body`: its `Content-Length` header, if any, is the one in `headers`.
  */
final case class HttpResponse(
  status: Int,
  headers: Headers = Headers.empty,
  body: ByteStream = ByteStream.empty,
  contentLength: Option[Long] = Some(0))

trait HttpHandler:
  def handle(request: HttpRequest): Future[HttpResponse]
