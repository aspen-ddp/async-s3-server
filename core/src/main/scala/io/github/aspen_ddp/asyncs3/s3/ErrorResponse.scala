package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter

/** Renders an [[S3Error]] as S3's XML error document, with the error's own headers. A response to `HEAD` keeps
  * the status but has no body; a `304` has neither body nor `Content-Type`.
  * The document always parses: characters XML 1.0 forbids become U+FFFD in the message, and an extra field or
  * `Resource` holding one is left out.
  */
object ErrorResponse:

  def apply(error: S3Error, resource: String, requestId: String, hostId: String, headRequest: Boolean): HttpResponse =
    if error.status == 304 then return HttpResponse(304, Headers(error.responseHeaders*))
    val headers = Headers(("Content-Type" -> "application/xml") +: error.responseHeaders*)
    if headRequest then
      HttpResponse(error.status, headers)
    else
      val w = XmlWriter().open("Error").leaf("Code", error.code)
      w.leaf("Message", XmlWriter.replaceUnsafe(error.getMessage))
      // A field XML 1.0 cannot carry is left out, so clients can still parse the error code.
      for (name, value) <- error.extraFields :+ ("Resource" -> resource) if XmlWriter.isXmlSafe(value) do
        w.leaf(name, value)
      val bytes = w.leaf("RequestId", requestId).leaf("HostId", hostId).close().toBytes
      HttpResponse(error.status, headers, ByteStream(bytes), Some(bytes.length.toLong))
