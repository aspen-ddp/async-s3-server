package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.xml.XmlWriter

/** Renders an [[S3Error]] as S3's XML error document. A response to `HEAD` keeps the status but has no body. */
object ErrorResponse:

  def apply(error: S3Error, resource: String, requestId: String, headRequest: Boolean): HttpResponse =
    val headers = Headers("Content-Type" -> "application/xml")
    if headRequest then
      HttpResponse(error.status, headers)
    else
      val w = XmlWriter().open("Error").leaf("Code", error.code).leaf("Message", error.getMessage)
      for (name, value) <- error.extraFields do w.leaf(name, value)
      val bytes = w.leaf("Resource", resource).leaf("RequestId", requestId).close().toBytes
      HttpResponse(error.status, headers, ByteStream(bytes), Some(bytes.length.toLong))
