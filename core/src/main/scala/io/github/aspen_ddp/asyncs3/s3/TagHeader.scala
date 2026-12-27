package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.ObjectTags

/** `x-amz-tagging`: the tags a write gives its object, written as a query. */
object TagHeader:
  private val Tagging = "x-amz-tagging"

  /** `Empty` without the header. One that does not decode, or is sent twice, is `InvalidArgument`; tags that are no
    * valid set are `InvalidTag`.
    */
  def parse(headers: Headers): Either[S3Error, ObjectTags] = headers.getAll(Tagging) match
    case Vector() => Right(ObjectTags.Empty)
    case Vector(value) =>
      QueryParams.parse(value)
        .toRight(S3Error.InvalidArgument(s"$Tagging is not URL-encoded UTF-8", Some(Tagging -> value)))
        .flatMap(pairs => ObjectTags.of(pairs.entries))
    case values =>
      Left(S3Error.InvalidArgument(s"$Tagging was sent more than once", Some(Tagging -> values.mkString(", "))))
