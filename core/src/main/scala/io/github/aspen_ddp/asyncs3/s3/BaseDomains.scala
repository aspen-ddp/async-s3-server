package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import java.util.Locale

/** The domains under which a request may name its bucket in the hostname (virtual-hosted addressing): with
  * `s3.example.com`, `photos.s3.example.com` is the bucket `photos`.
  */
object BaseDomains:

  private val Port = ":[0-9]*$".r

  /** `domain` in lowercase, or what is wrong with it. It is labels of letters, digits and inner hyphens (one is enough:
    * `localhost`), without scheme, port or path. The last label is not a number: that is an IP address.
    */
  def validate(domain: String): Either[String, String] =
    val lower = domain.toLowerCase(Locale.ROOT)
    val labels = lower.split("\\.", -1).toSeq
    if !labels.forall(isLabel) then
      Left(s"'$domain' is not a domain name: it must be labels of letters, digits and inner hyphens, separated by " +
        "dots, without scheme, port or path")
    else if labels.last.forall(isDigit) then Left(s"'$domain' is an IP address, not a domain name")
    else Right(lower)

  /** The bucket that the `Host` header names: all that precedes the longest of `domains` it is below, in lowercase,
    * whatever its characters. `None`, for a path-style request, if it is one of `domains` itself, or below none, or if
    * there is not exactly one `Host`.
    */
  private[s3] def bucketOf(headers: Headers, domains: Seq[String]): Option[String] =
    headers.getAll("Host") match
      case Vector(value) =>
        val host = Port.replaceFirstIn(value.trim, "").stripSuffix(".").toLowerCase(Locale.ROOT)
        val lower = domains.map(_.toLowerCase(Locale.ROOT))
        if lower.contains(host) then None
        else
          lower.filter(domain => host.endsWith("." + domain)).maxByOption(_.length)
            .map(domain => host.stripSuffix("." + domain))
            .filter(_.nonEmpty)
      case _ => None

  private def isLabel(s: String): Boolean =
    s.nonEmpty && s.head != '-' && s.last != '-' && s.forall(c => (c >= 'a' && c <= 'z') || isDigit(c) || c == '-')

  private def isDigit(c: Char): Boolean = c >= '0' && c <= '9'
