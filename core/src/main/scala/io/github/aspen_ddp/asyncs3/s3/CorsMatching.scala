package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.http.Headers
import io.github.aspen_ddp.asyncs3.storage.{CorsConfiguration, CorsRule}
import java.util.Locale

/** Which CORS rule a request matches, and the headers that rule answers it with. */
private[s3] object CorsMatching:

  /** What goes on every response to a request with an `Origin` to a bucket with rules, matched or not: a shared cache
    * must not give one origin's answer to another.
    */
  val Vary: (String, String) = "Vary" -> "Origin, Access-Control-Request-Headers, Access-Control-Request-Method"

  private val AnyOrigin = "*"

  /** The first rule that allows `origin`, `method` and every header of `requested`. */
  def rule(c: CorsConfiguration, origin: String, method: String, requested: Vector[String] = Vector.empty)
    : Option[CorsRule] =
    val headers = requested.map(lowercase)
    c.rules.find: rule =>
      rule.allowedOrigins.exists(matches(_, origin)) && rule.allowedMethods.contains(method) &&
        headers.forall(header => rule.allowedHeaders.exists(allowed => matches(lowercase(allowed), header)))

  /** The names a preflight asks for, as sent. */
  def requestedHeaders(headers: Headers): Vector[String] =
    headers.getAll("Access-Control-Request-Headers").flatMap(_.split(',')).map(_.trim).filter(_.nonEmpty)

  /** The headers, but [[Vary]], of a response that `rule` allows. `requested` is a preflight's. */
  def responseHeaders(rule: CorsRule, origin: String, requested: Vector[String] = Vector.empty)
    : Vector[(String, String)] =
    def list(name: String, values: Vector[String]) =
      Option.when(values.nonEmpty)(name -> values.mkString(", "))
    val allowed =
      if rule.allowedOrigins.contains(AnyOrigin) then Vector("Access-Control-Allow-Origin" -> AnyOrigin)
      else Vector("Access-Control-Allow-Origin" -> origin, "Access-Control-Allow-Credentials" -> "true")
    allowed ++ Vector(
      list("Access-Control-Allow-Methods", rule.allowedMethods),
      list("Access-Control-Allow-Headers", requested.map(lowercase)),
      list("Access-Control-Expose-Headers", rule.exposeHeaders),
      rule.maxAgeSeconds.map(age => "Access-Control-Max-Age" -> age.toString)).flatten

  /** Whether `text` is `pattern`, or, for a pattern with a `*`, starts with what is before it and ends with what is
    * after it, the two not overlapping.
    */
  private def matches(pattern: String, text: String): Boolean =
    pattern.indexOf('*') match
      case -1 => text == pattern
      case star =>
        val prefix = pattern.substring(0, star)
        val suffix = pattern.substring(star + 1)
        text.length >= prefix.length + suffix.length && text.startsWith(prefix) && text.endsWith(suffix)

  private def lowercase(s: String): String = s.toLowerCase(Locale.ROOT)
