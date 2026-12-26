package io.github.aspen_ddp.asyncs3.storage

/** A bucket's CORS rules, in the order given, which is the order they are tried in. */
final case class CorsConfiguration(rules: Vector[CorsRule])

/** One CORS rule. An allowed origin or header may hold one `*`, which stands for any characters, none included.
  * Values are as the client gave them, trimmed.
  */
final case class CorsRule(
  allowedMethods: Vector[String],
  allowedOrigins: Vector[String],
  allowedHeaders: Vector[String] = Vector.empty,
  exposeHeaders: Vector[String] = Vector.empty,
  maxAgeSeconds: Option[Int] = None,
  id: Option[String] = None)
