package io.github.aspen_ddp.asyncs3.http

/** Ordered HTTP headers. Names keep the case they were given; lookups ignore case. */
final case class Headers(entries: Vector[(String, String)]):

  def get(name: String): Option[String] =
    entries.collectFirst { case (n, v) if n.equalsIgnoreCase(name) => v }

  def getAll(name: String): Vector[String] =
    entries.collect { case (n, v) if n.equalsIgnoreCase(name) => v }

  def contains(name: String): Boolean = entries.exists((n, _) => n.equalsIgnoreCase(name))

  def add(name: String, value: String): Headers = Headers(entries :+ (name -> value))

  /** Replaces every existing header of that name (any case) with a single one, which moves to the end. */
  def set(name: String, value: String): Headers =
    Headers(entries.filterNot((n, _) => n.equalsIgnoreCase(name)) :+ (name -> value))

object Headers:
  val empty: Headers = Headers(Vector.empty)

  def apply(pairs: (String, String)*): Headers = Headers(pairs.toVector)
