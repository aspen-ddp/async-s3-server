package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{CorsConfiguration, CorsRule}
import io.github.aspen_ddp.asyncs3.xml.{XmlElement, XmlReader, XmlWriter}

/** The `CORSConfiguration` document of PutBucketCors and GetBucketCors. */
private[s3] object CorsDocument:

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  /** The methods a rule may allow. */
  val Methods: Seq[String] = Seq("GET", "PUT", "POST", "DELETE", "HEAD")

  private val MaxRules = 100
  private val MaxIdCharacters = 255

  private val Root = "CORSConfiguration"
  private val Rule = "CORSRule"
  private val Id = "ID"
  private val AllowedHeader = "AllowedHeader"
  private val AllowedMethod = "AllowedMethod"
  private val AllowedOrigin = "AllowedOrigin"
  private val ExposeHeader = "ExposeHeader"
  private val MaxAgeSeconds = "MaxAgeSeconds"
  private val RuleElements = Set(Id, AllowedHeader, AllowedMethod, AllowedOrigin, ExposeHeader, MaxAgeSeconds)

  /** The rules of a document. All of its structure is judged first (`MalformedXML`), then the number of rules, then
    * their values (`InvalidRequest`).
    */
  def parse(body: Array[Byte]): Either[S3Error, CorsConfiguration] =
    for
      root <- XmlReader.parse(body)
      _ <- Either.cond(root.name == Root && root.children.nonEmpty && root.children.forall(_.name == Rule), (),
        S3Error.MalformedXML())
      rules <- each(root.children)(parseRule)
      _ <- Either.cond(rules.size <= MaxRules, (),
        S3Error.InvalidRequest(s"A CORS configuration has at most $MaxRules rules"))
      _ <- each(rules)(checkValues)
    yield CorsConfiguration(rules)

  def render(c: CorsConfiguration): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace)
    for rule <- c.rules do
      w.open(Rule)
      rule.id.foreach(w.leaf(Id, _))
      rule.allowedHeaders.foreach(w.leaf(AllowedHeader, _))
      rule.allowedMethods.foreach(w.leaf(AllowedMethod, _))
      rule.allowedOrigins.foreach(w.leaf(AllowedOrigin, _))
      rule.exposeHeaders.foreach(w.leaf(ExposeHeader, _))
      rule.maxAgeSeconds.foreach(age => w.leaf(MaxAgeSeconds, age.toString))
      w.close()
    w.close()
    w.toBytes

  /** A rule as its elements say it, its values not yet judged. */
  private def parseRule(e: XmlElement): Either[S3Error, CorsRule] =
    def values(name: String) = e.childrenNamed(name).map(_.text.trim)
    for
      _ <- Either.cond(e.children.forall(c => RuleElements(c.name) && c.children.isEmpty), (), S3Error.MalformedXML())
      id <- e.leafText(Id)
      age <- e.leafText(MaxAgeSeconds)
      maxAge <- age match
        case None => Right(None)
        case Some(text) => text.trim.toIntOption.filter(_ >= 0).map(Some(_)).toRight(S3Error.MalformedXML())
      methods = values(AllowedMethod)
      origins = values(AllowedOrigin)
      _ <- Either.cond(methods.nonEmpty && origins.nonEmpty, (), S3Error.MalformedXML())
    yield CorsRule(methods, origins, values(AllowedHeader), values(ExposeHeader), maxAge, id.map(_.trim))

  /** Origins and header names are sent back in response headers, so they must not be able to break one. */
  private def checkValues(rule: CorsRule): Either[S3Error, Unit] =
    def refused(message: String) = Left(S3Error.InvalidRequest(message))
    if rule.id.exists(id => id.codePointCount(0, id.length) > MaxIdCharacters) then
      refused(s"The ID of a CORS rule has at most $MaxIdCharacters characters")
    // An XML 1.1 document can say what GetBucketCors, in XML 1.0, cannot.
    else if rule.id.exists(!XmlWriter.isXmlSafe(_)) then
      refused("The ID of a CORS rule has a character that XML 1.0 does not allow")
    else
      for
        _ <- each(rule.allowedMethods): method =>
          if Methods.contains(method) then Right(())
          else refused(s"Found unsupported HTTP method in CORS config. Unsupported method is $method")
        _ <- each(rule.allowedOrigins): origin =>
          if wildcards(origin) > 1 then refused(s"AllowedOrigin $origin can not have more than one wildcard")
          else if origin.isEmpty || !origin.forall(c => c > ' ' && c < '\u007f') then
            refused("An AllowedOrigin is empty, or has a character other than visible ASCII")
          else Right(())
        _ <- each(rule.allowedHeaders): header =>
          if wildcards(header) > 1 then refused(s"AllowedHeader $header can not have more than one wildcard")
          else checkHeaderName(AllowedHeader, header)
        _ <- each(rule.exposeHeaders): header =>
          if wildcards(header) > 0 then refused(s"ExposeHeader $header can not have a wildcard")
          else checkHeaderName(ExposeHeader, header)
      yield ()

  private def checkHeaderName(element: String, name: String): Either[S3Error, Unit] =
    Either.cond(name.nonEmpty && name.forall(PlainRequest.isTokenChar), (),
      S3Error.InvalidRequest(s"An $element is not a valid header name"))

  private def wildcards(s: String): Int = s.count(_ == '*')

  /** Every result of `f`, or its first failure. */
  private def each[A, B](values: Vector[A])(f: A => Either[S3Error, B]): Either[S3Error, Vector[B]] =
    values.foldLeft[Either[S3Error, Vector[B]]](Right(Vector.empty)): (done, value) =>
      done.flatMap(results => f(value).map(results :+ _))
