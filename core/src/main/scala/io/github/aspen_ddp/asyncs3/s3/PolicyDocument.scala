package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.json.{Json, JsonReader}
import io.github.aspen_ddp.asyncs3.storage.{BucketPolicy, KeyPattern, PublicRules}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale

/** The JSON document of PutBucketPolicy. Only a policy whose every statement allows everyone to read is taken: a
  * policy that is taken means exactly what its [[PublicRules]] say.
  */
private[s3] object PolicyDocument:

  /** The largest document accepted, as on AWS. */
  val MaxBytes: Long = 20480

  /** The answer to a larger one. */
  def tooLarge: S3Error = S3Error.MalformedPolicy(s"A bucket policy is at most $MaxBytes bytes")

  private val Versions = Set("2012-10-17", "2008-10-17")
  private val DocumentElements = Set("Version", "Id", "Statement")
  private val StatementElements = Set(
    "Sid", "Effect", "Principal", "NotPrincipal", "Action", "NotAction", "Resource", "NotResource", "Condition")
  private val PrincipalTypes = Set("AWS", "Service", "Federated", "CanonicalUser")

  // The actions served, in lowercase: AWS takes an action in any case.
  private val GetObject = "s3:getobject"
  private val GetObjectTagging = "s3:getobjecttagging"
  private val GetObjectAttributes = "s3:getobjectattributes"
  private val ListBucket = "s3:listbucket"
  private val GetBucketLocation = "s3:getbucketlocation"
  /** Those that apply to keys. The others apply to the bucket. */
  private val OnKeys = Set(GetObject, GetObjectTagging, GetObjectAttributes)
  private val Served = OnKeys ++ Set(ListBucket, GetBucketLocation)

  private val ArnPrefix = "arn:aws:s3:::"

  // The condition operators served, each on this key alone. Any other spelling is not served.
  private val StringLike = "StringLike"
  private val StringEquals = "StringEquals"
  private val PrefixOperators = Set(StringLike, StringEquals)
  private val PrefixKey = "s3:prefix"

  /** What a statement's resource names. */
  private enum Resource:
    case TheBucket
    /** Keys of the bucket; `None` if their pattern is not served. */
    case Keys(pattern: Option[KeyPattern])
    /** More than this bucket could be meant, so it may be either of the above. Not served. */
    case Unknown

  /** A statement of good shape: what it gives, and in `unserved` what it says that is not served. Its rules mean
    * nothing unless `unserved` is empty.
    */
  private final case class Statement(rules: PublicRules, unserved: Option[String])

  /** The policy of a document put to `bucket`. The shape of every statement is judged first (`MalformedPolicy`), then
    * whether all it says is served (`NotImplemented`).
    */
  def parse(body: Array[Byte], bucket: String): Either[S3Error, BucketPolicy] =
    for
      _ <- Either.cond(body.length <= MaxBytes, (), tooLarge)
      json <- JsonReader.parse(body).left.map(S3Error.MalformedPolicy(_))
      document <- fields(json, "The policy", DocumentElements)
      _ <- optionalString(document, "Id")
      version <- optionalString(document, "Version")
      _ <- check(version.forall(Versions), "Unknown policy Version")
      statement <- required(document, "Statement")
      items <- statement match
        case one: Json.Obj => Right(Vector(one))
        case Json.Arr(all) if all.nonEmpty => Right(all)
        case _ => malformed("Statement is an object, or an array of at least one")
      statements <- each(items)(parseStatement(_, bucket))
      _ <- statements.flatMap(_.unserved).headOption
        .map(what => S3Error.NotImplemented(s"Not implemented in a bucket policy: $what")).toLeft(())
    yield
      val rules = statements.map(_.rules)
      // The text is valid UTF-8, as it was read, so it encodes back to the bytes that were put.
      BucketPolicy(new String(body, UTF_8), PublicRules(
        rules.flatMap(_.read).distinct,
        rules.exists(_.listAll),
        rules.flatMap(_.listPrefixes).distinct,
        rules.exists(_.location),
        rules.flatMap(_.readTags).distinct,
        rules.flatMap(_.readAttributes).distinct))

  private def parseStatement(json: Json, bucket: String): Either[S3Error, Statement] =
    for
      s <- fields(json, "A statement", StatementElements)
      _ <- optionalString(s, "Sid")
      effect <- required(s, "Effect")
      _ <- check(effect == Json.Str("Allow") || effect == Json.Str("Deny"), "Effect is Allow or Deny")
      principal <- oneOf(s, "Principal", "NotPrincipal")
      (principalName, who) = principal
      _ <- check(principalName == "Principal" || effect == Json.Str("Deny"), "NotPrincipal can only be used with Deny")
      otherPrincipal <- parsePrincipal(who)
      action <- oneOf(s, "Action", "NotAction")
      (actionName, actionValue) = action
      actions <- strings(actionValue, actionName)
      _ <- each(actions)(checkAction)
      resource <- oneOf(s, "Resource", "NotResource")
      (resourceName, resourceValue) = resource
      arns <- strings(resourceValue, resourceName)
      resources <- each(arns)(arn => parseResource(arn, bucket).map(arn -> _))
      lowered = actions.map(lowercase)
      // An action or resource given by its negation names nothing to compare.
      positive = if actionName == "Action" && resourceName == "Resource" then actions else Vector.empty
      _ <- each(positive)(checkApplies(_, resources.map(_._2)))
      condition <- s.get("Condition").map(parseCondition).getOrElse(Right(Vector.empty))
      prefixes = servedPrefixes(condition, lowered)
    yield
      val unserved = Vector(
        Option.when(principalName != "Principal")(principalName),
        Option.when(actionName != "Action")(actionName),
        Option.when(resourceName != "Resource")(resourceName),
        Option.when(effect == Json.Str("Deny"))("Effect Deny"),
        otherPrincipal,
        actions.find(a => !Served(lowercase(a))).map(a => s"the action $a"),
        resources.collectFirst:
          case (arn, Resource.Keys(None) | Resource.Unknown) => s"the resource $arn",
        prefixes.left.toOption
      ).flatten.headOption
      val patterns = resources.collect { case (_, Resource.Keys(Some(pattern))) => pattern }
      def onKeys(action: String) = if lowered.contains(action) then patterns else Vector.empty
      val onBucket = resources.exists(_._2 == Resource.TheBucket)
      val list = onBucket && lowered.contains(ListBucket)
      val conditional = prefixes.toOption.flatten
      Statement(
        PublicRules(
          read = onKeys(GetObject),
          listAll = list && conditional.isEmpty,
          listPrefixes = conditional.filter(_ => list).getOrElse(Vector.empty),
          location = onBucket && lowered.contains(GetBucketLocation),
          readTags = onKeys(GetObjectTagging),
          readAttributes = onKeys(GetObjectAttributes)),
        unserved)

  /** `Right` for a principal of good shape, holding what of it is not served if it is not everyone. */
  private def parsePrincipal(json: Json): Either[S3Error, Option[String]] =
    json match
      case Json.Str("*") => Right(None)
      case Json.Obj(types) if types.nonEmpty =>
        for
          parsed <- each(types): (name, value) =>
            if PrincipalTypes(name) then strings(value, s"Principal $name").map(name -> _)
            else malformed(s"Unknown kind of principal: $name")
        yield parsed.collectFirst:
          case (name, ids) if name != "AWS" => s"a $name principal"
          case (_, ids) if ids.exists(_ != "*") => s"the principal ${ids.find(_ != "*").get}"
      case _ => malformed("Principal is \"*\", or an object naming principals")

  private def checkAction(action: String): Either[S3Error, Unit] =
    val a = lowercase(action)
    check(a == "*" || (a.startsWith("s3:") && a.length > 3), s"Invalid action: $action")

  /** Only an ASCII name is lowercased: some other characters have ASCII letters as their lowercase. */
  private def lowercase(action: String): String =
    if action.forall(_ < 128) then action.toLowerCase(Locale.ROOT) else action

  private def parseResource(arn: String, bucket: String): Either[S3Error, Resource] =
    if arn == "*" then Right(Resource.Unknown)
    else if !arn.startsWith(ArnPrefix) then malformed(s"Invalid resource: $arn")
    else
      val path = arn.substring(ArnPrefix.length)
      val slash = path.indexOf('/')
      val name = if slash < 0 then path else path.substring(0, slash)
      if name.contains('*') || name.contains('?') || name.contains("${") then Right(Resource.Unknown)
      else if name != bucket then malformed(s"A resource of another bucket: $arn")
      else if slash < 0 then Right(Resource.TheBucket)
      else if slash == path.length - 1 then malformed(s"Invalid resource: $arn")
      else Right(Resource.Keys(pattern(path.substring(slash + 1))))

  /** `text` as a pattern, if it is literal but for one `*` at its end. */
  private def pattern(text: String): Option[KeyPattern] =
    val star = text.indexOf('*')
    if text.contains('?') || text.contains("${") || (star >= 0 && star != text.length - 1) then None
    else if star < 0 then Some(KeyPattern(text, false))
    else Some(KeyPattern(text.dropRight(1), true))

  /** `text` as the pattern of itself alone. `None` if it has a wildcard, which StringEquals takes literally but people
    * would misread, or a variable.
    */
  private def exact(text: String): Option[KeyPattern] =
    Option.when(!text.contains('*') && !text.contains('?') && !text.contains("${"))(KeyPattern(text, false))

  /** An action that is served needs a resource it applies to. Others are refused anyway. */
  private def checkApplies(action: String, resources: Vector[Resource]): Either[S3Error, Unit] =
    val applies: Resource => Boolean = lowercase(action) match
      case onKeys if OnKeys(onKeys) => _ != Resource.TheBucket
      case ListBucket | GetBucketLocation => r => r == Resource.TheBucket || r == Resource.Unknown
      case _ => _ => true
    check(resources.exists(applies), s"The action $action applies to no resource of its statement")

  /** Each operator of a condition with its keys and their values. */
  private def parseCondition(json: Json): Either[S3Error, Vector[(String, Vector[(String, Vector[Json])])]] =
    def scalar(value: Json) = value match
      case _: (Json.Str | Json.Num | Json.Bool) => true
      case _ => false
    json match
      case Json.Obj(operators) =>
        each(operators):
          case (operator, Json.Obj(keys)) if keys.nonEmpty =>
            each(keys): (key, value) =>
              val values = value match
                case Json.Arr(items) => items
                case one => Vector(one)
              // These operators compare text, so what is not a string is of the wrong type.
              val typed = values.nonEmpty && values.forall(scalar) &&
                (!PrefixOperators(operator) || key != PrefixKey || values.forall(_.isInstanceOf[Json.Str]))
              check(typed, s"Invalid value in Condition $operator $key").map(_ => key -> values)
            .map(operator -> _)
          case (operator, _) => malformed(s"The condition $operator is an object of at least one key")
      case _ => malformed("Condition is an object")

  /** The prefixes a condition of good shape restricts listing to, `None` if there is no condition; `Left` names what
    * of it is not served. What is served is one operator, `StringLike` or `StringEquals`, on `s3:prefix` alone, where
    * listing is the sole action.
    */
  private def servedPrefixes(
    condition: Vector[(String, Vector[(String, Vector[Json])])],
    actions: Vector[String]): Either[String, Option[Vector[KeyPattern]]] =
    val other = condition.collectFirst:
      case (operator, _) if !PrefixOperators(operator) => s"the condition $operator"
    .orElse(condition.flatMap(_._2).collectFirst:
      case (key, _) if key != PrefixKey => s"the condition key $key")
    if condition.isEmpty then Right(None)
    else if other.isDefined then Left(other.get)
    // AWS would ask for both to hold, where the rules would let either do.
    else if condition.size > 1 then Left(s"$StringLike and $StringEquals in one Condition")
    else if actions.exists(_ != ListBucket) then Left("a Condition on an action other than s3:ListBucket")
    else
      val operator = condition.head._1
      val toPattern = if operator == StringEquals then exact else pattern
      val texts = condition.flatMap(_._2).flatMap(_._2).collect { case Json.Str(text) => text }
      texts.find(toPattern(_).isEmpty) match
        case Some(text) => Left(s"the $operator prefix $text")
        case None => Right(Some(texts.flatMap(toPattern)))

  private def malformed(message: String): Left[S3Error, Nothing] = Left(S3Error.MalformedPolicy(message))

  private def check(condition: Boolean, message: => String): Either[S3Error, Unit] =
    Either.cond(condition, (), S3Error.MalformedPolicy(message))

  /** The elements of an object that has no others than `known`. */
  private def fields(json: Json, what: String, known: Set[String]): Either[S3Error, Map[String, Json]] =
    json match
      case Json.Obj(all) =>
        all.map(_._1).find(!known(_)) match
          case Some(name) => malformed(s"Unknown element: $name")
          case None => Right(all.toMap)
      case _ => malformed(s"$what is an object")

  private def required(elements: Map[String, Json], name: String): Either[S3Error, Json] =
    elements.get(name).toRight(S3Error.MalformedPolicy(s"Missing element: $name"))

  private def optionalString(elements: Map[String, Json], name: String): Either[S3Error, Option[String]] =
    elements.get(name) match
      case None => Right(None)
      case Some(Json.Str(value)) => Right(Some(value))
      case Some(_) => malformed(s"$name is a string")

  /** The one of two elements that is there, with its name. */
  private def oneOf(elements: Map[String, Json], name: String, not: String): Either[S3Error, (String, Json)] =
    (elements.get(name), elements.get(not)) match
      case (Some(value), None) => Right(name -> value)
      case (None, Some(value)) => Right(not -> value)
      case _ => malformed(s"A statement has $name or $not")

  /** A string, or an array of at least one. */
  private def strings(json: Json, what: String): Either[S3Error, Vector[String]] =
    val items = json match
      case Json.Arr(all) => all
      case one => Vector(one)
    val values = items.collect { case Json.Str(value) => value }
    check(values.nonEmpty && values.size == items.size, s"$what is a string, or an array of at least one")
      .map(_ => values)
