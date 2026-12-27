package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.{BucketPolicy, KeyPattern, PublicRules}
import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite

class PolicyDocumentSuite extends AnyFunSuite:

  private def parse(document: String) = PolicyDocument.parse(document.getBytes(UTF_8), "b")

  private def document(statements: String*) = statements.mkString("""{"Statement":[""", ",", """]}""")

  private val Get = "\"s3:GetObject\""
  private val ListBucket = "\"s3:ListBucket\""
  private val Location = "\"s3:GetBucketLocation\""
  private val Everyone = "\"*\""

  private def arn(rest: String) = s"\"arn:aws:s3:::$rest\""
  private val Bucket = arn("b")
  private val AllKeys = arn("b/*")

  /** One statement, its elements as JSON text; `extra` is further elements. */
  private def statement(action: String = Get, resource: String = AllKeys, principal: String = Everyone,
      extra: String = "", effect: String = "Allow") =
    s"""{"Effect":"$effect","Principal":$principal,"Action":$action,"Resource":$resource$extra}"""

  private def policy(action: String = Get, resource: String = AllKeys, principal: String = Everyone,
      extra: String = "", effect: String = "Allow") =
    document(statement(action, resource, principal, extra, effect))

  private def condition(value: String) = s""","Condition":$value"""
  private def prefixes(value: String) = condition(s"""{"StringLike":{"s3:prefix":$value}}""")
  private def exactPrefixes(value: String) = condition(s"""{"StringEquals":{"s3:prefix":$value}}""")

  private def rules(text: String): PublicRules =
    parse(text) match
      case Right(p) => p.rules
      case Left(e) => fail(s"$text: ${e.code}: ${e.getMessage}")

  private def malformed(text: String): Unit =
    val result = parse(text)
    assert(result.left.toOption.map(_.code).contains("MalformedPolicy"), s"${text.take(200)}: $result")

  private def notImplemented(text: String, naming: String): Unit =
    val result = parse(text)
    assert(result.left.toOption.map(_.code).contains("NotImplemented"), s"$text: $result")
    assert(result.left.toOption.exists(_.getMessage.contains(naming)), s"$naming: $result")

  private val ReadAll = PublicRules(read = Vector(KeyPattern("", true)))

  test("each way to write it"):
    val one = statement()
    for text <- Seq(
        s"""{"Statement":$one}""",
        s"""{"Statement":[$one]}""",
        s"""{"Version":"2012-10-17","Statement":$one}""",
        s"""{"Version":"2008-10-17","Id":"anything","Statement":$one}""",
        policy(extra = ""","Sid":"" """),
        policy(extra = ""","Sid":"a sid" """),
        policy(principal = """{"AWS":"*"}"""),
        policy(principal = """{"AWS":["*"]}"""),
        policy(action = s"[$Get]"),
        policy(action = s"""[$Get,"S3:getobject"]"""),
        policy(action = "\"S3:GETOBJECT\""),
        policy(resource = s"[$AllKeys]"),
        policy(resource = """"arn:aws:s3:::b\/\u002a" """)) do
      assert(rules(text) == ReadAll, text)

  test("the rules"):
    assert(rules(policy()) == ReadAll)
    assert(rules(policy(resource = s"[${arn("b/a/x*")},${arn("b/one")}]")) ==
      PublicRules(read = Vector(KeyPattern("a/x", true), KeyPattern("one", false))))
    assert(rules(policy(ListBucket, Bucket)) == PublicRules(listAll = true))
    assert(rules(policy(ListBucket, Bucket, extra = prefixes("""["p/*","q"]"""))) ==
      PublicRules(listPrefixes = Vector(KeyPattern("p/", true), KeyPattern("q", false))))
    assert(rules(policy(ListBucket, Bucket, extra = prefixes("\"q\""))) ==
      PublicRules(listPrefixes = Vector(KeyPattern("q", false))))
    assert(rules(policy(Location, Bucket)) == PublicRules(location = true))
    assert(rules(policy(s"[$Get,$ListBucket,$Location]", s"[$Bucket,$AllKeys]")) ==
      PublicRules(read = Vector(KeyPattern("", true)), listAll = true, location = true))
    val several = document(
      statement(resource = arn("b/x")),
      statement(resource = s"[${arn("b/y")},${arn("b/x")}]"),
      statement(ListBucket, Bucket, extra = prefixes("\"p\"")),
      statement(ListBucket, Bucket, extra = prefixes("""["r","p"]""")),
      statement(ListBucket, Bucket),
      statement(Location, Bucket))
    assert(rules(several) == PublicRules(Vector(KeyPattern("x", false), KeyPattern("y", false)), listAll = true,
      Vector(KeyPattern("p", false), KeyPattern("r", false)), location = true))

  test("tags and attributes, each its own rule, in any case"):
    val keys = Vector(KeyPattern("a/", true), KeyPattern("one", false))
    val resources = s"[${arn("b/a/*")},${arn("b/one")}]"
    for (names, expected) <- Seq(
        Seq("s3:GetObjectTagging", "S3:GETOBJECTTAGGING", "s3:getobjecttagging") -> PublicRules(readTags = keys),
        Seq("s3:GetObjectAttributes", "S3:GETOBJECTATTRIBUTES", "s3:getobjectattributes") ->
          PublicRules(readAttributes = keys));
        name <- names do
      assert(rules(policy(s"\"$name\"", resources)) == expected, name)
      // The bucket beside keys gives nothing
      assert(rules(policy(s"\"$name\"", s"[$Bucket,$AllKeys]")).copy(readTags = Vector.empty,
        readAttributes = Vector.empty).isEmpty, name)
      malformed(policy(s"\"$name\"", Bucket))
      notImplemented(policy(s"\"$name\"", extra = prefixes("\"p\"")), "Condition")
    val several = document(
      statement(s"[$Get,\"s3:GetObjectTagging\"]", arn("b/x")),
      statement("\"s3:GetObjectTagging\"", s"[${arn("b/y")},${arn("b/x")}]"),
      statement("\"s3:GetObjectAttributes\"", arn("b/z")),
      statement("\"s3:GetObjectAttributes\"", arn("b/z")))
    def exact(texts: String*) = texts.map(KeyPattern(_, false)).toVector
    assert(rules(several) ==
      PublicRules(read = exact("x"), readTags = exact("x", "y"), readAttributes = exact("z")))

  test("StringEquals allows listing exactly its prefixes"):
    def exact(texts: String*) = PublicRules(listPrefixes = texts.map(KeyPattern(_, false)).toVector)
    assert(rules(policy(ListBucket, Bucket, extra = exactPrefixes("\"p\""))) == exact("p"))
    assert(rules(policy(ListBucket, Bucket, extra = exactPrefixes("""["p/","q","p/"]"""))) == exact("p/", "q"))
    assert(rules(policy(ListBucket, Bucket, extra = exactPrefixes("\"\""))) == exact(""))
    assert(rules(policy(ListBucket, Bucket, extra = exactPrefixes("\"a$b{c}\""))) == exact("a$b{c}"))
    val both = document(
      statement(ListBucket, Bucket, extra = exactPrefixes("\"p\"")),
      statement(ListBucket, Bucket, extra = prefixes("""["p*","p"]""")))
    assert(rules(both) == PublicRules(listPrefixes = Vector(KeyPattern("p", false), KeyPattern("p", true))))

  test("what MinIO's client sends for a prefix"):
    // Recorded from `mc anonymous set download` on bbb/sub, RELEASE.2025-08-13T08-35-41Z.
    val text = """{"Version":"2012-10-17","Statement":[""" +
      """{"Action":["s3:GetBucketLocation"],"Effect":"Allow","Principal":{"AWS":["*"]},""" +
      """"Resource":["arn:aws:s3:::bbb"],"Sid":""},""" +
      """{"Action":["s3:ListBucket"],"Condition":{"StringEquals":{"s3:prefix":["sub"]}},"Effect":"Allow",""" +
      """"Principal":{"AWS":["*"]},"Resource":["arn:aws:s3:::bbb"],"Sid":""},""" +
      """{"Action":["s3:GetObject"],"Effect":"Allow","Principal":{"AWS":["*"]},""" +
      """"Resource":["arn:aws:s3:::bbb/sub*"],"Sid":""}]}"""
    assert(PolicyDocument.parse(text.getBytes(UTF_8), "bbb") == Right(BucketPolicy(text, PublicRules(
      read = Vector(KeyPattern("sub", true)), listPrefixes = Vector(KeyPattern("sub", false)), location = true))))

  test("what MinIO's client sends, with StringLike"):
    def minio(action: String, resource: String, extra: String = "") =
      s"""{"Action":["$action"],"Effect":"Allow","Principal":{"AWS":["*"]},"Resource":["$resource"],"Sid":""$extra}"""
    val text = s"""{"Version":"2012-10-17","Statement":[${minio("s3:GetBucketLocation", "arn:aws:s3:::b")},""" +
      minio("s3:ListBucket", "arn:aws:s3:::b", ""","Condition":{"StringLike":{"s3:prefix":["p*"]}}""") +
      s""",${minio("s3:GetObject", "arn:aws:s3:::b/p*")}]}"""
    assert(rules(text) == PublicRules(read = Vector(KeyPattern("p", true)),
      listPrefixes = Vector(KeyPattern("p", true)), location = true))

  test("a resource that no action applies to gives nothing"):
    assert(rules(policy(ListBucket, s"[$Bucket,$AllKeys]")) == PublicRules(listAll = true))
    assert(rules(policy(Get, s"[$Bucket,$AllKeys]")) == ReadAll)

  test("the text is kept"):
    val text = "{\n  \"Version\": \"2012-10-17\",\n  \"Id\": \"é \\u002a \\/\",\n  \"Statement\": " +
      statement(action = "\"S3:getObject\"") + "\n}\n"
    val bytes = text.getBytes(UTF_8)
    val parsed = parse(text)
    assert(parsed == Right(BucketPolicy(text, ReadAll)))
    assert(parsed.map(_.text.getBytes(UTF_8).toSeq) == Right(bytes.toSeq))

  test("malformed: not the document of a policy"):
    for text <- Seq("", "{", "[]", "\"x\"", "null", "{}",
        // a name twice in one object
        s"""{"Statement":${statement()},"Statement":${statement()}}""",
        policy(extra = ""","Effect":"Allow" """),
        // an unknown element
        s"""{"Statement":${statement()},"Extra":1}""",
        policy(extra = ""","Extra":1"""),
        s"""{"statement":${statement()}}""",
        // a wrong type
        """{"Statement":"x"}""",
        """{"Statement":[1]}""",
        s"""{"Version":1,"Statement":${statement()}}""",
        s"""{"Id":1,"Statement":${statement()}}""",
        policy(extra = ""","Sid":1"""),
        policy(action = "1"),
        policy(action = "[1]"),
        policy(resource = "{}"),
        policy(principal = "1"),
        policy(principal = """{"AWS":1}"""),
        policy(principal = """{"AWS":[]}"""),
        policy(principal = """{"AWS":[1]}"""),
        policy(principal = """{"Other":"*"}"""),
        policy(extra = condition("1")),
        policy(extra = condition("""{"StringLike":"x"}""")),
        policy(extra = condition("""{"StringLike":{}}""")),
        policy(ListBucket, Bucket, extra = prefixes("1")),
        policy(ListBucket, Bucket, extra = prefixes("[]")),
        policy(ListBucket, Bucket, extra = prefixes("null")),
        policy(extra = condition("""{"StringEquals":{}}""")),
        policy(ListBucket, Bucket, extra = exactPrefixes("1")),
        policy(ListBucket, Bucket, extra = exactPrefixes("""["p",1]""")),
        policy(ListBucket, Bucket, extra = exactPrefixes("[]")),
        policy(ListBucket, Bucket, extra = exactPrefixes("null")),
        // a missing element
        """{"Version":"2012-10-17"}""",
        s"""{"Statement":{"Principal":"*","Action":$Get,"Resource":$AllKeys}}""",
        s"""{"Statement":{"Effect":"Allow","Action":$Get,"Resource":$AllKeys}}""",
        s"""{"Statement":{"Effect":"Allow","Principal":"*","Resource":$AllKeys}}""",
        s"""{"Statement":{"Effect":"Allow","Principal":"*","Action":$Get}}""",
        // and others
        """{"Statement":[]}""",
        policy(action = "[]"),
        policy(resource = "[]"),
        policy(effect = "Maybe"),
        policy(principal = "\"me\""),
        policy(principal = "{}"),
        policy(extra = ""","NotPrincipal":"*" """),
        policy(extra = s""","NotAction":$Get"""),
        policy(extra = s""","NotResource":$AllKeys"""),
        s"""{"Version":"2020-01-01","Statement":${statement()}}""",
        policy(action = "\"ec2:Run\""),
        policy(action = "\"s3:\""),
        policy(resource = "\"arn:aws:sqs:::b/*\""),
        policy(resource = "\"b/*\""),
        policy(resource = arn("b/"))) do
      malformed(text)

  test("malformed: another bucket's resource, an action without a resource, NotPrincipal with Allow"):
    for text <- Seq(
        policy(resource = arn("other/*")),
        policy(resource = arn("B/*")),
        policy(resource = s"[$AllKeys,${arn("other/*")}]"),
        policy(resource = Bucket),
        policy(ListBucket, AllKeys),
        policy(Location, AllKeys),
        policy(s"[$Get,$ListBucket]", AllKeys),
        policy(resource = Bucket, effect = "Deny"),
        s"""{"Statement":{"Effect":"Allow","NotPrincipal":"*","Action":$Get,"Resource":$AllKeys}}""") do
      malformed(text)

  test("a body over 20480 bytes is malformed"):
    val text = policy()
    assert(rules(text + " " * (20480 - text.length)) == ReadAll)
    malformed(text + " " * (20481 - text.length))

  test("a fault of shape in any statement is judged before what is not served"):
    malformed(document(statement(effect = "Deny"), statement(resource = arn("other/*"))))
    malformed(policy(action = "\"s3:PutObject\"", extra = ""","Extra":1"""))
    malformed(policy(action = "\"s3:*\"", resource = arn("other/*")))

  test("not implemented: Deny, NotPrincipal, NotAction, NotResource"):
    notImplemented(policy(effect = "Deny"), "Deny")
    notImplemented(s"""{"Statement":{"Effect":"Deny","NotPrincipal":"*","Action":$Get,"Resource":$AllKeys}}""",
      "NotPrincipal")
    notImplemented(s"""{"Statement":{"Effect":"Allow","Principal":"*","NotAction":$Get,"Resource":$AllKeys}}""",
      "NotAction")
    notImplemented(s"""{"Statement":{"Effect":"Allow","Principal":"*","Action":$Get,"NotResource":$AllKeys}}""",
      "NotResource")

  test("not implemented: other principals"):
    notImplemented(policy(principal = """{"AWS":"arn:aws:iam::1:root"}"""), "arn:aws:iam::1:root")
    notImplemented(policy(principal = """{"AWS":["*","x"]}"""), "x")
    notImplemented(policy(principal = """{"Service":"x"}"""), "Service")
    notImplemented(policy(principal = """{"AWS":"*","Federated":"x"}"""), "Federated")

  test("not implemented: other actions"):
    for action <- Seq("s3:*", "s3:Get*", "s3:PutObject", "s3:PutObjectTagging", "s3:DeleteObjectTagging", "*",
        "s3:ListBuc\u212aet") do
      notImplemented(policy(action = s"\"$action\""), action)
    notImplemented(policy(action = s"""[$Get,"s3:DeleteObject"]"""), "s3:DeleteObject")

  test("not implemented: other patterns"):
    for resource <- Seq("*", "arn:aws:s3:::*", "arn:aws:s3:::b*/k", "arn:aws:s3:::b/a*c", "arn:aws:s3:::b/a**",
        "arn:aws:s3:::b/*a*", "arn:aws:s3:::b/a?", "arn:aws:s3:::b/${aws:username}") do
      notImplemented(policy(resource = s"\"$resource\""), resource)
    notImplemented(policy(ListBucket, s"[$Bucket,${arn("b/a?")}]"), "arn:aws:s3:::b/a?")
    for pattern <- Seq("a*c", "a?", "${aws:username}") do
      notImplemented(policy(ListBucket, Bucket, extra = prefixes(s"\"$pattern\"")), s"the StringLike prefix $pattern")

  test("not implemented: wildcards and variables in StringEquals"):
    for value <- Seq("p*", "*", "a*c", "a?", "?", "${aws:username}") do
      notImplemented(policy(ListBucket, Bucket, extra = exactPrefixes(s"\"$value\"")),
        s"the StringEquals prefix $value")
      notImplemented(policy(ListBucket, Bucket, extra = exactPrefixes(s"""["p","$value"]""")),
        s"the StringEquals prefix $value")

  test("not implemented: other conditions"):
    notImplemented(policy(extra = prefixes("\"p\"")), "Condition")
    notImplemented(policy(s"[$ListBucket,$Location]", Bucket, extra = prefixes("\"p\"")), "Condition")
    notImplemented(policy(extra = exactPrefixes("\"p\"")), "Condition")
    notImplemented(policy(s"[$ListBucket,$Location]", Bucket, extra = exactPrefixes("\"p\"")), "Condition")
    for (value, naming) <- Seq(
        """{"StringNotEquals":{"s3:prefix":"p"}}""" -> "StringNotEquals",
        """{"StringEqualsIgnoreCase":{"s3:prefix":"p"}}""" -> "StringEqualsIgnoreCase",
        """{"StringEqualsIfExists":{"s3:prefix":"p"}}""" -> "StringEqualsIfExists",
        """{"stringequals":{"s3:prefix":"p"}}""" -> "stringequals",
        """{"StringEquals":{"S3:Prefix":"p"}}""" -> "S3:Prefix",
        """{"StringEquals":{"s3:delimiter":"/"}}""" -> "s3:delimiter",
        """{"StringEquals":{"s3:prefix":"p","s3:delimiter":"/"}}""" -> "s3:delimiter",
        """{"StringEquals":{"s3:prefix":"p"},"StringLike":{"s3:prefix":"p*"}}""" -> "in one Condition",
        """{"StringLike":{"s3:prefix":"p*"},"StringEquals":{"s3:prefix":"p"}}""" -> "in one Condition",
        """{"StringEquals":{"s3:prefix":"p"},"Bool":{"aws:SecureTransport":true}}""" -> "Bool",
        """{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}""" -> "IpAddress",
        """{"StringLike":{"s3:prefix":"p"},"Bool":{"aws:SecureTransport":true}}""" -> "Bool",
        """{"NumericLessThanEquals":{"s3:max-keys":10}}""" -> "NumericLessThanEquals",
        """{"StringLike":{"s3:delimiter":"/"}}""" -> "s3:delimiter",
        """{"StringLike":{"s3:prefix":"p","s3:delimiter":"/"}}""" -> "s3:delimiter") do
      notImplemented(policy(ListBucket, Bucket, extra = condition(value)), naming)

  test("an empty Condition is none"):
    assert(rules(policy(extra = condition("{}"))) == ReadAll)
    assert(rules(policy(ListBucket, Bucket, extra = condition("{}"))) == PublicRules(listAll = true))

  test("patterns match literal text, or what starts with it"):
    assert(KeyPattern("a/x", false).matches("a/x"))
    assert(!KeyPattern("a/x", false).matches("a/xy"))
    assert(!KeyPattern("a/x", false).matches("A/X"))
    assert(KeyPattern("photos/", true).matches("photos/2026"))
    assert(KeyPattern("photos/", true).matches("photos/"))
    assert(!KeyPattern("photos/", true).matches("photos"))
    assert(KeyPattern("", true).matches(""))

  test("no rules are empty, and any one is not"):
    assert(PublicRules.None.isEmpty)
    for some <- Seq(ReadAll, PublicRules(listAll = true), PublicRules(listPrefixes = Vector(KeyPattern("", false))),
        PublicRules(location = true), PublicRules(readTags = ReadAll.read),
        PublicRules(readAttributes = ReadAll.read)) do
      assert(!some.isEmpty, some)
