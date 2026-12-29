package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{XmlReader, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import org.scalatest.funsuite.AnyFunSuite

class LifecycleDocumentSuite extends AnyFunSuite:
  import LifecycleExpiration.{Date, Days, ExpiredDeleteMarker}

  private type Parsed = Either[S3Error, LifecycleConfiguration]

  private def parse(document: String, newId: () => String = () => "generated"): Parsed =
    LifecycleDocument.parse(document.getBytes(UTF_8), newId)

  /** A document of `rules`, each the content of one. */
  private def configuration(rules: String*): Parsed = parse(document(rules*))

  private def document(rules: String*): String =
    rules.map(r => s"<Rule>$r</Rule>").mkString("<LifecycleConfiguration>", "", "</LifecycleConfiguration>")

  private val Enabled = "<Status>Enabled</Status>"
  private val Everything = "<Filter/>"
  private val OneDay = "<Expiration><Days>1</Days></Expiration>"
  private val Abort = "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>" +
    "</AbortIncompleteMultipartUpload>"
  private val Tag = "<Tag><Key>k</Key><Value>v</Value></Tag>"
  private val Greater = "<ObjectSizeGreaterThan>10</ObjectSizeGreaterThan>"
  private val Less = "<ObjectSizeLessThan>20</ObjectSizeLessThan>"

  private def expiration(content: String): Parsed =
    configuration(s"$Enabled$Everything<Expiration>$content</Expiration>")
  private def filter(content: String, action: String = OneDay): Parsed =
    configuration(s"$Enabled<Filter>$content</Filter>$action")
  private def noncurrent(content: String): Parsed =
    configuration(s"$Enabled$Everything<NoncurrentVersionExpiration>$content</NoncurrentVersionExpiration>")
  private def abort(content: String): Parsed =
    configuration(s"$Enabled$Everything<AbortIncompleteMultipartUpload>$content</AbortIncompleteMultipartUpload>")

  private def assertCode(code: String)(results: (String, Parsed)*): Unit =
    for (clue, result) <- results do assert(result.left.toOption.map(_.code).contains(code), s"$clue: $result")

  private def assertRule(result: Parsed, filter: LifecycleFilter = LifecycleFilter(),
    expiration: Option[LifecycleExpiration] = Some(Days(1)), abortAfter: Option[Int] = None,
    noncurrent: Option[NoncurrentExpiration] = None): Unit =
    assert(result.map(_.rules) == Right(Vector(
      LifecycleRule("generated", enabled = true, filter, expiration, abortAfter, noncurrent))))

  test("a document is read, white space between its elements and the namespace ignored, in its order"):
    val result = parse(
      """<?xml version="1.0" encoding="UTF-8"?>
        |<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        |  <Rule>
        |    <Expiration>
        |      <Days> 30 </Days>
        |    </Expiration>
        |    <ID>logs &amp; more</ID>
        |    <Filter>
        |      <And>
        |        <Tag><Value>v</Value><Key>k</Key></Tag>
        |        <ObjectSizeLessThan>20</ObjectSizeLessThan>
        |        <Prefix>logs/</Prefix>
        |        <ObjectSizeGreaterThan>10</ObjectSizeGreaterThan>
        |        <Tag><Key>a</Key><Value/></Tag>
        |      </And>
        |    </Filter>
        |    <Status>Enabled</Status>
        |  </Rule>
        |  <Rule>
        |    <ID>a</ID>
        |    <Prefix>tmp/</Prefix>
        |    <Status>Disabled</Status>
        |    <AbortIncompleteMultipartUpload>
        |      <DaysAfterInitiation>7</DaysAfterInitiation>
        |    </AbortIncompleteMultipartUpload>
        |    <NoncurrentVersionExpiration>
        |      <NoncurrentDays>5</NoncurrentDays>
        |      <NewerNoncurrentVersions>3</NewerNoncurrentVersions>
        |    </NoncurrentVersionExpiration>
        |  </Rule>
        |</LifecycleConfiguration>""".stripMargin)
    assert(result == Right(LifecycleConfiguration(Vector(
      LifecycleRule("logs & more", enabled = true,
        LifecycleFilter(Some("logs/"), Vector("k" -> "v", "a" -> ""), Some(10), Some(20)), Some(Days(30))),
      LifecycleRule("a", enabled = false, LifecycleFilter(Some("tmp/"), inRule = true), None, Some(7),
        Some(NoncurrentExpiration(5, Some(3))))))))

  test("what is written is read as it was"):
    val prefixes = Seq(LifecycleFilter(), LifecycleFilter(Some("")), LifecycleFilter(Some(""), inRule = true),
      LifecycleFilter(Some(" a&<é>/ \r\n"), inRule = true), LifecycleFilter(Some(" a&<é>/ \r\n")))
    val conditions = Seq(
      LifecycleFilter(tags = Vector("&<é" -> "é<&")),
      LifecycleFilter(sizeGreaterThan = Some(0)),
      LifecycleFilter(sizeLessThan = Some(Long.MaxValue)),
      LifecycleFilter(tags = Vector("b" -> "", "a" -> "1")),
      LifecycleFilter(Some(""), Vector("t" -> "v")),
      LifecycleFilter(Some("&<é"), Vector("b" -> " 2 ", "a" -> "1"), Some(1), Some(3)))
    val filters = for (f, i) <- (prefixes ++ conditions).zipWithIndex yield
      LifecycleRule(s"filter $i &<é", enabled = i % 2 == 0, f, Some(Days(i + 1)))
    val actions = Vector(
      LifecycleRule("date", enabled = true, LifecycleFilter(), Some(Date(Instant.parse("2030-01-01T00:00:00Z")))),
      LifecycleRule("marker", enabled = true, LifecycleFilter(), Some(ExpiredDeleteMarker(true))),
      LifecycleRule("no marker", enabled = true, LifecycleFilter(), Some(ExpiredDeleteMarker(false))),
      LifecycleRule("all", enabled = true, LifecycleFilter(Some("a")), Some(Days(Int.MaxValue)), Some(3),
        Some(NoncurrentExpiration(4, Some(5)))),
      LifecycleRule("noncurrent", enabled = true, LifecycleFilter(), None, None, Some(NoncurrentExpiration(4, None))))
    val c = LifecycleConfiguration(filters.toVector ++ actions)
    assert(LifecycleDocument.parse(LifecycleDocument.render(c), () => fail("every rule has an id")) == Right(c))

  test("the document has S3's namespace, and a rule's prefix where it was given"):
    val written = String(LifecycleDocument.render(LifecycleConfiguration(Vector(
      LifecycleRule("a", enabled = true, LifecycleFilter(Some("x"), inRule = true), Some(Days(1))),
      LifecycleRule("b", enabled = false, LifecycleFilter(Some("y")),
        Some(Date(Instant.parse("2030-01-01T00:00:00Z"))))))), UTF_8)
    assert(written == XmlWriter.Declaration + s"""<LifecycleConfiguration xmlns="${XmlWriter.S3Namespace}">""" +
      "<Rule><ID>a</ID><Prefix>x</Prefix><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule>" +
      "<Rule><ID>b</ID><Filter><Prefix>y</Prefix></Filter><Status>Disabled</Status>" +
      "<Expiration><Date>2030-01-01T00:00:00.000Z</Date></Expiration></Rule></LifecycleConfiguration>")

  test("not XML, another root, no rule and unknown elements are MalformedXML"):
    assertCode("MalformedXML")(
      "empty" -> parse(""),
      "not XML" -> parse("<LifecycleConfiguration>"),
      "another root" -> parse(document(Enabled + Everything + OneDay).replace("LifecycleConfiguration", "Lifecycle")),
      "no rule" -> parse("<LifecycleConfiguration/>"),
      "not a rule" -> parse("<LifecycleConfiguration><Role/></LifecycleConfiguration>"),
      "in a rule" -> configuration(s"$Enabled$Everything$OneDay<Color/>"),
      "in a filter" -> filter("<Suffix>a</Suffix>"),
      "in And" -> filter("<And><Prefix>a</Prefix><Suffix>a</Suffix></And>"),
      "And in And" -> filter("<And><And><Prefix>a</Prefix></And></And>"),
      "in a tag" -> filter("<Tag><Key>k</Key><Value>v</Value><Color/></Tag>"),
      "in Expiration" -> expiration("<Days>1</Days><Hours>1</Hours>"),
      "in AbortIncompleteMultipartUpload" -> abort("<DaysAfterInitiation>1</DaysAfterInitiation><Days>1</Days>"),
      "in NoncurrentVersionExpiration" -> noncurrent("<NoncurrentDays>1</NoncurrentDays><Days>1</Days>"),
      "in a leaf" -> configuration(s"$Enabled<Prefix><a/></Prefix>$OneDay"))

  test("text where only elements belong is MalformedXML, lest a rule match more than was meant"):
    assertCode("MalformedXML")(
      "root" -> parse(document(Enabled + Everything + OneDay).replace("<Rule>", "x<Rule>")),
      "rule" -> configuration(s"$Enabled$Everything${OneDay}x"),
      "filter" -> filter("logs/"),
      "And" -> filter("<And>logs/<Prefix/></And>"),
      "expiration" -> expiration("<Days>1</Days>x"))

  test("an element given twice is MalformedXML"):
    val days = "<DaysAfterInitiation>1</DaysAfterInitiation>"
    val rule = Seq("<ID>a</ID>", Enabled, Everything, OneDay, Abort,
      "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>")
    assert(configuration(rule.mkString).isRight)
    assertCode("MalformedXML")(rule.map(e => e -> configuration(rule.mkString + e))*)
    assertCode("MalformedXML")(
      "Prefix" -> configuration(s"$Enabled<Prefix/><Prefix/>$OneDay"),
      "Prefix in And" -> filter(s"<And><Prefix/><Prefix/>$Tag</And>"),
      "GreaterThan" -> filter(s"<And>$Greater$Greater</And>"),
      "LessThan" -> filter(s"<And>$Less$Less</And>"),
      "Key" -> filter("<Tag><Key>k</Key><Key>k</Key></Tag>"),
      "Days" -> expiration("<Days>1</Days><Days>1</Days>"),
      "DaysAfterInitiation" -> abort(days + days),
      "NoncurrentDays" -> noncurrent("<NoncurrentDays>1</NoncurrentDays><NoncurrentDays>1</NoncurrentDays>"))

  test("a Status other than exactly Enabled or Disabled is MalformedXML"):
    val others = for status <- Seq("", "enabled", "DISABLED", " Enabled", "Enabled\n", "On") yield
      s"'$status'" -> configuration(s"<Status>$status</Status>$Everything$OneDay")
    assertCode("MalformedXML")(("none" -> configuration(Everything + OneDay)) +: others*)

  test("neither Filter nor Prefix, both, and no action are MalformedXML"):
    assertCode("MalformedXML")(
      "neither" -> configuration(Enabled + OneDay),
      "both" -> configuration(s"$Enabled<Filter><Prefix>a</Prefix></Filter><Prefix>a</Prefix>$OneDay"),
      "both, empty" -> configuration(s"$Enabled<Filter/><Prefix/>$OneDay"),
      "no action" -> configuration(Enabled + Everything))

  test("a Filter with more than one element outside And is MalformedXML, as is an And without any"):
    assertCode("MalformedXML")(
      "prefix and tag" -> filter(s"<Prefix>a</Prefix>$Tag"),
      "two tags" -> filter("<Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>b</Key><Value>1</Value></Tag>"),
      "two sizes" -> filter(Greater + Less),
      "beside And" -> filter(s"<And>$Greater$Less</And><Prefix>a</Prefix>"),
      "empty And" -> filter("<And/>"))

  test("each kind of filter is read"):
    assertRule(filter("<Prefix>a/</Prefix>"), LifecycleFilter(Some("a/")))
    assertRule(filter(Tag), LifecycleFilter(tags = Vector("k" -> "v")))
    assertRule(filter(Greater), LifecycleFilter(sizeGreaterThan = Some(10)))
    assertRule(filter(Less), LifecycleFilter(sizeLessThan = Some(20)))
    assertRule(filter(s"<And><Prefix>a/</Prefix>$Tag$Greater$Less</And>"),
      LifecycleFilter(Some("a/"), Vector("k" -> "v"), Some(10), Some(20)))
    assertRule(filter("<Prefix> a/ </Prefix>"), LifecycleFilter(Some(" a/ ")))

  test("an empty filter or prefix matches everything"):
    for (scope, shown) <- Seq("<Filter/>" -> LifecycleFilter(), "<Filter></Filter>" -> LifecycleFilter(),
        "<Prefix></Prefix>" -> LifecycleFilter(Some(""), inRule = true),
        "<Filter><Prefix/></Filter>" -> LifecycleFilter(Some(""))) do
      val result = configuration(Enabled + scope + OneDay)
      assertRule(result, shown)
      for key <- Seq("a", "é/b") do
        assert(result.toOption.get.expirationOf(key, 0, ObjectTags.Empty, Instant.EPOCH).isDefined, scope)

  test("an Expiration without exactly one of its elements is MalformedXML, as are the other actions without theirs"):
    assertCode("MalformedXML")(
      "none" -> expiration(""),
      "Days and Date" -> expiration("<Days>1</Days><Date>2030-01-01</Date>"),
      "Days and marker" -> expiration("<Days>1</Days><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker>"),
      "Date and marker" ->
        expiration("<Date>2030-01-01</Date><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker>"),
      "abort" -> abort(""),
      "noncurrent" -> noncurrent(""),
      "only newer versions" -> noncurrent("<NewerNoncurrentVersions>1</NewerNoncurrentVersions>"))

  test("a number, date or truth value that does not parse is MalformedXML"):
    val numbers = Seq("", "x", "1.5", "1d", "99999999999999999999")
    assertCode("MalformedXML")(numbers.flatMap(n => Seq(
      s"Days $n" -> expiration(s"<Days>$n</Days>"),
      s"DaysAfterInitiation $n" -> abort(s"<DaysAfterInitiation>$n</DaysAfterInitiation>"),
      s"NoncurrentDays $n" -> noncurrent(s"<NoncurrentDays>$n</NoncurrentDays>"),
      s"NewerNoncurrentVersions $n" -> noncurrent(
        s"<NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>$n</NewerNoncurrentVersions>"),
      s"GreaterThan $n" -> filter(s"<ObjectSizeGreaterThan>$n</ObjectSizeGreaterThan>"),
      s"LessThan $n" -> filter(s"<ObjectSizeLessThan>$n</ObjectSizeLessThan>")))*)
    assertCode("MalformedXML")(
      "negative GreaterThan" -> filter("<ObjectSizeGreaterThan>-1</ObjectSizeGreaterThan>"),
      "negative LessThan" -> filter("<ObjectSizeLessThan>-1</ObjectSizeLessThan>"))
    assertCode("MalformedXML")(Seq("", "20300101", "2030-1-1", "2030-02-30", "tomorrow", "+10000-01-01",
      "0000-01-01").map(d => s"Date $d" -> expiration(s"<Date>$d</Date>"))*)
    assertCode("MalformedXML")(Seq("", "yes", "1").map(b =>
      s"marker $b" -> expiration(s"<ExpiredObjectDeleteMarker>$b</ExpiredObjectDeleteMarker>"))*)

  test("a Date is midnight UTC, with or without its time, else InvalidArgument"):
    val expected = Some(Date(Instant.parse("2030-01-01T00:00:00Z")))
    for date <- Seq("2030-01-01T00:00:00Z", "2030-01-01T00:00:00.000Z", "2030-01-01", "2030-01-01T02:00:00+02:00") do
      assertRule(expiration(s"<Date>$date</Date>"), expiration = expected)
    assertCode("InvalidArgument")(Seq("2030-01-01T01:00:00Z", "2030-01-01T00:00:00.001Z", "2030-01-01T00:00:00+02:00")
      .map(d => d -> expiration(s"<Date>$d</Date>"))*)

  private def numbered(n: Int): String = s"<ID>$n</ID>$Enabled$Everything$OneDay"

  test("1000 rules are taken, 1001 are InvalidRequest"):
    assert(configuration((1 to 1000).map(numbered)*).map(_.rules.map(_.id)) == Right((1 to 1000).map(_.toString)))
    assertCode("InvalidRequest")("1001" -> configuration((1 to 1001).map(numbered)*))

  test("structure is judged first, then the number of rules, then values"):
    val zero = s"$Enabled$Everything<Expiration><Days>0</Days></Expiration>"
    assertCode("MalformedXML")(
      "after a bad value" -> configuration(zero, Enabled + Everything),
      "after too many" -> configuration((1 to 1001).map(numbered) :+ Everything*),
      "beside a transition" -> configuration(s"$Everything$OneDay<Transition/>"))
    assertCode("InvalidRequest")("too many with a bad value" -> configuration(zero +: (1 to 1000).map(numbered)*))

  test("the same tag key twice, and sizes that nothing is between, are InvalidRequest"):
    def sizes(greater: Long, less: Long) = filter(s"<And><ObjectSizeGreaterThan>$greater</ObjectSizeGreaterThan>" +
      s"<ObjectSizeLessThan>$less</ObjectSizeLessThan></And>")
    assertCode("InvalidRequest")(
      "tags" -> filter(s"<And>$Tag<Tag><Key>k</Key><Value>other</Value></Tag></And>"),
      "equal sizes" -> sizes(10, 10),
      "sizes in reverse" -> sizes(11, 10))
    assert(sizes(9, 10).isRight)

  test("an abort rule takes no tag or size, and a delete marker rule no tag: InvalidRequest"):
    val marker = "<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>"
    assertCode("InvalidRequest")(
      "abort, tag" -> filter(Tag, Abort),
      "abort, tag in And" -> filter(s"<And><Prefix>a</Prefix>$Tag</And>", Abort),
      "abort, tag, beside Days" -> filter(Tag, OneDay + Abort),
      "abort, greater" -> filter(Greater, Abort),
      "abort, less" -> filter(Less, Abort),
      "marker, tag" -> filter(Tag, marker))
    assertRule(filter("<Prefix>a</Prefix>", Abort), LifecycleFilter(Some("a")), None, Some(1))
    assertRule(filter(Greater, marker), LifecycleFilter(sizeGreaterThan = Some(10)), Some(ExpiredDeleteMarker(true)))

  test("an ID has at most 255 characters, else InvalidArgument"):
    def id(value: String) = configuration(s"<ID>$value</ID>$Enabled$Everything$OneDay")
    for character <- Seq("a", "é", "😀") do
      assert(id(character * 255).map(_.rules.map(_.id)) == Right(Vector(character * 255)))
      assertCode("InvalidArgument")(character -> id(character * 256))

  test("an ID used twice is InvalidArgument"):
    val a = s"<ID>a</ID>$Enabled$Everything$OneDay"
    assertCode("InvalidArgument")("twice" -> configuration(a, numbered(1), a))
    assert(configuration(a, a.replace(">a<", ">A<")).isRight)

  test("an attribute, which is not read and may have been meant to narrow a rule, is MalformedXML anywhere"):
    val tag = "<Tag><Key>k</Key><Value>v</Value></Tag>"
    assertCode("MalformedXML")(
      "on an empty prefix" -> filter("""<Prefix value="logs/"/>"""),
      "on a filter" -> configuration(s"""$Enabled<Filter prefix="logs/"/>$OneDay"""),
      "on a rule" -> parse(s"""<LifecycleConfiguration><Rule id="a">$Enabled$Everything$OneDay</Rule>""" +
        "</LifecycleConfiguration>"),
      "on the root" -> parse(s"""<LifecycleConfiguration prefix="logs/"><Rule>$Enabled$Everything$OneDay</Rule>""" +
        "</LifecycleConfiguration>"),
      "on a tag's key" -> filter(tag.replace("<Key>", """<Key prefix="logs/">""")),
      "under And" -> filter(s"""<And><Prefix>a</Prefix>${tag.replace("<Tag>", """<Tag prefix="b">""")}</And>"""),
      "on an action" -> configuration(s"""$Enabled$Everything<Expiration days="9"><Days>1</Days></Expiration>"""))

  test("the namespace declarations and schema hints that a client writes on the root are no attributes"):
    val result = parse(
      s"""<LifecycleConfiguration xmlns="${XmlWriter.S3Namespace}" xmlns:xsi="${XmlReader.XsiNamespace}"
         |  xsi:schemaLocation="${XmlWriter.S3Namespace} s3.xsd"><Rule>$Enabled$Everything$OneDay</Rule>
         |</LifecycleConfiguration>""".stripMargin)
    assertRule(result, LifecycleFilter())

  test("days below 1 are InvalidArgument"):
    assertCode("InvalidArgument")(Seq("0", "-1").flatMap(n => Seq(
      s"Days $n" -> expiration(s"<Days>$n</Days>"),
      s"DaysAfterInitiation $n" -> abort(s"<DaysAfterInitiation>$n</DaysAfterInitiation>"),
      s"NoncurrentDays $n" -> noncurrent(s"<NoncurrentDays>$n</NoncurrentDays>"),
      s"NewerNoncurrentVersions $n" -> noncurrent(
        s"<NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>$n</NewerNoncurrentVersions>")))*)

  test("NewerNoncurrentVersions is at most 100, else InvalidArgument"):
    def newer(n: Int) =
      noncurrent(s"<NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>$n</NewerNoncurrentVersions>")
    assertRule(newer(100), expiration = None, noncurrent = Some(NoncurrentExpiration(1, Some(100))))
    assertCode("InvalidArgument")("101" -> newer(101), "Int.MaxValue" -> newer(Int.MaxValue))

  test("transitions are NotImplemented, which says that there is one storage class"):
    val to = "<Days>1</Days><StorageClass>GLACIER</StorageClass>"
    val old = "<NoncurrentDays>1</NoncurrentDays><StorageClass>GLACIER</StorageClass>"
    val transition = s"<Transition>$to</Transition>"
    for actions <- Seq(transition, OneDay + transition + transition,
        s"<NoncurrentVersionTransition>$old</NoncurrentVersionTransition>") do
      val result = configuration(Enabled + Everything + actions)
      assertCode("NotImplemented")(actions -> result)
      assert(result.left.toOption.exists(_.getMessage.contains("one storage class")), actions)

  test("rules about versions are kept"):
    assertRule(expiration("<ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker>"),
      expiration = Some(ExpiredDeleteMarker(true)))
    assertRule(noncurrent("<NoncurrentDays>2</NoncurrentDays>"), expiration = None,
      noncurrent = Some(NoncurrentExpiration(2, None)))

  test("rules without an id, or with an empty one, get different ones that no other rule gives"):
    val ids = Iterator("given", "one", "one", "last", "two")
    val nameless = Enabled + Everything + OneDay
    val result = parse(document(s"<ID>given</ID>$nameless", nameless, s"<ID/>$nameless", s"<ID>last</ID>$nameless"),
      () => ids.next())
    assert(result.map(_.rules.map(_.id)) == Right(Vector("given", "one", "two", "last")))

  test("what XML 1.0 cannot hold, and so GET could not show, is InvalidRequest"):
    def old(rule: String) = parse("<?xml version=\"1.1\"?>" + document(rule))
    assert(old(Enabled + Everything + OneDay).isRight)
    assertCode("InvalidRequest")(
      "ID" -> old(s"<ID>&#1;</ID>$Enabled$Everything$OneDay"),
      "Prefix" -> old(s"$Enabled<Prefix>&#1;</Prefix>$OneDay"),
      "tag key" -> old(s"$Enabled<Filter><Tag><Key>&#1;</Key><Value/></Tag></Filter>$OneDay"),
      "tag value" -> old(s"$Enabled<Filter><Tag><Key>k</Key><Value>&#1;</Value></Tag></Filter>$OneDay"))
