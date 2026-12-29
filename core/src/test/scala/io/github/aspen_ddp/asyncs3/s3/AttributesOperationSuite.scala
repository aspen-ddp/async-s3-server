package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{ByteStream, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.{TestXml, XmlWriter}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** GetObjectAttributes. */
class AttributesOperationSuite extends ObjectAclTesting:

  private type Answer = (HttpResponse, Array[Byte])

  private val All = "ETag,Checksum,ObjectParts,StorageClass,ObjectSize"

  /** One request that needs the parts listing, and one that does not. */
  private val Kinds = Seq("ObjectParts", "ETag")

  private def wanting(attributes: String*): Seq[(String, String)] = attributes.map("x-amz-object-attributes" -> _)

  private def get(world: BucketWorld, key: String, attributes: String, headers: Seq[(String, String)] = Nil,
    who: Option[Credentials] = Some(Creds), query: String = "attributes"): Answer =
    world.request("GET", s"/bucket/$key", query, wanting(attributes) ++ headers, who = who)

  /** What is inside the root of a GetObjectAttributes' answer. */
  private def shown(answer: Answer): String =
    val text = String(answer._2, UTF_8)
    assert(answer._1.status == 200, text)
    assert(answer._1.headers.get("Content-Type").contains("application/xml"))
    assert(answer._1.headers.get("Last-Modified").contains("Sun, 06 Dec 2026 08:09:10 GMT"))
    val start = XmlWriter.Declaration + s"""<GetObjectAttributesResponse xmlns="${XmlWriter.S3Namespace}">"""
    val end = "</GetObjectAttributesResponse>"
    assert(text.startsWith(start) && text.endsWith(end), text)
    text.stripPrefix(start).stripSuffix(end)

  private def sha256(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("SHA-256").digest(bytes)
  private def base64(bytes: Array[Byte]): String = Base64.getEncoder.encodeToString(bytes)

  private val Big = Array.fill[Byte](5 << 20)(1)
  private val End = "end".getBytes(UTF_8)
  private val PartSums = Seq(sha256(Big), sha256(Big), sha256(End))

  /** Uploads `key` in parts of these numbers, all of them `Big` but the last, `End`; with SHA256 checksums if `summed`,
    * else as a client that sends none.
    */
  private def upload(world: BucketWorld, key: String, numbers: Seq[Int], summed: Boolean = false): Unit =
    def ok(answer: Answer): Answer =
      assert(answer._1.status == 200, String(answer._2, UTF_8))
      answer
    val algorithm = if summed then Seq("x-amz-checksum-algorithm" -> "SHA256") else Nil
    val begun = ok(world.request("POST", s"/bucket/$key", "uploads", algorithm))
    val id = TestXml.child(TestXml.parse(begun._2), "UploadId").get
    val parts = numbers.map: n =>
      val bytes = if n == numbers.last then End else Big
      val sum = if summed then Seq("x-amz-checksum-sha256" -> base64(sha256(bytes))) else Nil
      val sent = ok(world.stream("PUT", s"/bucket/$key", s"partNumber=$n&uploadId=$id",
        sum :+ ("Content-Length" -> bytes.length.toString), ByteStream(bytes), Some(Creds)))
      s"<Part><PartNumber>$n</PartNumber><ETag>${sent._1.headers.get("ETag").get}</ETag></Part>"
    ok(world.request("POST", s"/bucket/$key", s"uploadId=$id",
      body = parts.mkString("<CompleteMultipartUpload>", "", "</CompleteMultipartUpload>")))

  /** The real backend, recording the reads of an object. Without `judges`, it never calls `select`. */
  private class Recording(inner: InMemoryBackend, judges: Boolean = true) extends StorageBackend:
    export inner.{headObject as _, *}
    @volatile var calls = Vector.empty[String]
    def headObject(request: HeadObjectRequest) =
      calls :+= "headObject"
      inner.headObject(request)
    override def listObjectParts(request: ListObjectPartsRequest) =
      calls :+= "listObjectParts"
      inner.listObjectParts(if judges then request else request.copy(select = _ => Right(())))

  test("each attribute alone gives its element alone, and all of them S3's order"):
    val world = AclWorld()
    upload(world, "k", Seq(1, 3, 7), summed = true)
    val info = world.info("bucket", "k").get
    assert(info.etag.endsWith("-3"))
    val parts = PartSums.zip(Seq(Big, Big, End)).zipWithIndex.map { case ((sum, bytes), i) =>
      s"<Part><PartNumber>${i + 1}</PartNumber><Size>${bytes.length}</Size>" +
        s"<ChecksumSHA256>${base64(sum)}</ChecksumSHA256></Part>" }
    val elements = Seq(
      "ETag" -> s"<ETag>${info.etag}</ETag>",
      "Checksum" -> (s"<Checksum><ChecksumSHA256>${base64(sha256(PartSums.flatten.toArray))}-3</ChecksumSHA256>" +
        "<ChecksumType>COMPOSITE</ChecksumType></Checksum>"),
      "ObjectParts" -> ("<ObjectParts><PartsCount>3</PartsCount><PartNumberMarker>0</PartNumberMarker>" +
        "<NextPartNumberMarker>3</NextPartNumberMarker><MaxParts>1000</MaxParts><IsTruncated>false</IsTruncated>" +
        parts.mkString + "</ObjectParts>"),
      "StorageClass" -> "<StorageClass>STANDARD</StorageClass>",
      "ObjectSize" -> s"<ObjectSize>${2 * Big.length + End.length}</ObjectSize>")
    for (name, element) <- elements do assert(shown(get(world, "k", name)) == element, name)
    assert(shown(get(world, "k", elements.map(_._1).reverse.mkString(","))) == elements.map(_._2).mkString)

  test("an object that was not uploaded in parts has no ObjectParts, and one without a checksum no Checksum"):
    val world = AclWorld()
    val info = world.info("bucket", "private").get
    val sum = s"<ChecksumCRC64NVME>${info.checksum.get.base64}</ChecksumCRC64NVME>"
    assert(shown(get(world, "private", All)) == s"<ETag>${info.etag}</ETag>" +
      s"<Checksum>$sum<ChecksumType>FULL_OBJECT</ChecksumType></Checksum>" +
      s"<StorageClass>STANDARD</StorageClass><ObjectSize>${info.size}</ObjectSize>")
    assert(shown(get(world, "private", "ObjectParts")).isEmpty)
    // Over HTTP every object gets a checksum.
    val bare = PutObjectRequest(Authorize.Always, "bucket", "bare", 3, ByteStream(End),
      Future.successful(BodyDigests(3, MessageDigest.getInstance("MD5").digest(End), None)), Creds.account)
    Await.result(world.backend.putObject(bare), 5.seconds)
    assert(shown(get(world, "bare", "Checksum")).isEmpty)

  test("the parts are listed for an upload made without a checksum too"):
    val world = AclWorld()
    upload(world, "k", Seq(5))
    assert(shown(get(world, "k", "ObjectParts")).contains(
      "<PartNumber>1</PartNumber><Size>3</Size><ChecksumCRC64NVME>"))

  test("the attributes are separated by commas, in one header or several, and exactly named"):
    val world = AclWorld()
    def ask(headers: (String, String)*) = world.request("GET", "/bucket/private", "attributes", headers)
    val both = shown(get(world, "private", "ETag")) + shown(get(world, "private", "ObjectSize"))
    for headers <- Seq(wanting("ETag, ObjectSize"), wanting("ETag,ObjectSize"), wanting("ObjectSize", "ETag"),
        wanting("ETag,ObjectSize", "ETag")) do
      assert(shown(ask(headers*)) == both, headers)
    for headers <- Seq(Nil, wanting(""), wanting("etag"), wanting("ETag,Nope"), wanting("ETag,"),
        wanting("ETag", "Nope")) do
      assert(refusal(ask(headers*)) == (400, Some("InvalidArgument")), headers)

  test("the parts are listed by page"):
    val world = AclWorld()
    upload(world, "k", 1 to 6)
    def page(headers: (String, String)*) =
      val inner = shown(get(world, "k", "ObjectParts", headers))
      val parts = """<PartNumber>(\d+)</PartNumber><Size>(\d+)</Size>""".r.findAllMatchIn(inner)
        .map(m => m.group(1).toInt -> m.group(2).toInt).toVector
      (inner.stripPrefix("<ObjectParts>").stripSuffix("</ObjectParts>").split("<Part>")(0), parts)
    def head(marker: Int, next: Option[Int], max: Int, truncated: Boolean) =
      s"<PartsCount>6</PartsCount><PartNumberMarker>$marker</PartNumberMarker>" +
        next.fold("")(n => s"<NextPartNumberMarker>$n</NextPartNumberMarker>") +
        s"<MaxParts>$max</MaxParts><IsTruncated>$truncated</IsTruncated>"
    def asking(max: Int, marker: Int) =
      page("x-amz-max-parts" -> max.toString, "x-amz-part-number-marker" -> marker.toString)
    val big = Big.length
    assert(asking(1, 3) == (head(3, Some(4), 1, true), Vector(4 -> big)))
    assert(asking(10, 4) == (head(4, Some(6), 10, false), Vector(5 -> big, 6 -> 3)))
    assert(asking(10, 6) == (head(6, None, 10, false), Vector.empty))
    assert(asking(0, 2) == (head(2, None, 0, false), Vector.empty))
    assert(asking(5000, 5) == (head(5, Some(6), 1000, false), Vector(6 -> 3)))
    assert(page("x-amz-max-parts" -> "2") == (head(0, Some(2), 2, true), Vector(1 -> big, 2 -> big)))
    for name <- Seq("x-amz-max-parts", "x-amz-part-number-marker") do
      val answer = get(world, "k", "ObjectParts", Seq(name -> "x"))
      assert(refusal(answer) == (400, Some("InvalidArgument")), name)
      assert(TestXml.child(TestXml.parse(answer._2), "ArgumentName").contains(name))

  test("the conditions are judged as on HEAD"):
    val world = AclWorld()
    val etag = world.info("bucket", "private").get.etag
    val (before, at) = ("Sun, 06 Dec 2026 08:09:09 GMT", "Sun, 06 Dec 2026 08:09:10 GMT")
    for
      attribute <- Kinds
      (name, value, status) <- Seq(("If-Match", "\"no\"", 412), ("If-Match", s"\"$etag\"", 200),
        ("If-None-Match", s"\"$etag\"", 304), ("If-None-Match", "\"no\"", 200), ("If-Unmodified-Since", before, 412),
        ("If-Unmodified-Since", at, 200), ("If-Modified-Since", at, 304), ("If-Modified-Since", before, 200))
    do
      val clue = s"$attribute $name $value"
      assert(get(world, "private", attribute, Seq(name -> value))._1.status == status, clue)
      assert(world.request("HEAD", "/bucket/private", headers = Seq(name -> value))._1.status == status, clue)

  test("another version, encryption and other methods are refused"):
    val world = AclWorld()
    assert(refusal(get(world, "private", All, query = "attributes&versionId=x")) == (400, Some("InvalidArgument")))
    assert(shown(get(world, "private", All, query = "attributes&versionId=null")) == shown(get(world, "private", All)))
    val encrypted = Seq("x-amz-server-side-encryption-customer-algorithm" -> "AES256")
    assert(refusal(get(world, "private", All, encrypted)) == (501, Some("NotImplemented")))
    val before = world.info("bucket", "private")
    for method <- Seq("PUT", "POST", "DELETE") do
      assert(refusal(world.request(method, "/bucket/private", "attributes", wanting(All), "changed")) ==
        (501, Some("NotImplemented")), method)
    assert(world.info("bucket", "private") == before)

  test("only a request for ObjectParts lists the parts, and each makes one call"):
    @volatile var recording: Recording = null
    val world = AclWorld: inner =>
      recording = Recording(inner)
      recording
    shown(get(world, "private", "ETag,Checksum,StorageClass,ObjectSize"))
    assert(recording.calls == Vector("headObject"))
    recording.calls = Vector.empty
    shown(get(world, "private", All))
    assert(recording.calls == Vector("listObjectParts"))

  private val Denied = (403, Some("AccessDenied"))
  private val Missing = (404, Some("NoSuchKey"))
  private val Every = Vector(KeyPattern("", prefix = true))

  test("a read grant gives the attributes, a write grant does not"):
    val world = AclWorld()
    for attribute <- Kinds do
      world.grant(Permission.Read)
      assert(shown(get(world, "private", attribute, who = Some(Other))) == shown(get(world, "private", attribute)))
      assert(refusal(get(world, "none", attribute, who = Some(Other))) == Missing, attribute)
      world.grant(Permission.Write)
      for key <- Seq("private", "none") do
        assert(refusal(get(world, key, attribute, who = Some(Other))) == Denied, s"$attribute $key")

  test("everyone needs both rights: a policy gives either, an object's ACL only the reading"):
    val world = AclWorld()
    val reading = PublicRules(read = Every)
    val attributes = PublicRules(readAttributes = Every)
    // The rules, and whether they allow `public`, and `private`.
    for (rules, public, privately) <- Seq((PublicRules(), false, false), (reading, false, false),
        (attributes, true, false), (attributes.copy(read = Every), true, true)) do
      world.setRules(rules)
      for
        who <- Seq(Some(Other), None)
        attribute <- Kinds
        (key, allowed) <- Seq("public" -> public, "private" -> privately, "none" -> false)
      do
        val answer = get(world, key, attribute, who = who)
        val clue = s"$rules $attribute $key by $who"
        if allowed then assert(shown(answer) == shown(get(world, key, attribute)), clue)
        else assert(refusal(answer) == Denied, clue)

  test("a missing key is told to who may list it"):
    val world = AclWorld()
    world.setRules(PublicRules(read = Every, readAttributes = Every, listAll = true))
    for attribute <- Kinds; who <- Seq(Some(Creds), Some(Other), None) do
      assert(refusal(get(world, "none", attribute, who = who)) == Missing, s"$attribute by $who")
    assert(refusal(world.request("GET", "/none/k", "attributes", wanting(All))) == (404, Some("NoSuchBucket")))

  test("a refused caller does not learn whether a condition holds"):
    val world = AclWorld()
    // Past the bucket's check, so that it is the object's ACL that refuses.
    world.setRules(PublicRules(readAttributes = Every))
    for
      attribute <- Kinds
      who <- Seq(Some(Other), None)
      condition <- Seq("If-Match" -> "\"no\"", "If-None-Match" -> "*")
    do
      assert(refusal(get(world, "private", attribute, Seq(condition), who)) == Denied, s"$attribute $condition by $who")

  test("what a backend answers without having called select is refused"):
    val world = AclWorld(Recording(_, judges = false))
    world.setRules(PublicRules(readAttributes = Every))
    for who <- Seq(Some(Other), None) do
      assert(refusal(get(world, "public", "ObjectParts", who = who)) == Denied, who)


  test("the attributes of a version by its id, of a missing one and of a marker"):
    val world = VersionedWorld()
    val first = world.put("k", "one").get
    world.put("k", "second")
    def attributes(query: String) =
      world.request("GET", "/bucket/k", query, Seq("x-amz-object-attributes" -> "ObjectSize,ObjectParts"))
    val old = attributes(s"attributes&versionId=$first")
    assert(old._1.status == 200 && old._1.headers.get("x-amz-version-id").contains(first))
    assert(new String(old._2, UTF_8).contains("<ObjectSize>3</ObjectSize>"))
    val marker = world.remove("k").get
    for (query, status, error) <- Seq((s"attributes&versionId=$NoVersion", 404, "NoSuchVersion"),
        (s"attributes&versionId=$marker", 405, "MethodNotAllowed"), ("attributes", 404, "NoSuchKey"),
        ("attributes&versionId=", 400, "InvalidArgument")) do
      for wanted <- Seq("ObjectSize", "ObjectParts") do
        val answer = world.request("GET", "/bucket/k", query, Seq("x-amz-object-attributes" -> wanted))
        assert(refusal(answer) == (status, Some(error)) && marked(answer) == (None, None), s"$query $wanted")
