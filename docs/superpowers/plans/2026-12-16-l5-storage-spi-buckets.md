# L5 Storage SPI, In-Memory Backend, Buckets Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Define the whole `StorageBackend` interface once (so the Aspen backend, A2, can start), implement its bucket
operations in an in-memory backend, start the `testkit` conformance suite, and serve CreateBucket, DeleteBucket,
HeadBucket, ListBuckets and GetBucketLocation over HTTP.

**Architecture:** A new `core` package `storage` holds the SPI: S3-shaped operations taking request case classes (so
later phases add fields with defaults without breaking backends), failing their Futures with `S3Error`s. Backends
own their `ExecutionContext` and their consistency; the core owns HTTP, validation, digests, XML and the
conditional/range decisions, which it hands to the backend as a function so they run against one snapshot. A new
`testkit` module publishes an abstract ScalaTest suite every backend runs against itself. `S3Handler` takes a
`StorageBackend` and dispatches the bucket operations through a new `BucketOperations`.

**Tech Stack:** Scala 3.7.3 (quiet syntax), sbt, ScalaTest 3.2.18, JDK StAX (`javax.xml.stream`) for request XML,
Netty 4.2 (tests only in this chunk).

**Spec:** `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md` (chunk L5; "Core library shape";
"Anti-goals"). Repository conventions: `CLAUDE.md`. Follow-ups: `Backlog.txt`.

## Global Constraints

- Scala `3.7.3`, quiet syntax, `scalacOptions ++= Seq("-feature", "-deprecation")`, organization `io.github.aspen-ddp`,
  version `0.1-SNAPSHOT`; packages under `io.github.aspen_ddp.asyncs3`
- Concurrency is `scala.concurrent.Future` with an explicitly supplied `ExecutionContext`
- `core` has no library dependencies besides ScalaTest (test scope) and none on any HTTP server
- No body is buffered whole. A request body the protocol bounds (CreateBucket's XML) is read with a byte limit
- Do not diverge from S3 behaviour: exact error codes, statuses and document shapes; `../ceph/src/rgw` decides
  where AWS's documentation is unclear
- Phase 1 authorization: any valid key has full access to every bucket; the bucket's creator is recorded as owner
- Phase 2/3 features are refused with `NotImplemented`, never half-built
- Work on `main`; run `sbt test` (all modules) before each commit

## Decisions (rulings made while planning)

- **Owner identity is the access key id.** It is the only identity Phase 1 has. `ListBuckets` reports it as both
  `<ID>` and `<DisplayName>`. Phase 2 can map keys to canonical user ids behind the same field
- **ListBuckets lists the requester's buckets** (`listBuckets(owner)`), as S3 and rgw do, though Phase 1 lets any
  key use any bucket. The newer `max-buckets`, `continuation-token`, `prefix` and `bucket-region` parameters are
  ignored (the whole list, one page)
- **Re-creating your own bucket:** the backend fails with `BucketAlreadyOwnedByYou`; the core answers `200` in
  `us-east-1` (AWS's legacy behaviour, and rgw's default) and `409 BucketAlreadyOwnedByYou` in any other region.
  Another owner's bucket → `409 BucketAlreadyExists`. The existing bucket is unchanged either way
- **Bucket names** are checked by the core on CreateBucket only (other operations on a bad name simply find no
  bucket: `NoSuchBucket`). Rules, AWS's general-purpose ones as rgw enforces them plus AWS's reserved affixes:
  3-63 chars of `a-z 0-9 . -`; first and last a letter or digit; no `..`, `.-` or `-.`; not four dot-separated
  decimal numbers; not starting `xn--`, `sthree-` or `amzn-s3-demo-`; not ending `-s3alias`, `--ol-s3`, `.mrap`,
  `--x-s3` or `--table-s3` → `InvalidBucketName` with `BucketName`
- **CreateBucket body:** empty, or `<CreateBucketConfiguration>` (namespace optional) whose optional
  `<LocationConstraint>` (trimmed; empty means none) must equal the handler's region, else
  `400 IllegalLocationConstraintException` with rgw's message. Any other root, or XML that is not well-formed or
  has a DTD → `MalformedXML`. The body is read with a 1 MiB limit (rgw's `rgw_max_put_param_size`); more →
  `MalformedXML`. The body is read to its end (so signature and digests are verified) before the backend is called
- **CreateBucket headers:** `x-amz-bucket-object-lock-enabled: true` → `NotImplemented` (Object Lock is Phase 3).
  `x-amz-acl`, `x-amz-grant-*` and `x-amz-object-ownership` are ignored (Phase 2 permissions)
- **Responses:** CreateBucket `200` with `Location: /<bucket>` and no body; DeleteBucket `204`; HeadBucket `200` with
  `x-amz-bucket-region: <region>`; ListBuckets `ListAllMyBucketsResult` with `CreationDate` as
  `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'` (UTC) and a `BucketRegion` per bucket; GetBucketLocation now fails
  `NoSuchBucket` for a missing bucket
- **DeleteBucket:** `BucketNotEmpty` when the bucket holds any object; multipart uploads in progress do not count
  and are discarded with the bucket (as rgw). The in-memory backend has no objects until L6, so the `BucketNotEmpty`
  conformance test is added in L6
- **SPI evolution:** object operations take request case classes whose later-phase fields default to `None`; a
  Phase 1 backend fails a request that sets one (`precondition`, `source`, `versionId`) with `NotImplemented`
- **`testkit`** is created now (L0 deferred it to "when it first has content"). It depends on `core` and has
  ScalaTest in compile scope, since it publishes a suite. The in-memory backend's run of the suite lives in
  `testkit/src/test`
- **XML reading** uses the JDK's StAX with DTDs and external entities off, building a small immutable tree; L8 and
  L9 reuse it

## Review Focus

- A CreateBucket whose body fails verification (wrong `x-amz-content-sha256`, bad `Content-MD5`, client gone) must
  not create the bucket: the body is verified at its end, so the backend call must come after `readAll` succeeds
- Many concurrent CreateBuckets of one name by different owners: exactly one wins, every other gets
  `BucketAlreadyExists`, and the winner's record is what later reads see
- `HEAD`/`DELETE`/`GET ?location` on a name CreateBucket would reject (`/Bad_Name`): `NoSuchBucket` (`404`), not
  `InvalidBucketName`
- CreateBucket XML variants SDKs send: with and without the S3 namespace, whitespace around the value, an empty
  `<LocationConstraint/>`, an XML declaration; and a hostile one (DOCTYPE with entities) must be `MalformedXML`
  without resolving anything
- A CreateBucket body over 1 MiB is refused as `MalformedXML` after reading at most the limit plus one buffer, and
  the stream is cancelled

---

### Task 1: Storage SPI, in-memory bucket operations, testkit conformance suite

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/StorageBackend.scala` (trait and all SPI types)
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/InMemoryBackend.scala`
- Create: `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit/StorageBackendConformance.scala`
- Create: `testkit/src/test/scala/io/github/aspen_ddp/asyncs3/testkit/InMemoryBackendConformanceSuite.scala`
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/storage/InMemoryBackendSuite.scala`
- Modify: `build.sbt` (add `testkit`, aggregate it)

**Interfaces:**
- Consumes: `S3Error` (`s3`), `ByteStream` (`http`), `BodyDigests`, `ChecksumAlgorithm` (`body`)
- Produces: everything below, in package `io.github.aspen_ddp.asyncs3.storage`;
  `InMemoryBackend(clock: Clock = Clock.systemUTC())(using ExecutionContext) extends StorageBackend`;
  `abstract class StorageBackendConformance extends AnyFunSuite` in `io.github.aspen_ddp.asyncs3.testkit`

The SPI is the design this chunk exists to fix, so it is given in full. Doc comments carry the contracts; keep them.

```scala
package io.github.aspen_ddp.asyncs3.storage

/** A bucket as the backend records it. `owner` is the creator's access key id (Phase 1's only identity). */
final case class BucketInfo(name: String, owner: String, created: Instant)

/** Metadata stored with an object and returned with it. Values are as received (byte strings, as in
  * `HttpRequest`). `user` holds the `x-amz-meta-*` headers, names lowercased without the prefix, in order.
  */
final case class ObjectMetadata(
  contentType: Option[String] = None,
  contentEncoding: Option[String] = None,
  contentDisposition: Option[String] = None,
  contentLanguage: Option[String] = None,
  cacheControl: Option[String] = None,
  expires: Option[String] = None,
  user: Vector[(String, String)] = Vector.empty)

enum ChecksumType:
  case FullObject, Composite

/** A stored checksum: Base64 of the digest (for `Composite`, of the digest of the parts' digests, with the
  * core appending `-N`).
  */
final case class Checksum(algorithm: ChecksumAlgorithm, base64: String, checksumType: ChecksumType = ChecksumType.FullObject)

/** An object's metadata. `etag` has no quotes: 32 lowercase hex digits, or `<hex>-<parts>` for a multipart object.
  * `partsCount` is set for multipart objects. `versionId` is `None` until versioning (Phase 3).
  */
final case class ObjectInfo(
  key: String,
  size: Long,
  etag: String,
  lastModified: Instant,
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksum: Option[Checksum] = None,
  partsCount: Option[Int] = None,
  versionId: Option[String] = None)

/** Bytes `first` to `last` inclusive, within the object (`0 <= first <= last < size`). */
final case class ByteRange(first: Long, last: Long):
  def length: Long = last - first + 1

/** A read object: its metadata, the range served (`None`: all of it) and the bytes of that range. */
final case class ObjectData(info: ObjectInfo, range: Option[ByteRange], body: ByteStream)

/** A condition on the object a write replaces (conditional PUT, Phase 2). */
enum WritePrecondition:
  case IfMatch(etag: String)
  case IfNoneMatch // If-None-Match: *

/** The object a write copies from (CopyObject, Phase 2). */
final case class CopySource(bucket: String, key: String, versionId: Option[String] = None)

/** A PutObject. The backend reads `body` to its end (`length` bytes; the core has already checked the framing),
  * then waits for `digests`, which fails if the body did not verify; only then does it commit, with
  * `etag = digests.md5Hex` and the checksum from `digests`. A failed read or digest commits nothing, and the
  * previous object (if any) stays. A backend that fails before the end cancels `body`.
  */
final case class PutObjectRequest(
  bucket: String,
  key: String,
  length: Long,
  body: ByteStream,
  digests: Future[BodyDigests],
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  precondition: Option[WritePrecondition] = None,
  source: Option[CopySource] = None)

/** A GetObject. `select` sees the object's metadata (from the same snapshot as the bytes) and decides: `Left` to
  * fail (precondition, `304`, `InvalidRange`), `Right(range)` to serve that range or, with `None`, all of it.
  */
final case class GetObjectRequest(
  bucket: String,
  key: String,
  select: ObjectInfo => Either[S3Error, Option[ByteRange]] = _ => Right(None),
  versionId: Option[String] = None)

final case class HeadObjectRequest(bucket: String, key: String, versionId: Option[String] = None)

final case class DeleteObjectRequest(bucket: String, key: String, versionId: Option[String] = None)

/** What a delete did. Phase 1: always the defaults (S3 answers a delete of a missing key with success). */
final case class DeleteResult(versionId: Option[String] = None, deleteMarker: Boolean = false)

final case class ObjectIdentifier(key: String, versionId: Option[String] = None)

/** A listing page, for ListObjects V1 and V2 alike (the core maps marker, start-after and continuation tokens
  * onto `after`). Keys are ordered by their UTF-8 bytes. Only keys starting with `prefix` and greater than `after`
  * are listed; if `after`, past `prefix`, contains `delimiter`, every key sharing `after` up to and including that
  * delimiter is skipped too (that group was already returned, as in rgw). With a delimiter, each key whose rest
  * after `prefix` contains it is listed once as the common prefix `prefix + rest up to and including the
  * delimiter`. Keys and common prefixes, merged in order, count together towards `maxKeys` (0 to 1000).
  */
final case class ListObjectsRequest(
  bucket: String,
  prefix: String = "",
  delimiter: Option[String] = None,
  after: Option[String] = None,
  maxKeys: Int = 1000)

/** `nextAfter` is the last key or common prefix returned, set when `truncated`. */
final case class ListObjectsResult(
  objects: Vector[ObjectInfo],
  commonPrefixes: Vector[String],
  truncated: Boolean,
  nextAfter: Option[String])

final case class UploadInfo(
  key: String,
  uploadId: String,
  initiated: Instant,
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksumAlgorithm: Option[ChecksumAlgorithm] = None)

final case class CreateUploadRequest(
  bucket: String,
  key: String,
  owner: String,
  metadata: ObjectMetadata = ObjectMetadata(),
  checksumAlgorithm: Option[ChecksumAlgorithm] = None)

/** An UploadPart: the body and digests follow `PutObjectRequest`'s contract. A part number already uploaded is
  * replaced. `partNumber` is 1 to 10000 (checked by the core).
  */
final case class UploadPartRequest(
  bucket: String,
  key: String,
  uploadId: String,
  partNumber: Int,
  length: Long,
  body: ByteStream,
  digests: Future[BodyDigests])

final case class PartInfo(partNumber: Int, etag: String, size: Long, lastModified: Instant, checksum: Option[Checksum] = None)

/** A part as CompleteMultipartUpload names it: number, ETag (quotes removed by the core), optional checksum. */
final case class CompletedPart(partNumber: Int, etag: String, checksum: Option[String] = None)

/** A CompleteMultipartUpload. The backend validates `parts` against the stored ones with the core's helper (L9):
  * `InvalidPart`, `InvalidPartOrder`, `EntityTooSmall`; ETag `md5(concatenated part MD5s)-N`. It then makes the
  * object visible and the upload gone, atomically.
  */
final case class CompleteUploadRequest(
  bucket: String,
  key: String,
  uploadId: String,
  parts: Vector[CompletedPart],
  precondition: Option[WritePrecondition] = None)

final case class ListPartsRequest(
  bucket: String,
  key: String,
  uploadId: String,
  afterPart: Option[Int] = None,
  maxParts: Int = 1000)

final case class ListPartsResult(upload: UploadInfo, parts: Vector[PartInfo], truncated: Boolean)

/** Uploads ordered by key (UTF-8 bytes), then by initiation time; `afterKey`/`afterUploadId` and the
  * prefix/delimiter grouping follow `ListObjectsRequest`.
  */
final case class ListUploadsRequest(
  bucket: String,
  prefix: String = "",
  delimiter: Option[String] = None,
  afterKey: Option[String] = None,
  afterUploadId: Option[String] = None,
  maxUploads: Int = 1000)

final case class ListUploadsResult(uploads: Vector[UploadInfo], commonPrefixes: Vector[String], truncated: Boolean)

/** Where S3 data lives. Every method may be called concurrently from any thread. A backend owns its
  * `ExecutionContext` and must be strongly consistent: once a call's Future completes, every later call sees its
  * effect. Failures are `S3Error`s (`NoSuchBucket`, `NoSuchKey`, `NoSuchUpload`, ...); any other failure becomes
  * `InternalError`. Names reaching a backend are valid (the core checks bucket names and key lengths).
  */
trait StorageBackend:
  /** Fails `BucketAlreadyOwnedByYou` if `owner` already has it, `BucketAlreadyExists` if someone else does. */
  def createBucket(name: String, owner: String): Future[BucketInfo]
  /** Fails `NoSuchBucket`, or `BucketNotEmpty` if it holds an object; uploads in progress are discarded with it. */
  def deleteBucket(name: String): Future[Unit]
  def headBucket(name: String): Future[BucketInfo]
  /** `owner`'s buckets, ordered by name. */
  def listBuckets(owner: String): Future[Vector[BucketInfo]]

  def putObject(request: PutObjectRequest): Future[ObjectInfo]
  def getObject(request: GetObjectRequest): Future[ObjectData]
  def headObject(request: HeadObjectRequest): Future[ObjectInfo]
  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult]
  /** One result per identifier, in order. A missing bucket fails the whole call with `NoSuchBucket`. */
  def deleteObjects(bucket: String, objects: Vector[ObjectIdentifier]): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]]
  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult]

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo]
  def uploadPart(request: UploadPartRequest): Future[PartInfo]
  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo]
  def abortMultipartUpload(bucket: String, key: String, uploadId: String): Future[Unit]
  def listParts(request: ListPartsRequest): Future[ListPartsResult]
  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult]
```

- [ ] **Step 1: Add the `testkit` project to `build.sbt`**

`testkit` in directory `testkit`, `.dependsOn(core)`, `commonSettings`, name `async-s3-server-testkit`,
`"org.scalatest" %% "scalatest" % "3.2.18"` in compile scope. Add it to `root`'s `aggregate`.

- [ ] **Step 2: Write the failing tests**

`StorageBackendConformance` (testkit main): `abstract class StorageBackendConformance extends AnyFunSuite` with
`protected def backend: StorageBackend`, `protected given ExecutionContext = ExecutionContext.global` (overridable),
`protected def timeout: FiniteDuration = 10.seconds`, and helpers `uniqueBucket(): String` (`conf-<counter>-<8 random
lowercase hex>`, a valid name) and `uniqueOwner(): String`, plus `failure[E <: S3Error](f: Future[?]): E` that
awaits and returns the failure (fails the test on success or another exception type). Every test uses fresh names
and owners, so a backend may be shared between tests. Tests (names verbatim):

```scala
test("createBucket records the name and owner, and headBucket returns the same record"):
  val (b, o) = (uniqueBucket(), uniqueOwner())
  val info = await(backend.createBucket(b, o))
  assert(info.name == b && info.owner == o)
  assert(await(backend.headBucket(b)) == info)

test("headBucket of a missing bucket fails NoSuchBucket"):
  val b = uniqueBucket()
  assert(failure[S3Error.NoSuchBucket](backend.headBucket(b)).bucket == b)

test("creating your own bucket again fails BucketAlreadyOwnedByYou and keeps the record"):
  // create, then createBucket(b, o) again: BucketAlreadyOwnedByYou(b); headBucket(b) == the first info

test("creating another owner's bucket fails BucketAlreadyExists and keeps the record"):
  // createBucket(b, o1), then createBucket(b, o2): BucketAlreadyExists(b); headBucket(b) == the first info

test("deleteBucket removes the bucket, and the name can be created again by anyone"):
  // create (o1), delete, headBucket → NoSuchBucket, createBucket(b, o2) succeeds with owner o2

test("deleteBucket of a missing bucket fails NoSuchBucket")

test("listBuckets returns only the owner's buckets, ordered by name"):
  // owner o: buckets created in the order z, a, m (names built from one uniqueBucket() base + "-z", "-a", "-m");
  // another owner's bucket in between; listBuckets(o).map(_.name) == sorted names; listBuckets(uniqueOwner()) is empty

test("concurrent creates of one name: exactly one owner wins"):
  // 8 Futures createBucket(b, owner_i) started together; exactly one succeeds; the other 7 fail BucketAlreadyExists;
  // headBucket(b).owner is the winner's owner
```

`InMemoryBackendConformanceSuite` (testkit test): `class InMemoryBackendConformanceSuite extends
StorageBackendConformance: protected val backend = InMemoryBackend()`.

`InMemoryBackendSuite` (core test):

```scala
test("a bucket's creation time comes from the clock"):
  val clock = Clock.fixed(Instant.parse("2026-12-06T08:09:10.123Z"), ZoneOffset.UTC)
  assert(await(InMemoryBackend(clock).createBucket("b1", "o")).created == Instant.parse("2026-12-06T08:09:10.123Z"))

test("object and multipart operations are NotImplemented until their chunks"):
  // each of the 12 non-bucket methods, called with minimal requests, fails S3Error.NotImplemented;
  // putObject and uploadPart cancel the body they were given (use a ByteStream whose cancel() is recorded)
```

- [ ] **Step 3: Run the tests to verify they fail**

Run: `sbt testkit/test core/testOnly '*InMemoryBackendSuite'`
Expected: compilation fails (`StorageBackend`, `InMemoryBackend` not found)

- [ ] **Step 4: Implement the SPI and `InMemoryBackend`**

`StorageBackend.scala` as above (imports `java.time.Instant`, `scala.concurrent.Future`, `S3Error`, `ByteStream`,
`BodyDigests`, `ChecksumAlgorithm`). `InMemoryBackend`: one lock over a `mutable.TreeMap[String, BucketState]`
(`BucketState` holds the `BucketInfo`; L6 adds the objects), every bucket method completes synchronously
(`Future.fromTry` of the locked work). Creation time `clock.instant()`. The non-bucket methods fail
`NotImplemented("<Operation> is not implemented")`, cancelling any `body` they receive.

- [ ] **Step 5: Run the tests to verify they pass**

Run: `sbt testkit/test core/testOnly '*InMemoryBackendSuite'`
Expected: all pass (8 conformance + 2)

- [ ] **Step 6: Commit**

```bash
git add build.sbt core/src testkit
git commit -m "Add the storage SPI, the in-memory backend's bucket operations and the testkit conformance suite"
```

---

### Task 2: XML reading, bucket name rules, IllegalLocationConstraintException

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/xml/XmlReader.scala`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/BucketName.scala`
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Error.scala` (add `IllegalLocationConstraintException`)
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/xml/XmlReaderSuite.scala`,
  `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/BucketNameSuite.scala`,
  `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/ErrorResponseSuite.scala` (list the new error)

**Interfaces:**
- Consumes: `S3Error.MalformedXML`, `S3Error.InvalidBucketName`
- Produces:
  - `final case class XmlElement(name: String, children: Vector[XmlElement], text: String)` with
    `child(name: String): Option[XmlElement]` (first child of that local name) and
    `childrenNamed(name: String): Vector[XmlElement]`. `name` is the local name (namespace ignored); `text` is the
    element's own character data (text and CDATA directly inside it, concatenated, untrimmed)
  - `object XmlReader: def parse(bytes: Array[Byte]): Either[S3Error.MalformedXML, XmlElement]` (the root)
  - `object BucketName: def validate(name: String): Either[S3Error.InvalidBucketName, Unit]`
  - `S3Error.IllegalLocationConstraintException(location: String, message: String = s"The $location location constraint is incompatible for the region specific endpoint this request was sent to.")`,
    code `IllegalLocationConstraintException`, status 400, no extra fields

- [ ] **Step 1: Write the failing tests**

`XmlReaderSuite`:

```scala
test("parses nested elements by local name, with or without a namespace"):
  for xml <- Seq(
      """<?xml version="1.0" encoding="UTF-8"?><A xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><B> x </B><B>y</B></A>""",
      """<A><B> x </B><B>y</B></A>""") do
    val a = XmlReader.parse(xml.getBytes(UTF_8)).toOption.get
    assert(a.name == "A")
    assert(a.childrenNamed("B").map(_.text) == Vector(" x ", "y"))
    assert(a.child("B").map(_.text).contains(" x "))
    assert(a.child("C").isEmpty)

test("text joins character data and CDATA, decoding entities and UTF-8"):
  // <K>a&amp;b<![CDATA[<c>]]>é</K> → text "a&b<c>é"

test("an empty element has empty text and no children")

test("not well-formed, empty or truncated input is MalformedXML"):
  for xml <- Seq("", "<A>", "<A></B>", "not xml", "<A/><B/>") do
    assert(XmlReader.parse(xml.getBytes(UTF_8)) == Left(S3Error.MalformedXML()))

test("a DOCTYPE is MalformedXML and no entity is resolved"):
  // internal entity (<!DOCTYPE A [<!ENTITY e "x">]><A>&e;</A>) and external (SYSTEM "file:///etc/passwd") → Left(MalformedXML())
```

`BucketNameSuite`:

```scala
test("valid names"):
  for n <- Seq("abc", "a" * 63, "my.bucket-1", "0abc", "a-b", "1.2.3", "a.b.c.d.e") do
    assert(BucketName.validate(n) == Right(()), n)

test("invalid names are InvalidBucketName naming the bucket"):
  for n <- Seq("ab", "a" * 64, "Abc", "a_b", "-abc", "abc-", ".abc", "abc.", "a..b", "a.-b", "a-.b", "ab c",
      "abç", "192.168.5.123", "xn--abc", "sthree-abc", "amzn-s3-demo-abc", "abc-s3alias", "abc--ol-s3",
      "abc.mrap", "abc--x-s3", "abc--table-s3") do
    assert(BucketName.validate(n) == Left(S3Error.InvalidBucketName(n)), n)
```

`ErrorResponseSuite`: add `IllegalLocationConstraintException("eu-west-3")` to its table of errors (code, 400) and
check the default message is
`The eu-west-3 location constraint is incompatible for the region specific endpoint this request was sent to.`

- [ ] **Step 2: Run the tests to verify they fail**

Run: `sbt "core/testOnly *XmlReaderSuite *BucketNameSuite *ErrorResponseSuite"`
Expected: compilation fails (`XmlReader`, `BucketName`, `IllegalLocationConstraintException` not found)

- [ ] **Step 3: Implement**

`XmlReader`: `XMLInputFactory.newFactory()` with `SUPPORT_DTD = false`, `IS_SUPPORTING_EXTERNAL_ENTITIES = false`,
`IS_NAMESPACE_AWARE = true`, `IS_COALESCING = true`; a `DTD` event → `MalformedXML`; any `XMLStreamException` (or
other `NonFatal` from the parser) → `MalformedXML()`; content after the root's end other than whitespace,
comments and processing instructions → `MalformedXML`. Build the tree with an explicit stack (no recursion on
untrusted depth). `BucketName.validate`: the rules in Decisions; the IP test is `\d+\.\d+\.\d+\.\d+`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `sbt "core/testOnly *XmlReaderSuite *BucketNameSuite *ErrorResponseSuite"`
Expected: all pass

- [ ] **Step 5: Commit**

```bash
git add core/src
git commit -m "Add a safe XML reader, bucket name rules and IllegalLocationConstraintException"
```

---

### Task 3: Bucket operations over HTTP

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/BucketOperations.scala`
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Handler.scala` (constructor takes the backend;
  `dispatch` routes the five bucket operations; `bucketLocation` moves to `BucketOperations`)
- Modify: `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/S3HandlerSuite.scala`,
  `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/NettyS3Suite.scala` (construct handlers with a backend)
- Modify: `CLAUDE.md`, `Backlog.txt`
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/BucketOperationsSuite.scala`, `NettyS3Suite`

**Interfaces:**
- Consumes: Task 1's `StorageBackend`, `InMemoryBackend`, `BucketInfo`; Task 2's `XmlReader`, `BucketName`,
  `IllegalLocationConstraintException`; `ByteStream.readAll`, `BodyTooLarge`; `S3Handler.xmlResponse`
- Produces:
  - `class S3Handler(config: S3Config, credentials: CredentialProvider, backend: StorageBackend, clock: Clock = Clock.systemUTC())(using ExecutionContext)`
  - `final class BucketOperations(config: S3Config, backend: StorageBackend)(using ExecutionContext)` with
    `createBucket`, `deleteBucket`, `headBucket`, `listBuckets`, `getBucketLocation`, each
    `(request: S3Request, context: RequestContext): Future[HttpResponse]`
  - `BucketOperations.MaxConfigurationBytes = 1L << 20`

- [ ] **Step 1: Write the failing tests**

`BucketOperationsSuite` mirrors `S3HandlerSuite`'s `signed`/`send` helpers (move them into a shared test helper
`core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/HandlerTesting.scala` used by both suites), with a second
credential `Other = Credentials("AKIAOTHEREXAMPLE0000", "...")` in the provider, the fixed clock
`2026-12-06T08:09:10Z`, and a fresh `InMemoryBackend(clock)` per test. Tests (names verbatim):

```scala
test("CreateBucket answers 200 with Location, and HeadBucket then finds it"):
  // PUT /b1 → 200, Location "/b1", empty body; HEAD /b1 → 200, x-amz-bucket-region "us-east-1"

test("CreateBucket with the handler's region as LocationConstraint, and GetBucketLocation names it"):
  // eu-west-3 handler; body <CreateBucketConfiguration xmlns="..."><LocationConstraint> eu-west-3 </LocationConstraint></CreateBucketConfiguration>
  // → 200; GET /b1?location → "eu-west-3"

test("CreateBucket accepts an empty LocationConstraint and a configuration without a namespace in us-east-1")

test("CreateBucket with another region is IllegalLocationConstraintException"):
  // us-east-1 handler, constraint eu-west-3 → 400, Code IllegalLocationConstraintException; HEAD /b1 → 404

test("CreateBucket with malformed XML, another root element or a DOCTYPE is MalformedXML"):
  // each → 400 MalformedXML, bucket not created

test("CreateBucket with a body over 1 MiB is MalformedXML and the body is cancelled"):
  // body stream of 17 buffers of 64 KiB (1 MiB + 64 KiB) that records reads and cancel():
  // → 400 MalformedXML; cancel() called; at most 17 reads

test("CreateBucket whose body fails verification creates nothing"):
  // signed payload hash of other bytes (x-amz-content-sha256 mismatch) → 400 XAmzContentSHA256Mismatch; HEAD /b1 → 404

test("CreateBucket with an invalid name is InvalidBucketName"):
  // PUT /Bad_Name → 400, Code InvalidBucketName, BucketName "Bad_Name"

test("re-creating your own bucket is 200 in us-east-1 and BucketAlreadyOwnedByYou elsewhere"):
  // us-east-1: second PUT → 200; eu-west-3 handler: second PUT → 409 BucketAlreadyOwnedByYou with BucketName

test("creating another owner's bucket is BucketAlreadyExists"):
  // PUT by Creds, then PUT by Other → 409 BucketAlreadyExists; ListBuckets for Creds still shows it

test("CreateBucket with Object Lock is NotImplemented"):
  // header x-amz-bucket-object-lock-enabled: true (signed) → 501; HEAD → 404

test("DeleteBucket answers 204, then NoSuchBucket"):
  // PUT /b1, DELETE /b1 → 204; DELETE /b1 → 404 NoSuchBucket with BucketName b1

test("HEAD, DELETE and GetBucketLocation of a missing or invalid name are NoSuchBucket"):
  // HEAD /b1 → 404 with no body; DELETE /Bad_Name → 404 NoSuchBucket; GET /b1?location → 404 NoSuchBucket

test("ListBuckets lists the requester's buckets by name with owner and creation date"):
  // Creds creates b3, b1; Other creates b2. GET / as Creds → 200, root ListAllMyBucketsResult in the S3 namespace,
  // Owner/ID and Owner/DisplayName = Creds.accessKeyId, Buckets/Bucket names [b1, b3],
  // each CreationDate "2026-12-06T08:09:10.000Z" and BucketRegion "us-east-1"

test("ListBuckets with no buckets has an empty Buckets element")
```

`S3HandlerSuite`: construct handlers with `InMemoryBackend(clock)`; the two GetBucketLocation tests create the
bucket first; other tests unchanged. `NettyS3Suite`: handlers get `InMemoryBackend()`; add

```scala
test("buckets over a socket: create, list, head, delete"):
  // PUT /sock-bucket → 200; GET / lists it; HEAD → 200; DELETE → 204; HEAD → 404
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `sbt "core/testOnly *BucketOperationsSuite *S3HandlerSuite" "netty/testOnly *NettyS3Suite"`
Expected: compilation fails (`S3Handler` has no backend parameter, `BucketOperations` not found)

- [ ] **Step 3: Implement**

`S3Handler.dispatch` sends `CreateBucket`, `DeleteBucket`, `HeadBucket`, `ListBuckets`, `GetBucketLocation` to
`BucketOperations` (the owner is `context.accessKeyId`; the bucket comes from `Resource.Bucket`); every other
operation stays `NotImplemented`. `createBucket` order: `BucketName.validate`; object-lock header; read the body
with `ByteStream.readAll(body, MaxConfigurationBytes)` (`BodyTooLarge` → `MalformedXML`); parse a non-empty body
and check the constraint; then `backend.createBucket`, recovering `BucketAlreadyOwnedByYou` to `200` when the
region is `us-east-1`. `listBuckets` renders with `XmlWriter` (dates via
`DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)`). `getBucketLocation` calls
`backend.headBucket` before rendering.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `sbt test`
Expected: all modules pass, no warnings

- [ ] **Step 5: Update `CLAUDE.md` and `Backlog.txt`**

`CLAUDE.md`: module table rows for `core`'s `storage` package (`StorageBackend` SPI, `InMemoryBackend`) and the
`testkit` module (`StorageBackendConformance`); `sbt testkit/test` under Build and test; under S3 protocol behavior,
replace "Implemented so far" with the bucket operations' rules from Decisions (owner = access key id, name rules,
CreateBucket body and region, re-create answers, responses), and a bullet on the SPI contracts (request case
classes with later-phase fields refused as `NotImplemented`; body then digests then commit; `select` for GET;
`after` semantics). `Backlog.txt`: add "Follow-ups from L5": the `BucketNotEmpty` conformance test arrives with
objects in L6; ListBuckets pagination parameters are ignored.

- [ ] **Step 6: Commit**

```bash
git add core/src netty/src CLAUDE.md Backlog.txt
git commit -m "Serve CreateBucket, DeleteBucket, HeadBucket and ListBuckets from the storage backend"
```
