# L2: Routing and Errors Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn an `HttpRequest` into a typed S3 operation (path-style addressing), render S3's XML error documents from a sealed `S3Error` hierarchy, and serve the first real operation, a fixed-region `GetBucketLocation`, through an `S3Handler`; every other operation answers `NotImplemented`.

**Architecture:** Three pieces in `core`, none with dependencies: a tiny XML writer (`asyncs3.xml`), the error hierarchy plus its renderer, and a pure `Router.route(HttpRequest): Either[S3Error, S3Request]` (`asyncs3.s3`). `S3Handler` (an `HttpHandler`) routes, dispatches, and turns every failure into an S3 error response carrying request-id and `Date` headers. No authentication (L3) and no storage backend (L5) yet.

**Tech Stack:** Scala 3.7.3, sbt, ScalaTest 3.2.18, JDK only (`javax.xml.parsers` in tests to check well-formedness). Netty only in the end-to-end test.

**Spec:** `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md` (chunk L2). Phase 1 feature list: `../aspen/docs/potential_integrations/s3.md`, "Phase 1". Reference behaviour: `../ceph/src/rgw` (`rgw_rest_s3.cc` for dispatch, `rgw_common.cc` `url_decode`).

## Global Constraints

- Everything in `CLAUDE.md` "Global constraints" applies (Scala 3.7.3, Futures with `given ExecutionContext`, `core` has no dependencies but ScalaTest, quiet syntax)
- New packages: `io.github.aspen_ddp.asyncs3.xml` (XML writer), `io.github.aspen_ddp.asyncs3.s3` (errors, router, handler), both in `core`
- XML: hand-written writer, no XML library dependency (spec, "Left to the builder")
- Path-style addressing only; virtual-hosted style is Phase 2
- Diverging from S3 for convenience is an anti-goal: error codes, HTTP statuses and XML element names are exactly S3's
- `NotImplemented` (501) for every S3 operation outside Phase 1, never a generic error

## Review Focus

1. An error answering `HEAD` (boto3 `head_object`/`head_bucket` on a missing key or bucket) must have the error's status, no body, and leave the connection usable for the next request (Task 3, Netty test)
2. Keys with percent-escapes, UTF-8, `+`, `//`, a trailing `/`, or `%2F`: the key is decoded once, `+` stays `+` in the path, and the bucket/key split happens on the raw path before decoding (Task 2)
3. Query parameters that are not subresources (`x-id=GetObject` sent by current AWS SDKs, `response-content-type`, `versionId`, `prefix=a+b`) must not change the operation; `+` in a query value is a space, as in rgw (Task 2)
4. Malformed percent-escapes or invalid UTF-8 in the path or query give `400 InvalidURI`, never `500` (Task 2 router, Task 3 handler)
5. XML-special and control characters in keys and messages (`<&>"'`, tab, `\u0001`) are escaped, so every error document is well-formed where XML 1.0 allows it (Task 1)

---

### Task 1: XML writer, S3 errors and error documents

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/xml/XmlWriter.scala`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Error.scala`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/ErrorResponse.scala`
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/xml/XmlWriterSuite.scala`, `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/ErrorResponseSuite.scala`

**Interfaces:**
- Produces:
  - `final class XmlWriter` with `open(name: String, attrs: (String, String)*): XmlWriter`, `close(): XmlWriter` (closes the innermost open element), `leaf(name: String, text: String): XmlWriter` (`<name>text</name>`, also when `text` is empty), `empty(name: String, attrs: (String, String)*): XmlWriter` (`<name a="v"/>`), `toBytes: Array[Byte]` (UTF-8, prefixed with `<?xml version="1.0" encoding="UTF-8"?>\n`; `IllegalStateException` if an element is still open or `close()` had nothing to close)
  - `object XmlWriter { val S3Namespace = "http://s3.amazonaws.com/doc/2006-03-01/"; def escape(s: String): String }`. `escape` maps `&`→`&amp;`, `<`→`&lt;`, `>`→`&gt;`, `"`→`&quot;`, `'`→`&apos;`, and every char below `0x20` to `&#xH;` (uppercase hex, no padding: tab is `&#x9;`, `\u0001` is `&#x1;`), as rgw does. Used for text and attribute values
  - `sealed abstract class S3Error(val code: String, val status: Int, message: String) extends Exception(message)` with `def extraFields: Seq[(String, String)] = Nil` (extra child elements of `<Error>`, in order). Cases in `object S3Error`, each `final case class`, `message` last with a default (AWS's documented text) unless stated:

    | Case | Code | Status | Extra fields |
    |---|---|---|---|
    | `AccessDenied` | `AccessDenied` | 403 | |
    | `BadDigest` | `BadDigest` | 400 | |
    | `BucketAlreadyExists(bucket)` | `BucketAlreadyExists` | 409 | `BucketName` |
    | `BucketAlreadyOwnedByYou(bucket)` | `BucketAlreadyOwnedByYou` | 409 | `BucketName` |
    | `BucketNotEmpty(bucket)` | `BucketNotEmpty` | 409 | `BucketName` |
    | `EntityTooSmall` | `EntityTooSmall` | 400 | |
    | `EntityTooLarge` | `EntityTooLarge` | 400 | |
    | `IncompleteBody` | `IncompleteBody` | 400 | |
    | `InternalError` | `InternalError` | 500 | |
    | `InvalidAccessKeyId` | `InvalidAccessKeyId` | 403 | |
    | `InvalidArgument(message)` | `InvalidArgument` | 400 | |
    | `InvalidBucketName(bucket)` | `InvalidBucketName` | 400 | `BucketName` |
    | `InvalidDigest` | `InvalidDigest` | 400 | |
    | `InvalidPart` | `InvalidPart` | 400 | |
    | `InvalidPartOrder` | `InvalidPartOrder` | 400 | |
    | `InvalidRange(actualObjectSize: Long)` | `InvalidRange` | 416 | `ActualObjectSize` |
    | `InvalidRequest(message)` | `InvalidRequest` | 400 | |
    | `InvalidURI` | `InvalidURI` | 400 | |
    | `KeyTooLongError` | `KeyTooLongError` | 400 | |
    | `MalformedXML` | `MalformedXML` | 400 | |
    | `MethodNotAllowed(method, resourceType)` | `MethodNotAllowed` | 405 | `Method`, `ResourceType` |
    | `MissingContentLength` | `MissingContentLength` | 411 | |
    | `NoSuchBucket(bucket)` | `NoSuchBucket` | 404 | `BucketName` |
    | `NoSuchKey(key)` | `NoSuchKey` | 404 | `Key` |
    | `NoSuchUpload(uploadId)` | `NoSuchUpload` | 404 | `UploadId` |
    | `NotImplemented(message)` | `NotImplemented` | 501 | |
    | `PreconditionFailed(condition)` | `PreconditionFailed` | 412 | `Condition` |
    | `RequestTimeTooSkewed` | `RequestTimeTooSkewed` | 403 | |
    | `SignatureDoesNotMatch` | `SignatureDoesNotMatch` | 403 | |
    | `XAmzContentSHA256Mismatch` | `XAmzContentSHA256Mismatch` | 400 | |

    Later chunks add fields (e.g. L3's `StringToSign` on `SignatureDoesNotMatch`) or cases; this is the Phase 1 set from AWS's error-code list
  - `object ErrorResponse { def apply(error: S3Error, resource: String, requestId: String, headRequest: Boolean): HttpResponse }`. Status `error.status`, `Content-Type: application/xml`. Body (not for `headRequest`, which gets an empty body and default `contentLength`):
    `<Error><Code>…</Code><Message>…</Message>`, the extra fields, `<Resource>…</Resource><RequestId>…</RequestId></Error>`, no namespace. `contentLength = Some(body.length)`

- [ ] **Step 1: Write the failing tests**

```scala
// XmlWriterSuite
test("escape handles markup and control characters"):
  assert(XmlWriter.escape("""a<b>&"c"'""") == "a&lt;b&gt;&amp;&quot;c&quot;&apos;")
  assert(XmlWriter.escape("x\ty\u0001") == "x&#x9;y&#x1;")
  assert(XmlWriter.escape("héllo/✓") == "héllo/✓")

test("writes a nested document with attributes and empty elements"):
  val s = new String(XmlWriter().open("A", "xmlns" -> XmlWriter.S3Namespace).leaf("B", "1 < 2").empty("C").leaf("D", "").close().toBytes, UTF_8)
  assert(s == """<?xml version="1.0" encoding="UTF-8"?>""" + "\n" +
    """<A xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><B>1 &lt; 2</B><C/><D></D></A>""")

test("toBytes with an open element, or an unmatched close, throws"):
  assertThrows[IllegalStateException](XmlWriter().open("A").toBytes)
  assertThrows[IllegalStateException](XmlWriter().close())

test("tab, newline and CR in text survive a parser round trip"):
  // parse toBytes with DocumentBuilderFactory; getTextContent of <B> == "a\tb\nc\rd"

// ErrorResponseSuite
test("renders NoSuchKey with its Key field"):
  val r = ErrorResponse(S3Error.NoSuchKey("dir/a&b.txt"), "/bkt/dir/a&b.txt", "0123456789ABCDEF", headRequest = false)
  assert(r.status == 404)
  assert(r.headers.get("Content-Type").contains("application/xml"))
  val body = readAll(r)                       // ByteStream.readAll, then UTF-8
  assert(r.contentLength.contains(body.getBytes(UTF_8).length.toLong))
  // parse with DocumentBuilderFactory; root "Error"; children in order: Code=NoSuchKey, Message (non-empty),
  // Key=dir/a&b.txt, Resource=/bkt/dir/a&b.txt, RequestId=0123456789ABCDEF

test("MethodNotAllowed carries Method and ResourceType"):
  // status 405; Method=PATCH, ResourceType=OBJECT

test("InvalidRange carries ActualObjectSize and status 416"):
  // InvalidRange(1234): status 416, ActualObjectSize=1234

test("a HEAD error has the status but no body"):
  val r = ErrorResponse(S3Error.NoSuchBucket("b"), "/b", "X", headRequest = true)
  assert(r.status == 404)
  assert(readAll(r).isEmpty)

test("every case has an S3 code and a 4xx/5xx status"):
  // a list with one instance of each case in the table; code == the table's Code (spot-check five), status in 400..599,
  // getMessage non-empty
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `sbt "core/testOnly *XmlWriterSuite *ErrorResponseSuite"`
Expected: compilation failure (types not defined)

- [ ] **Step 3: Implement `XmlWriter`, `S3Error` and `ErrorResponse`** as in Interfaces. `XmlWriter` appends to a `StringBuilder` and keeps a stack of open names

- [ ] **Step 4: Run tests to verify they pass**

Run: `sbt "core/testOnly *XmlWriterSuite *ErrorResponseSuite"`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add core/src
git commit -m "Add XML writer, S3Error hierarchy and error documents"
```

---

### Task 2: Router

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/UriCodec.scala`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/Router.scala` (`Operation`, `Resource`, `QueryParams`, `S3Request`, `Router`)
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/UriCodecSuite.scala`, `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/RouterSuite.scala`

**Interfaces:**
- Consumes: `S3Error.InvalidURI`, `KeyTooLongError`, `MethodNotAllowed`, `NotImplemented` (Task 1); `HttpRequest` (L1)
- Produces:
  - `object UriCodec { def decode(s: String, plusIsSpace: Boolean): Option[String] }`: percent-decoding to UTF-8; `None` for a `%` not followed by two hex digits, or bytes that are not valid UTF-8 (strict `CharsetDecoder`, `CodingErrorAction.REPORT`). `+` becomes a space only when `plusIsSpace`
  - `final case class QueryParams(entries: Vector[(String, String)])` with `get(name): Option[String]` (first), `contains(name): Boolean`; names case-sensitive, a parameter without `=` has value `""`. `object QueryParams { def parse(rawQuery: String): Option[QueryParams] }`: split on `&`, skip empty pieces, split each on the first `=`, decode both sides with `plusIsSpace = true`; `None` if any decode fails
  - `enum Resource { case Service; case Bucket(name: String); case Object(bucket: String, key: String) }`
  - `enum Operation` with exactly the Phase 1 operations, named as S3's API actions: `ListBuckets, GetBucketLocation, CreateBucket, DeleteBucket, HeadBucket, ListObjects, ListObjectsV2, ListMultipartUploads, DeleteObjects, GetObject, HeadObject, PutObject, DeleteObject, CreateMultipartUpload, UploadPart, CompleteMultipartUpload, AbortMultipartUpload, ListParts`
  - `final case class S3Request(operation: Operation, resource: Resource, query: QueryParams, http: HttpRequest)`
  - `object Router { def route(request: HttpRequest): Either[S3Error, S3Request] }`

**Routing rules** (the implementer writes them as a match; this is the decision table):

1. Resource from `rawPath` (always starts with `/`): strip the leading `/`; empty → `Service`. Else split at the first `/`: no `/`, or nothing after it → `Bucket(decode(first))`; otherwise `Object(decode(first), decode(rest))`, so `/b//k` has key `/k` and `/b/a%2Fb` has key `a/b`. Path decoding uses `plusIsSpace = false`. Any decode failure, or an empty decoded bucket name, → `InvalidURI`. A key over 1024 UTF-8 bytes → `KeyTooLongError`. A query that fails to parse → `InvalidURI`
2. Methods other than `GET HEAD PUT POST DELETE` → `MethodNotAllowed(method, "SERVICE" | "BUCKET" | "OBJECT")`. `Service` with anything but `GET` → `MethodNotAllowed(method, "SERVICE")`
3. Unimplemented subresources, checked before rule 4, → `NotImplemented(s"The '$name' subresource is not implemented")`, `$name` the first one present:
   - Bucket: `acl policy policyStatus versioning versions tagging cors lifecycle website logging notification replication encryption object-lock ownershipControls publicAccessBlock accelerate requestPayment analytics metrics inventory intelligent-tiering`
   - Object: `acl tagging retention legal-hold attributes torrent restore select`
4. Operations:

   | Resource | Method | Condition | Operation |
   |---|---|---|---|
   | Service | GET | | `ListBuckets` |
   | Bucket | GET | `location` | `GetBucketLocation` |
   | Bucket | GET | `uploads` | `ListMultipartUploads` |
   | Bucket | GET | `list-type` = `2` | `ListObjectsV2` |
   | Bucket | GET | otherwise | `ListObjects` |
   | Bucket | HEAD | | `HeadBucket` |
   | Bucket | PUT | | `CreateBucket` |
   | Bucket | DELETE | | `DeleteBucket` |
   | Bucket | POST | `delete` | `DeleteObjects` |
   | Bucket | POST | otherwise | `NotImplemented("POST object uploads are not implemented")` |
   | Object | GET | `uploadId` | `ListParts` |
   | Object | GET | otherwise | `GetObject` |
   | Object | HEAD | | `HeadObject` |
   | Object | PUT | header `x-amz-copy-source` | `NotImplemented("UploadPartCopy is not implemented")` if `uploadId` present, else `NotImplemented("CopyObject is not implemented")` |
   | Object | PUT | `partNumber` and `uploadId` | `UploadPart` |
   | Object | PUT | otherwise | `PutObject` |
   | Object | DELETE | `uploadId` | `AbortMultipartUpload` |
   | Object | DELETE | otherwise | `DeleteObject` |
   | Object | POST | `uploads` | `CreateMultipartUpload` |
   | Object | POST | `uploadId` | `CompleteMultipartUpload` |
   | Object | POST | otherwise | `NotImplemented("POST on an object is not implemented")` |

   Any other query parameter is carried in `query` and ignored by routing

- [ ] **Step 1: Write the failing tests**

```scala
// UriCodecSuite
test("decodes escapes and UTF-8"):
  assert(UriCodec.decode("a%20b%2Fc%E2%9C%93", plusIsSpace = false).contains("a b/c✓"))
test("plus is literal in paths and a space in queries"):
  assert(UriCodec.decode("a+b", plusIsSpace = false).contains("a+b"))
  assert(UriCodec.decode("a+b", plusIsSpace = true).contains("a b"))
  assert(UriCodec.decode("a%2Bb", plusIsSpace = true).contains("a+b"))
test("bad escapes and invalid UTF-8 are rejected"):
  for s <- Seq("%", "%4", "%zz", "%C3", "%FF%FE") do assert(UriCodec.decode(s, plusIsSpace = false).isEmpty, s)

// RouterSuite: helper route(method, rawPath, rawQuery = "", headers = Headers.empty)
test("operations table"):
  val cases = Seq(
    ("GET", "/", "") -> (Operation.ListBuckets, Resource.Service),
    ("GET", "/b", "location") -> (Operation.GetBucketLocation, Resource.Bucket("b")),
    ("GET", "/b/", "location=") -> (Operation.GetBucketLocation, Resource.Bucket("b")),
    ("GET", "/b", "uploads") -> (Operation.ListMultipartUploads, Resource.Bucket("b")),
    ("GET", "/b", "list-type=2&prefix=x") -> (Operation.ListObjectsV2, Resource.Bucket("b")),
    ("GET", "/b", "prefix=x") -> (Operation.ListObjects, Resource.Bucket("b")),
    ("HEAD", "/b", "") -> (Operation.HeadBucket, Resource.Bucket("b")),
    ("PUT", "/b", "") -> (Operation.CreateBucket, Resource.Bucket("b")),
    ("DELETE", "/b", "") -> (Operation.DeleteBucket, Resource.Bucket("b")),
    ("POST", "/b", "delete") -> (Operation.DeleteObjects, Resource.Bucket("b")),
    ("GET", "/b/k", "uploadId=u") -> (Operation.ListParts, Resource.Object("b", "k")),
    ("GET", "/b/k", "") -> (Operation.GetObject, Resource.Object("b", "k")),
    ("HEAD", "/b/k", "") -> (Operation.HeadObject, Resource.Object("b", "k")),
    ("PUT", "/b/k", "partNumber=1&uploadId=u") -> (Operation.UploadPart, Resource.Object("b", "k")),
    ("PUT", "/b/k", "") -> (Operation.PutObject, Resource.Object("b", "k")),
    ("DELETE", "/b/k", "uploadId=u") -> (Operation.AbortMultipartUpload, Resource.Object("b", "k")),
    ("DELETE", "/b/k", "") -> (Operation.DeleteObject, Resource.Object("b", "k")),
    ("POST", "/b/k", "uploads") -> (Operation.CreateMultipartUpload, Resource.Object("b", "k")),
    ("POST", "/b/k", "uploadId=u") -> (Operation.CompleteMultipartUpload, Resource.Object("b", "k")),
  )
  // each routes to Right(S3Request(op, resource, _, _))

test("keys are split on the raw path and decoded once"):
  // "/b/a%2Fb" -> key "a/b"; "/b//k" -> "/k"; "/b/dir/" -> "dir/"; "/b/a+b" -> "a+b";
  // "/b/%E2%9C%93" -> "✓"; "/b/a%2520" -> "a%20"; "/b%2Fc/k" -> Object("b/c", "k")

test("query values are decoded with plus as space and kept for later"):
  // GET /b?list-type=2&prefix=a+b%2Bc -> query.get("prefix") == Some("a b+c")

test("non-subresource parameters do not change the operation"):
  // GET /b/k?x-id=GetObject&response-content-type=text/plain&versionId=null -> GetObject
  // PUT /b/k?x-id=PutObject -> PutObject; GET /b?list-type=2&x-id=ListObjectsV2 -> ListObjectsV2

test("malformed paths and queries are InvalidURI"):
  // "/b/%zz", "/b/%C3", "//k" (empty bucket) and query "prefix=%G0" -> Left(InvalidURI)
  // bucket names are not validated here (L5 does, on CreateBucket): "/%2F" -> Right, Bucket("/")

test("a key over 1024 bytes is KeyTooLongError"):
  // "/b/" + "a" * 1024 -> Right; "/b/" + "a" * 1025 -> Left(KeyTooLongError); "/b/" + "%E2%9C%93" * 342 (1026 bytes) -> Left

test("unsupported methods are MethodNotAllowed with the resource type"):
  // PATCH /b/k -> MethodNotAllowed("PATCH", "OBJECT"); OPTIONS /b -> (…, "BUCKET"); PUT / -> (…, "SERVICE");
  // get /b/k (lowercase) -> MethodNotAllowed

test("unimplemented subresources and features are NotImplemented"):
  // GET /b?versioning, PUT /b?acl, GET /b/k?tagging, PUT /b/k?retention, POST /b/k?restore, POST /b (no query),
  // PUT /b/k with x-amz-copy-source, PUT /b/k?partNumber=1&uploadId=u with x-amz-copy-source -> Left(NotImplemented)
  // and the UploadPartCopy one's message mentions "UploadPartCopy"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `sbt "core/testOnly *UriCodecSuite *RouterSuite"`
Expected: compilation failure

- [ ] **Step 3: Implement `UriCodec`, `QueryParams`, `Resource`, `Operation`, `S3Request` and `Router.route`** per the rules above

- [ ] **Step 4: Run tests to verify they pass**

Run: `sbt "core/testOnly *UriCodecSuite *RouterSuite"`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add core/src
git commit -m "Add path-style S3 router"
```

---

### Task 3: S3Handler, GetBucketLocation, end to end over Netty

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Handler.scala` (`S3Config`, `S3Handler`)
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/S3HandlerSuite.scala`
- Test: `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/NettyS3Suite.scala`
- Modify: `CLAUDE.md` (module table: the two new packages; a new section "S3 protocol behaviour" with the routing rules of Task 2 in brief, the response headers and the error rendering below)

**Interfaces:**
- Consumes: `Router.route`, `S3Request`, `Operation`, `Resource` (Task 2); `S3Error`, `ErrorResponse`, `XmlWriter` (Task 1); `HttpHandler`, `HttpRequest`, `HttpResponse` (L1); `NettyServer.start(handler)` and `TestClient` (L1, netty tests)
- Produces:
  - `final case class S3Config(region: String = "us-east-1")`
  - `class S3Handler(config: S3Config, clock: java.time.Clock = java.time.Clock.systemUTC())(using ExecutionContext) extends HttpHandler`, with `protected def dispatch(request: S3Request, requestId: String): Future[HttpResponse]` (overridable so tests and later chunks can plug in operations; L3 adds credentials and L5 the backend to the constructor)

**Behaviour:**
- `handle`: route; on `Right`, `dispatch`. A synchronous throw from `dispatch` counts as a failed Future (`Future.delegate`). Failures become `ErrorResponse(error, request.rawPath, requestId, headRequest = method == "HEAD")`: an `S3Error` as itself, anything else as `InternalError` after printing the stack trace to `System.err`
- Every response, success or error, carries `x-amz-request-id` (16 uppercase hex chars, random per request, the same value as the error document's `RequestId`), `x-amz-id-2` (random, base64) and `Date` formatted with `DateTimeFormatter.ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.US)` at UTC from `clock` (SDKs correct clock skew from it; `RFC_1123_DATE_TIME` would print `6 Dec` without the leading zero, so do not use it). Set with `Headers.set`, so a dispatch result's own values are replaced
- `dispatch` in L2: `GetBucketLocation` → 200, `Content-Type: application/xml`, body `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>` when the region is `us-east-1` (S3 answers that region with an empty constraint), else `<LocationConstraint xmlns="…">{region}</LocationConstraint>`. Any bucket name is answered: bucket existence comes with the backend in L5. Every other operation → `NotImplemented(s"${operation} is not implemented")`

- [ ] **Step 1: Write the failing tests**

```scala
// S3HandlerSuite (fixed clock at 2026-12-06T08:09:10Z; helper run(method, path, query) awaits handle)
test("GetBucketLocation in us-east-1 is an empty constraint"):
  // 200, Content-Type application/xml; parsed root LocationConstraint, namespace S3Namespace, no text
test("GetBucketLocation in another region names it"):
  // S3Config("eu-west-3") -> text "eu-west-3"
test("every response has a request id, id-2 and Date"):
  // for GET /b?location (200) and GET /b/k (501): x-amz-request-id matches [0-9A-F]{16}, x-amz-id-2 non-empty,
  // Date == "Sun, 06 Dec 2026 08:09:10 GMT"; two requests get different ids
test("unimplemented Phase 1 operations are 501 NotImplemented naming the operation"):
  // GET /b/k -> 501, Code NotImplemented, Message contains "GetObject", Resource "/b/k", RequestId == header
test("routing errors are rendered"):
  // GET /b/%zz -> 400 InvalidURI; PATCH /b/k -> 405 MethodNotAllowed with Method PATCH, ResourceType OBJECT
test("HEAD errors have no body"):
  // HEAD /b/k -> 501, empty body, x-amz-request-id present
test("a non-S3 failure from dispatch is a 500 InternalError"):
  // subclass overriding dispatch with Future.failed(RuntimeException("boom")) -> 500, Code InternalError,
  // body does not contain "boom"; and a subclass whose dispatch throws synchronously -> 500 as well
test("an S3Error from dispatch is rendered as itself"):
  // subclass failing with NoSuchKey("k") -> 404 NoSuchKey, Key k

// NettyS3Suite (NettyServer.start(new S3Handler(S3Config())), raw TestClient)
test("GetBucketLocation over HTTP"):
  // "GET /bucket?location HTTP/1.1\r\nHost: x\r\n\r\n" -> 200, body is the empty constraint document,
  // Content-Length matches the body
test("a HEAD error keeps the connection usable"):
  // on one socket: "HEAD /b/k HTTP/1.1" -> 501 and no body bytes; then "GET /b?location HTTP/1.1" -> 200
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `sbt "core/testOnly *S3HandlerSuite" "netty/testOnly *NettyS3Suite"`
Expected: compilation failure

- [ ] **Step 3: Implement `S3Config` and `S3Handler`** per Behaviour

- [ ] **Step 4: Run tests to verify they pass**

Run: `sbt test`
Expected: all suites PASS (core and netty, including L1's)

- [ ] **Step 5: Update `CLAUDE.md`**: module table rows for `asyncs3.xml` and `asyncs3.s3`; "S3 protocol behaviour" section (path-style routing and decoding rules, `NotImplemented` for everything outside Phase 1, error documents, HEAD errors bodiless, response headers, `InternalError` for non-S3 failures)

- [ ] **Step 6: Commit**

```bash
git add core/src netty/src CLAUDE.md
git commit -m "Add S3Handler with error rendering and GetBucketLocation"
```
