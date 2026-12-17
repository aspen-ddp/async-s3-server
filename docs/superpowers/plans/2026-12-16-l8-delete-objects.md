# L8 DeleteObjects Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Serve DeleteObjects (`POST /<bucket>?delete`): read and verify the XML body, delete up to 1000 keys,
answer `DeleteResult` with per-key `Deleted` and `Error` entries, and support quiet mode.

**Architecture:** `InMemoryBackend.deleteObjects` deletes every identifier under one lock and answers one result
per identifier, in order. The conformance suite pins that contract for every backend. A new
`s3.DeleteObjectsOperation` reads the body under a size cap and waits for its digests, so a bad `Content-MD5`,
checksum or signed SHA-256 deletes nothing. It then parses `<Delete>` with `XmlReader`, settles per-key errors
the core owns (key length, version id), calls the backend once, and renders `DeleteResult`.
`S3Handler.dispatch` routes `Operation.DeleteObjects` to it.

**Tech Stack:** Scala 3.7.3 (quiet syntax), sbt, ScalaTest 3.2.18.

**Spec:** `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md`. Relevant parts: chunk L8 ("XML
request parsing (with `Content-MD5` / checksum validation), quiet mode, per-key errors") and "The storage
interface". Conventions: `CLAUDE.md`. The backend contract is `StorageBackend.deleteObjects` ("One result per
identifier, in order. A missing bucket fails the whole call with `NoSuchBucket`.").

## Global Constraints

- Scala `3.7.3`, quiet syntax, `scalacOptions ++= Seq("-feature", "-deprecation")`; packages under
  `io.github.aspen_ddp.asyncs3`
- Concurrency is `scala.concurrent.Future` with an explicitly supplied `ExecutionContext`
- `core` has no library dependencies besides ScalaTest (test scope), and none on any HTTP server
- Do not diverge from S3 behaviour. Error codes and element names are exact. `../ceph/src/rgw/rgw_op.cc`
  (`RGWDeleteMultiObj::execute`), `rgw_multi_del.cc`, `rgw_rest_s3.cc` and `../ceph/src/test/rgw/s3-tests` settle
  anything AWS's documentation leaves unclear
- Work on `main`; run `sbt test` (all modules) before each commit

## Decisions (rulings made while planning)

- **Body:** at most `MaxDeleteBytes = 8 MiB`. 1000 keys of 1024 bytes need about 1 MiB, but XML escaping can
  multiply a key up to five times (`&amp;`).
  - A `Content-Length` over the cap is refused unread: `MalformedXML`, and the body is cancelled.
  - A longer stream gives `MalformedXML` too, as CreateBucket does.
  - The whole body is read and `context.digests` awaited before parsing. A wrong `Content-MD5` (`BadDigest`),
    checksum or signed payload hash fails the request, and nothing is deleted.
- **`Content-MD5` or a checksum is not required.** AWS answers `InvalidRequest` without one; rgw accepts the
  request. Every SDK sends one, so refusing helps no client. Recorded in `Backlog.txt`.
- **Parsing:** errors here apply to the whole request and delete nothing (rgw).
  - The root must be `Delete`, in any namespace or none, else `MalformedXML`.
  - `Quiet`: its text, trimmed, equal to `true` in any case → quiet; anything else is not quiet (rgw `strcasecmp`).
  - `Object` children: none, or more than 1000 → `MalformedXML` (AWS and rgw; s3-tests `multi_object_delete_key_limit`).
  - Each `Object` must have a `Key` child with non-empty text, else `MalformedXML` (rgw). The key is the text as
    is, untrimmed.
  - `VersionId`: absent or empty → none. Its text, untrimmed, is echoed in that key's `Deleted` or `Error`.
  - An `Object` with an `ETag`, `LastModifiedTime` or `Size` child is a conditional delete:
    `NotImplemented("Conditional deletes are not implemented")` for the whole request (Phase 2, with conditional
    writes).
  - Unknown elements are ignored.
- **Per-key errors from the core**, answered in the key's place and never sent to the backend:
  - A key over 1024 UTF-8 bytes → `KeyTooLongError` (`Router.MaxKeyBytes`).
  - A `VersionId` other than `null` → `InvalidArgument("Invalid version id specified")`, as for
    `?versionId=` on DeleteObject.
  - `null` names the current object: the backend gets `ObjectIdentifier(key)` without a version.
- **Backend call:** one `deleteObjects` with the remaining identifiers, in request order, even when none remain,
  so a missing bucket is always `NoSuchBucket`. Duplicate keys are passed as they are and each gets a result.
- **Response:** `200`, `application/xml`, root `DeleteResult` with the S3 namespace. One entry per request
  `Object`, in request order:
  - **Success** (left out when quiet): `Deleted` with `Key`, then `VersionId` (when sent).
    - When `DeleteResult.deleteMarker` is true, `DeleteMarker` `true` and `DeleteMarkerVersionId` (the result's
      `versionId`) follow. Phase 1 backends never set it.
  - **Failure** (always, quiet or not): `Error` with `Key`, `VersionId` (when sent), `Code`, `Message` (the
    error's `getMessage`).
- **Headers ignored:** `x-amz-mfa`, `x-amz-bypass-governance-retention`, `x-amz-expected-bucket-owner`,
  `x-amz-request-payer`. Object Lock and MFA delete are not implemented, so there is nothing for them to bypass
  or authorise.
- **InMemoryBackend:** all identifiers are deleted under one lock. A missing bucket throws `NoSuchBucket`. An
  identifier with a `versionId` → `NotImplemented("Versioning is not implemented")` for the whole call, before
  anything is deleted, as `deleteObject` refuses one. Every other identifier → `Right(DeleteResult())`.

## Review Focus

- **A body that fails verification after parsing would have parsed.** A wrong `Content-MD5`, a wrong
  `x-amz-checksum-crc32` or a signed SHA-256 mismatch must delete nothing (Task 2:
  `a body that fails verification deletes nothing`).
- **One bad key among good ones.** The others are still deleted, and the bad one gets an `Error` even in quiet
  mode (Task 2: `quiet mode leaves out Deleted but keeps Error entries`, `VersionId null ...`).
- **Keys that need escaping both ways**: `&`, `<`, spaces at either end, non-ASCII. They must be deleted exactly
  and echoed exactly (Task 2: `keys are taken exactly as sent`).
- **Oversized requests:** a huge declared length, a long stream or 1001 objects must be refused before anything
  is deleted, with bounded memory (Task 2: malformed and oversized tests).
- **A missing bucket** with a valid body is `404 NoSuchBucket`. It must not be `200` with per-key errors, even
  when every key fails the core's own checks (Task 1 conformance; Task 2 `a missing bucket is NoSuchBucket`).

---

### Task 1: In-memory deleteObjects and conformance tests

**Files:**
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/InMemoryBackend.scala` (`deleteObjects`)
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/StorageBackend.scala` (doc of `deleteObjects`)
- Modify: `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit/StorageBackendConformance.scala`
- Modify: `core/src/test/scala/io/github/aspen_ddp/asyncs3/storage/InMemoryBackendSuite.scala`

**Interfaces:**
- Consumes: the existing SPI types `DeleteObjectsRequest(bucket, objects: Vector[ObjectIdentifier])`,
  `ObjectIdentifier(key, versionId = None)` and `DeleteResult()`.
- Produces: `InMemoryBackend.deleteObjects(request): Future[Vector[(ObjectIdentifier, Either[S3Error,
  DeleteResult])]]`, implemented as in Decisions. Task 2 relies on results arriving in request order, one per
  identifier, duplicates included.

- [ ] **Step 1: Write the failing conformance tests** in `StorageBackendConformance`, after the
  deleteObject tests. Use the existing `keys`, `list`, `names` and `failure` helpers.

```scala
test("deleteObjects removes the listed keys and answers one result per identifier, in order"):
  val b = newBucket()
  keys(b, "a", "b", "c")
  val ids = Vector(ObjectIdentifier("c"), ObjectIdentifier("missing"), ObjectIdentifier("a"))
  val results = await(backend.deleteObjects(DeleteObjectsRequest(b, ids)))
  assert(results == ids.map(_ -> Right(DeleteResult())))
  assert(names(list(b)) == Vector("b"))

test("deleteObjects answers a repeated key once per mention"):
  val b = newBucket()
  keys(b, "a")
  val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a"))
  assert(await(backend.deleteObjects(DeleteObjectsRequest(b, ids))) == ids.map(_ -> Right(DeleteResult())))
  assert(names(list(b)).isEmpty)

test("deleteObjects of no identifiers answers nothing; of a missing bucket fails NoSuchBucket"):
  val b = newBucket()
  assert(await(backend.deleteObjects(DeleteObjectsRequest(b, Vector.empty))).isEmpty)
  failure[S3Error.NoSuchBucket](backend.deleteObjects(DeleteObjectsRequest(uniqueBucket(), Vector.empty)))
  failure[S3Error.NoSuchBucket](backend.deleteObjects(DeleteObjectsRequest(uniqueBucket(), Vector(ObjectIdentifier("a")))))
```

In `InMemoryBackendSuite`:
- Remove `deleteObjects` from the NotImplemented test, and rename it to
  `"multipart operations are NotImplemented until their chunk"`.
- Add this test:

```scala
test("deleteObjects with a versionId is NotImplemented and deletes nothing"):
  // put "a" in "b1" (as the file's other tests do), then:
  val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("a", Some("v1")))
  // Await.result(backend.deleteObjects(DeleteObjectsRequest("b1", ids))) fails S3Error.NotImplemented
  // headObject("b1", "a") still succeeds
```

- [ ] **Step 2: Run them and watch them fail**

Run: `sbt testkit/test "core/testOnly *InMemoryBackendSuite"`
Expected: the 3 new conformance tests fail with `NotImplemented` (`DeleteObjects is not implemented`). The new
InMemoryBackendSuite test already passes, because the stub refuses every call. The conformance tests carry the
RED, and this test guards the refusal once the stub is gone.

- [ ] **Step 3: Implement `InMemoryBackend.deleteObjects`** as in Decisions, with `locked`, `bucket(...)` and
  `refuseVersion` on every identifier before the first removal. Extend the `StorageBackend.deleteObjects`
  scaladoc to say that duplicates get one result each, and that a Phase 1 backend refuses a `versionId` with
  `NotImplemented`.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `sbt testkit/test "core/testOnly *InMemoryBackendSuite"`
Expected: all pass (testkit: 33 tests).

- [ ] **Step 5: Run the full suite and commit**

Run: `sbt test`
Expected: all modules pass. The handler still answers DeleteObjects with `NotImplemented`, since dispatch does
not route it yet.

```bash
git add core testkit
git commit -m "Delete objects in batches in the in-memory backend; cover deleteObjects in the conformance suite"
```

---

### Task 2: DeleteObjects over HTTP

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/DeleteObjectsOperation.scala`
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Handler.scala` (field and dispatch case)
- Create: `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/DeleteObjectsOperationSuite.scala`
- Modify: `CLAUDE.md` (an `s3` row entry and a DeleteObjects bullet group under "S3 protocol behavior"),
  `Backlog.txt` (a "Follow-ups from L8" section)

**Interfaces:**
- Consumes: Task 1's `deleteObjects` contract; `XmlReader.parse(bytes): Either[MalformedXML, XmlElement]`;
  `ByteStream.readAll(stream, max)` failing `BodyTooLarge`; `XmlWriter`; `S3Handler.xmlResponse(status, bytes)`;
  `Router.MaxKeyBytes`; `RequestContext.contentLength` and `.digests`.
- Produces:
  - `final class DeleteObjectsOperation(backend: StorageBackend)(using ExecutionContext)` with
    `def deleteObjects(request: S3Request, context: RequestContext): Future[HttpResponse]`
  - `object DeleteObjectsOperation` with `val MaxDeleteBytes: Long = 8L << 20` and `val MaxObjects = 1000`
  - `S3Handler` holds `private val batchDeletes = DeleteObjectsOperation(backend)` and dispatches
    `Operation.DeleteObjects` to it

- [ ] **Step 1: Write the failing tests** in `DeleteObjectsOperationSuite extends AnyFunSuite with
  HandlerTesting`. Reuse `ListOperationsSuite`'s `handler()` and `put` pattern; `bkt1` exists, `nobkt` does not.
  - Add a helper `post(h, xml: String, headers = Headers.empty, bucket = "bkt1"): (HttpResponse, Array[Byte])`.
    It POSTs `/<bucket>` with query `delete`, payload `SigV4.sha256Hex(bytes)`, the UTF-8 bytes as body, and
    `Content-Length`.
  - Add `exists(h, key): Boolean`, a HEAD that answers 200.
  - Add `entries(doc, "Deleted" | "Error")`, built on `TestXml`.
  - `doc(keys*)` builds `<Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Object><Key>…</Key></Object>…</Delete>`,
    escaping the keys with `XmlWriter.escape`.

| Test | Assertions |
|---|---|
| `DeleteObjects deletes the keys and answers Deleted for each, in request order` | Put `a b c`; post `doc("c", "nokey", "a")`. Status 200 with `application/xml`. Root `DeleteResult` in `XmlWriter.S3Namespace`. The `Deleted` `Key`s are `Vector("c","nokey","a")`, none has a `VersionId`, and there is no `Error`. Only `b` still exists. |
| `quiet mode leaves out Deleted but keeps Error entries` | Put `a`; post `<Delete><Quiet> TRUE </Quiet><Object><Key>a</Key></Object><Object><Key>{"k"*1025}</Key></Object></Delete>` (no namespace). 200. No `Deleted`. One `Error` with `Key` = the long key, `Code` `KeyTooLongError` and a non-empty `Message`. `a` is gone. A second post with `<Quiet>yes</Quiet>` and key `a` answers one `Deleted`. |
| `VersionId null is the current object and is echoed; any other version is a per-key InvalidArgument` | Put `a`, `b`. Post `a` with `<VersionId>null</VersionId>` and `b` with `<VersionId>v1</VersionId>`. `Deleted` is `a` with `VersionId` `null`. `Error` is `b` with `VersionId` `v1` and `Code` `InvalidArgument`. `a` is gone and `b` still exists. |
| `keys are taken exactly as sent` | Put the key `" a&b<ü "` (percent-encoded in the path). Post `doc(" a&b<ü ")`: `Deleted` `Key` is exactly `" a&b<ü "`, and the key is gone. |
| `malformed requests are MalformedXML and delete nothing` | Put `a`. Each of these → 400 `MalformedXML`, and `a` still exists: an empty body; `not xml`; `<Remove><Object><Key>a</Key></Object></Remove>`; `<Delete/>`; `<Delete><Object/></Delete>`; `<Delete><Object><Key></Key></Object><Object><Key>a</Key></Object></Delete>`; a doctype before `doc("a")`; and `doc` with key `a` plus 1000 more keys (1001 objects). `doc` with exactly 1000 keys, `a` included, → 200. |
| `a body over 8 MiB is MalformedXML` | Put `a`. A request with `Content-Length: 8388609` and a body stream that records `cancel()` → 400 `MalformedXML`, the stream is cancelled, and `a` still exists. A real 8 MiB + 1 body (`doc("a")` padded with whitespace inside `<Delete>`, `Content-Length` matching) → 400 `MalformedXML`, and `a` still exists. |
| `conditional deletes are NotImplemented and delete nothing` | Put `a`. Each of `ETag`, `LastModifiedTime` and `Size` inside a second `Object` (`<Object><Key>a</Key><ETag>x</ETag></Object>`, after a plain `Object` for `a`) → 501 `NotImplemented`, and `a` still exists. |
| `a body that fails verification deletes nothing` | Put `a`. A wrong `Content-MD5` (`1B2M2Y8AsgTpgAmY7PhCfg==`) → 400 `BadDigest`. A wrong `x-amz-checksum-crc32` (`AAAAAA==`) → 400 `BadDigest`. A signed payload hash of other bytes → 400 `XAmzContentSHA256Mismatch`. After all three, `a` still exists. The right `Content-MD5` (Base64 MD5 of the body) → 200, and `a` is gone. |
| `a missing bucket is NoSuchBucket` | Post `doc("a")` to `nobkt` → 404 `NoSuchBucket`. Post a 1025-byte key to `nobkt` → 404 `NoSuchBucket`. |

Use the names and assertions as given. Header and body helpers follow `ListOperationsSuite` and
`BucketOperationsSuite` (CreateBucket's `Content-MD5` and oversize tests).

- [ ] **Step 2: Run them and watch them fail**

Run: `sbt "core/testOnly *DeleteObjectsOperationSuite"`
Expected: the suite does not compile while it names `DeleteObjectsOperation.MaxDeleteBytes`. Once that object
exists, every test fails with 501 `NotImplemented` (`DeleteObjects is not implemented`).

- [ ] **Step 3: Implement `DeleteObjectsOperation` and route it**
  - Order of work:
    1. Refuse a declared length over `MaxDeleteBytes`, cancelling the body.
    2. `readAll` with `BodyTooLarge` → `MalformedXML`.
    3. Await `context.digests`.
    4. Parse into a private `Entry(key: String, versionId: Option[String])` list plus `quiet`.
    5. Refuse conditional deletes.
    6. Give each entry `Either[S3Error, ObjectIdentifier]`, using the core checks.
    7. Call `backend.deleteObjects` with the `Right`s.
    8. Zip the backend's results back into the `Right` positions, in order.
    9. Render the response.
  - Every check that fails before the backend call fails the Future with the `S3Error`. `S3Handler` already
    cancels the body and renders the error.
  - Add `case Operation.DeleteObjects => batchDeletes.deleteObjects(request, context)` to `dispatch`.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `sbt "core/testOnly *DeleteObjectsOperationSuite"`
Expected: 9 tests pass.

- [ ] **Step 5: Document**
  - **`CLAUDE.md`:**
    - Add `DeleteObjectsOperation` to the `s3` row.
    - Add a "DeleteObjects (`DeleteObjectsOperation`)" bullet group before "Every other operation". It gives the
      body cap and verification order, the parsing rules, the per-key errors, quiet mode, the response shape and
      the ignored headers, from Decisions.
  - **`Backlog.txt`,** under "Follow-ups from L8 (2026-12-16)":
    - `Content-MD5` or a checksum is not required for DeleteObjects (AWS: `InvalidRequest`; rgw: accepted).
    - Conditional deletes (`ETag`, `LastModifiedTime`, `Size` in `Object`) are NotImplemented until Phase 2.

- [ ] **Step 6: Run the full suite and commit**

Run: `sbt test`
Expected: all modules pass, no warnings.

```bash
git add core CLAUDE.md Backlog.txt
git commit -m "Serve DeleteObjects: verified XML body, quiet mode, per-key errors"
```
