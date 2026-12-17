# L9 Multipart Uploads Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Serve multipart uploads end to end: CreateMultipartUpload, UploadPart, CompleteMultipartUpload (part
validation, `md5(part md5s)-N` ETag, 5 MiB minimum part size, composite and full-object checksums),
AbortMultipartUpload, ListParts, ListMultipartUploads, and GET/HEAD `?partNumber=N`.

**Architecture:**
- **Backend helpers.** A `storage.Multipart` object does what every backend needs: validate a completion
  against the stored parts, compute the ETag and the object checksum, check a part's checksum against its
  upload. A `body.CrcCombine` object joins CRCs, for full-object checksums.
- **In-memory backend.** It implements the six SPI operations on those helpers, under its one lock, and the
  conformance suite pins the contract.
- **Core.** A new `s3.MultipartOperations` serves the HTTP side.
- **Routing before digests.** `S3Handler` routes before preparing the body's digests, so CompleteMultipartUpload's
  `x-amz-checksum-*` header (the object's checksum) is not checked against its XML body.
- **Reading a part.** GetObject gains a `partNumber`, so a part of a completed upload can be read.

**Tech Stack:** Scala 3.7.3 (quiet syntax), sbt, ScalaTest 3.2.18.

**Spec:** `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md`.
- Relevant parts: chunk L9 ("Create, UploadPart, Complete (part ETag validation, `md5(part md5s)-N` ETag,
  minimum part size), Abort, ListParts, ListMultipartUploads"), "The storage interface" (the library ships ETag
  helpers backends reuse), and "Digests".
- Conventions: `CLAUDE.md`.
- The SPI types already exist in `storage/StorageBackend.scala`: `CreateUploadRequest`, `UploadInfo`,
  `UploadPartRequest`, `PartInfo`, `CompletedPart`, `CompleteUploadRequest`, `AbortUploadRequest`,
  `ListPartsRequest`/`Result`, `ListUploadsRequest`/`Result`.
- `Backlog.txt` items this plan closes:
  - L5: a repeated Complete returns the completed object; UploadPart reads the whole body and answers with its
    checksum header.
  - L2/L6: GET/HEAD `partNumber`.

## Global Constraints

- Scala `3.7.3`, quiet syntax, `scalacOptions ++= Seq("-feature", "-deprecation")`; packages under
  `io.github.aspen_ddp.asyncs3`
- Concurrency is `scala.concurrent.Future` with an explicitly supplied `ExecutionContext`
- `core` has no library dependencies besides ScalaTest (test scope), and none on any HTTP server
- No body is buffered whole by the core: parts stream to the backend as `ByteStream`s (the in-memory backend
  keeps bytes by design)
- Do not diverge from S3 behaviour: error codes, element names and statuses are exact. `../ceph/src/rgw`
  (`rgw_op.cc` `RGWCompleteMultipart::execute`, `driver/rados/rgw_sal_rados.cc` `MultipartUpload::complete`,
  `rgw_rest_s3.cc` `RGW*Multipart*_ObjStore_S3::send_response`) and `../ceph/src/test/rgw/s3-tests`
  (`test_multipart_*`, `test_list_multipart_*`, `test_abort_multipart_*`, `test_multipart_checksum_sha256`,
  `test_*get_part`) settle what AWS's documentation leaves unclear
- Work on `main`; run `sbt test` (all modules) before each commit

## Decisions (rulings made while planning)

**Limits** (constants in `storage.Multipart`):
- `MinPartSize = 5L << 20`: every part but the last in a completion.
- `MaxPartNumber = 10000`.
- `MaxPartSize = 5L << 30`: the largest UploadPart.

**CreateMultipartUpload** (`POST /<bucket>/<key>?uploads`):
- **Headers:**
  - Metadata comes from the same headers as PutObject (`ObjectHeaders.metadata`).
  - The same later-phase headers are refused with `NotImplemented` (encryption, tagging, Object Lock, website
    redirect). `ObjectOperations.refusedHeader` moves to `ObjectHeaders.refused`, so both use it.
- **`x-amz-checksum-algorithm`:**
  - Its value is matched by `ChecksumAlgorithm.fromName`, any case; an unknown one → `InvalidRequest("Checksum
    algorithm provided is unsupported. Please try again with any of the valid types: [CRC32, CRC32C,
    CRC64NVME, SHA1, SHA256]")`.
- **`x-amz-checksum-type`:**
  - `COMPOSITE` or `FULL_OBJECT`, any case; another value → `InvalidRequest("Value for x-amz-checksum-type
    header is invalid.")`.
  - Given without an algorithm → `InvalidRequest("The x-amz-checksum-type header can only be used with the
    x-amz-checksum-algorithm header.")`.
  - Defaults: `FULL_OBJECT` for CRC64NVME, `COMPOSITE` for the others.
  - CRC64NVME with `COMPOSITE`, or SHA1/SHA256 with `FULL_OBJECT` → `InvalidRequest("The <ALG> checksum
    algorithm does not support the <TYPE> checksum type.")`.
- **Backend:**
  - It gets the resolved algorithm and type, owner = the requester's access key id.
  - The in-memory backend issues upload ids as 16 hex digits of a counter, then 16 random hex digits, so ids sort
    by creation (the `ListUploadsRequest` contract).
- **Response:** `200` `InitiateMultipartUploadResult` (S3 namespace): `Bucket`, `Key`, `UploadId`. Plus
  `x-amz-checksum-algorithm` and `x-amz-checksum-type` headers when an algorithm is set. The request body is not
  read.

**UploadPart** (`PUT /<bucket>/<key>?uploadId=U&partNumber=N`):
- **`partNumber`:** absent, not all digits, or outside 1-10000 → `InvalidArgument("Part number must be an integer
  between 1 and 10000, inclusive", ArgumentName partNumber, ArgumentValue as sent)`.
- **Length:** no length → `MissingContentLength`; over `MaxPartSize` → `EntityTooLarge`.
- **Refused headers:** any `x-amz-server-side-encryption*` header → `NotImplemented`.
- **Failure before the backend:** the body is cancelled, as PutObject does.
- **Backend:**
  1. Checks that the bucket and the upload exist (`NoSuchUpload(uploadId)`, also when the id names an upload of
     another key) before reading anything.
  2. Reads the body to its end, then awaits `digests`.
  3. Commits under its lock, checking again that the upload exists.
  - The part's checksum is checked by `Multipart.partChecksum`: when the upload has an algorithm, the body must
    carry that checksum. Otherwise → `InvalidRequest("Checksum Type mismatch occurred, expected checksum Type:
    <alg lowercase>, actual checksum Type: <alg lowercase or null>")`.
  - A part number uploaded again is replaced.
- **Response:** `200` with the quoted `ETag` (the part's MD5) and, when the part has a checksum, its
  `x-amz-checksum-<alg>` header only (no `x-amz-checksum-type`).

**CompleteMultipartUpload** (`POST /<bucket>/<key>?uploadId=U`):
- **Body:**
  - At most `MaxCompleteBytes = 8 MiB`; a longer declared length or stream → `MalformedXML`, as DeleteObjects
    does.
  - The whole body is read and `digests` awaited before parsing.
  - The root is `CompleteMultipartUpload`, or `CompletedMultipartUpload` (an old SDK bug rgw accepts), in any
    namespace.
  - `MalformedXML`, for the whole request:
    - more than `MaxCompleteElements = 8 * 10000` elements;
    - no `Part`, or more than 10000;
    - a `Part` without `PartNumber` or `ETag`;
    - a `PartNumber` whose trimmed text is not all digits fitting an `Int`;
    - any of these given twice or holding elements;
    - an empty body (s3-tests `test_multipart_upload_empty`).
  - `ETag` is trimmed and has its surrounding `"` removed.
  - The part's checksum is the first `Checksum<ALG>` child (`ChecksumCRC32`, ..., `ChecksumSHA256`), as sent.
- **`x-amz-checksum-*` header** (one of them) is the whole object's checksum, not the body's:
  - `RequestBody.prepare` gets `bodyChecksumHeaders: Boolean`, false for this operation only. When it is false,
    the `x-amz-checksum-*` and `x-amz-sdk-checksum-algorithm` headers are not applied to the body. `Content-MD5`
    and a trailer still are.
  - The core strips a trailing `-<digits>` and passes `Checksum(alg, rest)` as `CompleteUploadRequest.checksum`.
- **Other headers:**
  - `x-amz-mp-object-size`: digits fitting a `Long`, else `InvalidArgument` (ArgumentName
    `x-amz-mp-object-size`). It becomes `objectSize`.
  - `If-Match` / `If-None-Match: *` → `precondition`, as PutObject builds it (`ObjectOperations.writePrecondition`
    moves to `ObjectHeaders`), which the in-memory backend refuses with `NotImplemented`.
- **Validation:** `Multipart.complete(upload, stored, request)` checks, in this order:
  1. Part numbers strictly ascending, else `InvalidPartOrder`. A repeat counts as out of order.
  2. Each part was uploaded and its ETag equals the stored one, else `InvalidPart`.
     - Checksums: a part's `Checksum<ALG>`, when sent, must equal the stored part checksum's Base64, else
       `InvalidPart`.
     - A subset of the uploaded parts is allowed (AWS); unlisted parts are discarded.
  3. Every part but the last at least `MinPartSize`, else `EntityTooSmall(partSize, MinPartSize)`.
  4. `objectSize`, when given, equals the total, else `InvalidRequest("The provided 'x-amz-mp-object-size' header
     value <v> does not match what was computed: <total>")`.
  5. The object checksum (below).
- **ETag:** `hex(md5(concatenation of the parts' 16-byte MD5s)) + "-" + partCount`.
- **Checksum:** only when the upload has an algorithm.
  - Composite: the algorithm's digest of the parts' digests concatenated in order, stored with
    `ChecksumType.Composite`; the core shows it with `-N`.
  - Full object: `CrcCombine` folds the parts' CRCs with their sizes, stored with `ChecksumType.FullObject`.
  - A request `checksum`:
    - On an upload without an algorithm → `InvalidRequest("The upload was created without a checksum
      algorithm")`.
    - Of another algorithm, or with a different Base64 → `BadDigest("The <ALG> you specified did not match the
      calculated checksum.")`. s3-tests sends `bad` and expects `BadDigest`.
- **In-memory backend:**
  - **Atomicity:** the object becomes visible and the upload disappears under one lock.
  - **Object:** owner = the upload's owner, metadata = the upload's metadata, `partsCount = Some(n)`; the bytes
    are the listed parts' chunks, concatenated.
- **Idempotency** (rgw): when the upload is gone and the key's current object has ETag
  `Multipart.etag(request.parts.map(_.etag))`, that object is returned; otherwise → `NoSuchUpload`.
- **Response:** `200` `CompleteMultipartUploadResult`:
  - `Location`: `http://<Host header><rawPath>`.
  - `Bucket`, `Key`, `ETag` (quoted).
  - When the object has a checksum: `Checksum<ALG>` (with `-N` for composite) and `ChecksumType`.
  - No error is ever sent inside a `200`: everything is decided before the response starts.

**AbortMultipartUpload** (`DELETE ...?uploadId=U`): `204`. A missing upload → `NoSuchUpload` (s3-tests
`test_abort_multipart_upload_not_found`). Parts still being uploaded fail `NoSuchUpload` when they commit.

**ListParts** (`GET /<bucket>/<key>?uploadId=U`):
- **Parameters:**
  - `max-parts` (absent or empty → 1000; digits fitting an `Int`, else `InvalidArgument` with ArgumentName
    `max-parts`; over 1000 clamped).
  - `part-number-marker` (absent or empty → none; digits fitting an `Int`, else `InvalidArgument` with
    ArgumentName `part-number-marker`).
  - `ListOperations.parseMaxKeys` becomes `private[s3] def parseCount(name: String, value: Option[String]):
    Either[S3Error, Int]` (the message names the parameter), used by both.
- **Backend:** parts with numbers above the marker, ascending, at most `maxParts` (`0`: none, not truncated);
  `NoSuchUpload` if the upload is missing.
- **Response:** `200` `ListPartsResult`:
  - `Bucket`, `Key`, `UploadId`, `PartNumberMarker` (as sent, else `0`).
  - `NextPartNumberMarker`: the last part returned, when any.
  - `MaxParts`, `IsTruncated`.
  - `Initiator` and `Owner` (`ID`, `DisplayName` = the upload's owner), `StorageClass` `STANDARD`.
  - `ChecksumAlgorithm` and `ChecksumType` when set.
  - `Part`s: `PartNumber`, `LastModified` (`BucketOperations.IsoDate`), `ETag` (quoted), `Size`,
    `Checksum<ALG>`.

**ListMultipartUploads** (`GET /<bucket>?uploads`):
- **Parameters:**
  - `prefix`, `delimiter` (empty = none), `encoding-type`: as in listing.
  - `max-uploads`: as `max-keys`.
  - `key-marker` → `afterKey`.
  - `upload-id-marker` → `afterUploadId`, ignored without `key-marker` (AWS).
- **In-memory backend:** uploads are ordered by (key in `Utf8Order`, then upload id).
  - With an `afterUploadId`: it drops uploads before `(afterKey, afterUploadId)` inclusive, then pages with
    `after = None`.
  - Otherwise it pages with `after = afterKey`.
  - It reuses `Listing.page`, with uploads as entries; one key may hold several uploads.
  - `nextAfterKey` and `nextAfterUploadId` come from the last item when truncated.
- **Response:** `200` `ListMultipartUploadsResult`:
  - `Bucket`, `KeyMarker`, `UploadIdMarker` (always, `""` when absent).
  - `NextKeyMarker` and `NextUploadIdMarker`, when truncated and set.
  - `Delimiter` (when set), `Prefix`, `MaxUploads`, `IsTruncated`.
  - `Upload`s: `Key`, `UploadId`, `Initiator` and `Owner` (`ID`, `DisplayName` = owner), `StorageClass`
    `STANDARD`, `Initiated` (`IsoDate`), `ChecksumAlgorithm`/`ChecksumType` when set.
  - `CommonPrefixes`/`Prefix`; `EncodingType` `url` when asked.
  - With `url`, these are percent-encoded: `Key`, `Prefix`, `Delimiter`, `KeyMarker`, `NextKeyMarker`, and
    `CommonPrefixes/Prefix`.

**GET/HEAD `?partNumber=N`:**
- **Request:**
  - The value parses like UploadPart's (`InvalidArgument`).
  - Together with `Range` → `InvalidRequest("Cannot specify both Range header and partNumber query parameter")`.
- **SPI:** `GetObjectRequest` gains `partNumber: Option[Int] = None`.
- **Backend:** it checks `select` (the conditions), then serves the part.
  - A multipart object: the part's bytes, as `range = Some(ByteRange(...))`.
  - A non-multipart object: part 1 is the whole object (`range = None`).
  - A part past the count → `InvalidPart` (400, s3-tests).
  - A zero-length part → `InvalidRange` (a `ByteRange` cannot be empty).
- **The in-memory backend** keeps each object's part sizes (empty for a PUT object).
- **Response:**
  - The part as a `206` with `Content-Range`. A non-multipart part 1 is a `200`.
  - `x-amz-mp-parts-count` when `partsCount` is set.
  - No checksum header on a `206`, as for ranges.
- **HEAD with `partNumber`** calls `backend.getObject` (the same select and part) and cancels the body.

**Not in L9** (into `Backlog.txt`): UploadPartCopy (still `NotImplemented`); `x-amz-checksum-type` on UploadPart;
CRC64NVME computed by default for uploads without a checksum (already listed for PUT).

## Review Focus

- **A retried Complete.** Its response was lost and the client retries: the retry must return the object
  (`200`, same ETag), not `NoSuchUpload`. A retry after the key was overwritten is `NoSuchUpload`. (Task 2:
  `completing again returns the object these parts produced`.)
- **Abort or Complete while a part is still streaming.** The part's commit must fail `NoSuchUpload`, store
  nothing and leave the completed object alone. (Task 2: `a part still uploading when the upload ends fails
  NoSuchUpload`.)
- **Completing with a subset of the parts, with re-sent parts.** Only the listed parts form the object, in order;
  a re-sent part's latest bytes and ETag win. (Task 2: `a re-sent part replaces the earlier one`, `completing
  with some of the parts uses only those`.)
- **Complete's `x-amz-checksum-*` header.** It must be compared with the object's checksum, never with the XML
  body, including a composite value with `-N`. (Task 5: `the checksum header is the object's, not the body's`.)
- **Keys needing escaping** (`&`, `<`, spaces at either end, non-ASCII) in Create, Complete and both listings,
  with and without `encoding-type=url`. (Task 4 `a key with special characters ...`, Task 6 `encoding-type=url
  ...`.)

---

### Task 1: Backend helpers — `CrcCombine` and `Multipart`

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/body/CrcCombine.scala`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/Multipart.scala`
- Create: `core/src/test/scala/io/github/aspen_ddp/asyncs3/body/CrcCombineSuite.scala`
- Create: `core/src/test/scala/io/github/aspen_ddp/asyncs3/storage/MultipartSuite.scala`

**Interfaces:**
- Produces:
  - `object CrcCombine` with `def combine(algorithm: ChecksumAlgorithm, crcA: Array[Byte], crcB: Array[Byte],
    lengthB: Long): Array[Byte]`. It works for CRC32, CRC32C and CRC64NVME, whose digests are big-endian as
    `ChecksumAlgorithm` produces them; any other algorithm throws `IllegalArgumentException`.
  - `object Multipart` with:
    - `val MinPartSize: Long = 5L << 20`, `val MaxPartNumber = 10000`, `val MaxPartSize: Long = 5L << 30`
    - `def etag(partEtags: Seq[String]): Option[String]`: `None` unless every ETag is 32 hex digits
    - `def partChecksum(upload: UploadInfo, digests: BodyDigests): Either[S3Error, Option[Checksum]]`
    - `def complete(upload: UploadInfo, stored: Map[Int, PartInfo], request: CompleteUploadRequest):
      Either[S3Error, Completion]`
  - `final case class Completion(parts: Vector[PartInfo], size: Long, etag: String, checksum: Option[Checksum])`
    (in `Multipart.scala`), where `parts` are the stored parts listed, in order.

- [ ] **Step 1: Write the failing tests**

`CrcCombineSuite`: for each of CRC32, CRC32C, CRC64NVME, and for splits of 1000 random bytes at 0, 1, 500 and
1000, `combine(alg, crc(a), crc(b), b.length)` equals `crc(a ++ b)`. Here `crc` is
`alg.newDigest().update(...).result()`. Also: SHA256 throws `IllegalArgumentException`.

`MultipartSuite`: build an `UploadInfo` and a `Map[Int, PartInfo]` by hand. A part is `PartInfo(n, md5Hex(bytes),
size, Instant.EPOCH, checksum)`; sizes can be stated without real bytes, except where a checksum is computed.

| Test | Assertions |
|---|---|
| `etag is the MD5 of the parts' MD5s, with the part count` | `etag(Seq(md5Hex("a"), md5Hex("b")))` == `md5Hex(md5("a") ++ md5("b")) + "-2"`; `etag(Seq("xyz"))` is `None` |
| `complete joins the listed parts in order` | Parts 1 (5 MiB), 2 (5 MiB), 3 (1 byte); completing 1, 2, 3 gives the 3 stored parts in order, size `10 MiB + 1`, and the ETag from `etag` |
| `parts out of order or repeated are InvalidPartOrder` | `[2, 1]` and `[1, 1]` → `InvalidPartOrder` |
| `a part not uploaded, or with another ETag, is InvalidPart` | Part 4 missing → `InvalidPart`; part 1 with `"f" * 32` → `InvalidPart` |
| `a part checksum that differs from the stored one is InvalidPart` | `CompletedPart(1, etag, Some("AAAAAA=="))` against a stored CRC32 of other bytes → `InvalidPart` |
| `every part but the last must be at least 5 MiB` | Parts of 5 MiB − 1 and 1 → `EntityTooSmall` with `proposedSize` `5 MiB − 1` and `minSizeAllowed` 5242880; a single 1-byte part completes |
| `a subset of the parts may be completed` | Parts 1, 2, 3 stored; completing 1 and 3 gives 2 parts and the size of those two |
| `objectSize must equal the total` | `objectSize = Some(total + 1)` → `InvalidRequest`; `Some(total)` completes |
| `a composite checksum digests the parts' digests` | Upload SHA256/Composite, parts with real bytes and SHA256 checksums: checksum = `Checksum(SHA256, b64(sha256(d1 ++ d2)), Composite)` |
| `a full-object CRC checksum combines the parts' CRCs` | Upload CRC32/FullObject, parts `a` (5 MiB) and `b`: checksum = `Checksum(CRC32, b64(crc32(a ++ b)), FullObject)` |
| `a request checksum must match` | The computed composite value → completes; with `-2` already stripped by the core the same; another Base64 → `BadDigest`; another algorithm → `BadDigest`; any checksum on an upload without an algorithm → `InvalidRequest` |
| `partChecksum requires the upload's algorithm` | Upload CRC32: digests with CRC32 → `Right(Some(Checksum(CRC32, ..)))`; with SHA1 or none → `InvalidRequest` whose message names `crc32` and `sha1`/`null`. Upload without algorithm: digests' checksum returned as is |

- [ ] **Step 2: Run them and watch them fail**

Run: `sbt "core/testOnly *CrcCombineSuite *MultipartSuite"`
Expected: compile errors (`CrcCombine`, `Multipart` not found).

- [ ] **Step 3: Implement**
  - **`CrcCombine`:** zlib's `crc32_combine` (GF(2) operator squaring) generalised to 32 and 64 bits over the
    reflected polynomial. The polynomials are CRC32 `0xEDB88320`, CRC32C `0x82F63B78` and CRC64NVME
    `0x9A6C9329AC4BC9B5` (as in `Crc64Nvme.Reflected`). All three start and end with all ones, which the
    zlib form assumes.
  - **`Multipart.complete`:** the checks in Decisions' order.
    - The composite digest is computed with `alg.newDigest()`.
    - The full-object CRC is a fold of `CrcCombine.combine` over the parts, starting from the first part's CRC.
  - **`partChecksum`:** the mismatch message is in Decisions.

- [ ] **Step 4: Run them and watch them pass**

Run: `sbt "core/testOnly *CrcCombineSuite *MultipartSuite"`
Expected: all pass.

- [ ] **Step 5: Run the full suite and commit**

Run: `sbt test`; expected: all modules pass.

```bash
git add core
git commit -m "Add multipart backend helpers: completion checks, multipart ETag, composite and combined CRC checksums"
```

---

### Task 2: In-memory multipart writes, with conformance tests

**Files:**
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/InMemoryBackend.scala`
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/StorageBackend.scala` (scaladoc: `uploadPart`
  checks the upload before reading; `abortMultipartUpload` fails `NoSuchUpload`; `completeMultipartUpload` uses
  `Multipart.complete`)
- Modify: `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit/StorageBackendConformance.scala`
- Modify: `core/src/test/scala/io/github/aspen_ddp/asyncs3/storage/InMemoryBackendSuite.scala`

**Interfaces:**
- Consumes: Task 1's `Multipart.complete`, `Multipart.partChecksum` and `Multipart.etag`.
- Produces: `createMultipartUpload`, `uploadPart`, `completeMultipartUpload`, `abortMultipartUpload` on
  `InMemoryBackend`, as in Decisions.
  - State per bucket: uploads by id, each holding its `UploadInfo` and its parts (`PartInfo` and chunks) by
    number.
  - `StoredObject` gains `partSizes: Vector[Long]`, empty for PUT objects; Task 7 reads it.

- [ ] **Step 1: Write the failing conformance tests**
  - Helpers in the suite:
    - `upload(b, key, alg = None, type = None): UploadInfo`.
    - `part(b, key, id, n, bytes, checksum = None): PartInfo`: three chunks, digests from `digestsOf`.
    - `mib(n, fill)`: n MiB of the byte `fill`.
  - Parts are 5 MiB `mib(5, n)` except the last.

| Test | Assertions |
|---|---|
| `createMultipartUpload records the upload; ids sort by creation` | Two uploads of one key: distinct ids, second id > first; `UploadInfo` has key, owner, metadata, algorithm and type as requested; missing bucket → `NoSuchBucket` |
| `a completed upload is the object its parts make` | 3 parts (5 MiB, 5 MiB, 3 bytes) uploaded out of order (3, 1, 2), completed 1-2-3: `getObject` bytes = the concatenation, `etag` = `Multipart.etag(md5s)`, `partsCount` `Some(3)`, size, metadata and owner from the upload; the upload is gone (`uploadPart` to it → `NoSuchUpload`) |
| `a re-sent part replaces the earlier one` | Part 1 sent with bytes x, then y: `PartInfo.etag` is y's MD5; completing with y's ETag succeeds and the object holds y; x's ETag → `InvalidPart` |
| `completing with some of the parts uses only those` | Parts 1, 2, 3 uploaded; complete 1 and 3 → object = part 1 ++ part 3, `partsCount` 2 |
| `completing again returns the object these parts produced` | Complete, then complete again with the same parts → the same `ObjectInfo`; put another object at the key, complete again → `NoSuchUpload` |
| `completion errors leave the upload in place` | `InvalidPart` (wrong ETag), `InvalidPartOrder`, `EntityTooSmall` each fail, then a correct completion succeeds |
| `uploadPart, complete and abort of a missing upload are NoSuchUpload` | Random id; also the id of an upload of another key; `uploadPart` cancels its body without reading it (a recording stream: `cancelled`, 0 reads) |
| `abortMultipartUpload discards the upload` | Abort → later `uploadPart`/`complete`/`abort` → `NoSuchUpload`; no object at the key |
| `a part still uploading when the upload ends fails NoSuchUpload` | Start `uploadPart` with a body whose last read waits on a `Promise`; abort the upload; release the body → the part fails `NoSuchUpload`. Same with a completion (of other parts) in place of the abort, and the completed object is unchanged |
| `a part whose digests fail stores nothing` | `uploadPart` with failed `digests` fails; completing with that part number → `InvalidPart` |
| `a part must carry the upload's checksum` | Upload with CRC32: a part without a checksum → `InvalidRequest`; with CRC32 → `PartInfo.checksum` set; completing gives a composite `Checksum` |
| `deleteBucket discards uploads in progress` | Bucket with an upload and no object: `deleteBucket` succeeds |

`InMemoryBackendSuite`: remove `createMultipartUpload`, `uploadPart`, `completeMultipartUpload` and
`abortMultipartUpload` from "multipart operations are NotImplemented until their chunk". Add `"a completion
with a precondition is NotImplemented"` (`precondition = Some(WritePrecondition.IfNoneMatch)` →
`NotImplemented`, the upload still completes afterwards without one).

- [ ] **Step 2: Run them and watch them fail**

Run: `sbt testkit/test "core/testOnly *InMemoryBackendSuite"`
Expected: the new conformance tests fail with `NotImplemented` (the 33 existing ones pass); the InMemoryBackendSuite
precondition test fails the same way.

- [ ] **Step 3: Implement** the four operations as in Decisions.
  - `uploadPart` follows `putObject`'s shape: a locked check, then cancel-on-failure, read, digests, then a locked
    commit with the same length check (`IncompleteBody`).
  - `deleteBucket` keeps checking only objects; uploads go with the bucket.

- [ ] **Step 4: Run them and watch them pass**

Run: `sbt testkit/test "core/testOnly *InMemoryBackendSuite"`; expected: all pass.

- [ ] **Step 5: Run the full suite and commit**

Run: `sbt test`; expected: all modules pass.

```bash
git add core testkit
git commit -m "Create, upload, complete and abort multipart uploads in the in-memory backend; conformance tests"
```

---

### Task 3: In-memory ListParts and ListMultipartUploads

**Files:**
- Modify: `InMemoryBackend.scala`, `StorageBackendConformance.scala`, `InMemoryBackendSuite.scala` (as in Task 2)

**Interfaces:**
- Consumes: Task 2's upload state; `Listing.page`.
- Produces: `listParts` and `listMultipartUploads` on `InMemoryBackend`, as in Decisions. Task 6 relies on
  `ListUploadsResult.nextAfterKey`/`nextAfterUploadId` and on `ListPartsResult.truncated`.

- [ ] **Step 1: Write the failing conformance tests**

| Test | Assertions |
|---|---|
| `listParts lists parts in number order with their info` | Parts 3, 1, 2 uploaded → numbers `1, 2, 3`, each with the `PartInfo` `uploadPart` returned; `result.upload` is the `UploadInfo` |
| `listParts pages with afterPart and maxParts` | 3 parts: `maxParts 2` → 1, 2, truncated; `afterPart 2` → 3, not truncated; `maxParts 0` → none, not truncated |
| `listParts of a missing upload is NoSuchUpload` | Random id → `NoSuchUpload`; missing bucket → `NoSuchBucket` |
| `listMultipartUploads lists by key, then by creation` | Uploads `b` (twice), `a`, `c/d` → keys `a, b, b, c/d`; the two `b`s in creation order; completed and aborted uploads are gone |
| `prefix and delimiter group uploads like keys` | Prefix `c/`, delimiter `/` and keys `c/d`, `c/e/f`, `c/e/g` → upload `c/d`, common prefix `c/e/` |
| `paging with the markers returns every upload once` | 5 uploads over 3 keys (two keys with 2 uploads), `maxUploads 2`: follow `nextAfterKey`/`nextAfterUploadId` until not truncated; every upload exactly once, in order |
| `an afterKey without afterUploadId skips all of that key's uploads` | `afterKey b` → no `b` uploads |

In `InMemoryBackendSuite`, delete the "multipart operations are NotImplemented until their chunk" test: no
operation is left in it.

- [ ] **Step 2: Run them and watch them fail**

Run: `sbt testkit/test`
Expected: the 7 new tests fail with `NotImplemented`.

- [ ] **Step 3: Implement** `listParts` and `listMultipartUploads` as in Decisions.

- [ ] **Step 4: Run them and watch them pass** — `sbt testkit/test "core/testOnly *InMemoryBackendSuite"`.

- [ ] **Step 5: Run the full suite and commit**

Run: `sbt test`; expected: all modules pass.

```bash
git add core testkit
git commit -m "List parts and multipart uploads in the in-memory backend; conformance tests"
```

---

### Task 4: Create, UploadPart and Abort over HTTP; route before digests

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/MultipartOperations.scala`
- Create: `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/MultipartOperationsSuite.scala`
- Modify: `s3/S3Handler.scala` (route, then `RequestBody.prepare`; dispatch), `body/DigestStream.scala`
  (`RequestBody.prepare` parameter), `s3/ObjectHeaders.scala` (`refused`, `writePrecondition` moved from
  `ObjectOperations`), `s3/ObjectOperations.scala`
- Modify: `CLAUDE.md`

**Interfaces:**
- Consumes: Task 2's backend operations.
- Produces:
  - `final class MultipartOperations(backend: StorageBackend)(using ExecutionContext)` with
    `createMultipartUpload`, `uploadPart`, `abortMultipartUpload` (Tasks 5 and 6 add `completeMultipartUpload`,
    `listParts`, `listMultipartUploads`). Each is `(S3Request, RequestContext) => Future[HttpResponse]`.
  - `object MultipartOperations` with `private[s3] def parsePartNumber(value: Option[String]): Either[S3Error,
    Int]`. Task 7 uses it.
  - `RequestBody.prepare(headers, body, trailing, bodyChecksumHeaders: Boolean = true)`.
  - `ObjectHeaders.refused(headers: Headers): Option[S3Error]`.
  - `ObjectHeaders.writePrecondition(headers: Headers): Either[S3Error, Option[WritePrecondition]]`.

- [ ] **Step 1: Write the failing tests** in `MultipartOperationsSuite extends AnyFunSuite with HandlerTesting`.
  - The `handler()`, `path(key)` and `put` patterns follow `DeleteObjectsOperationSuite`.
  - Helpers:
    - `create(h, key, headers = Headers.empty): String` (the upload id from the XML).
    - `uploadPart(h, key, id, n, bytes, headers = Headers.empty): (HttpResponse, Array[Byte])` (signed
      payload, `Content-Length`).

| Test | Assertions |
|---|---|
| `CreateMultipartUpload answers the upload id` | `POST /bkt1/k?uploads` → 200 `application/xml`, `InitiateMultipartUploadResult` in the S3 namespace with `Bucket` `bkt1`, `Key` `k`, non-empty `UploadId`; no `x-amz-checksum-algorithm` header |
| `a key with special characters is echoed exactly` | Key `" a&b<ü "` (percent-encoded in the path) → `Key` is exactly that |
| `the checksum algorithm and type are resolved and echoed` | `x-amz-checksum-algorithm: crc32` → headers `x-amz-checksum-algorithm: CRC32`, `x-amz-checksum-type: COMPOSITE`; `CRC64NVME` → `FULL_OBJECT`; `CRC32C` + `x-amz-checksum-type: full_object` → `FULL_OBJECT` |
| `bad checksum headers are InvalidRequest` | Algorithm `MD5`; type `PARTIAL`; type without algorithm; `CRC64NVME` + `COMPOSITE`; `SHA256` + `FULL_OBJECT` → each 400 `InvalidRequest` |
| `later-phase headers on Create are NotImplemented` | `x-amz-tagging: a=b` → 501 |
| `UploadPart answers the part's ETag and checksum` | Upload 3 bytes as part 1 → 200, `ETag` = quoted MD5 hex; with `x-amz-checksum-crc32` (right value) → that header echoed, and no `x-amz-checksum-type` |
| `a bad partNumber is InvalidArgument` | `partNumber` absent, `0`, `10001`, `x`, `-1` → 400 `InvalidArgument` with `ArgumentName` `partNumber`; the body is cancelled (recording stream) |
| `UploadPart without a length, or too large, is refused unread` | No `Content-Length` → 411 `MissingContentLength`; `Content-Length: 5368709121` → 400 `EntityTooLarge`; body cancelled, 0 reads |
| `UploadPart to a missing upload is NoSuchUpload` | Random `uploadId` → 404 `NoSuchUpload` with `UploadId` |
| `a part with a wrong Content-MD5 is BadDigest and not stored` | Wrong `Content-MD5` → 400 `BadDigest`; ListParts through the backend shows no part (call `backend.listParts` directly) |
| `AbortMultipartUpload answers 204; a second abort is NoSuchUpload` | `DELETE ...?uploadId=` → 204, again → 404 `NoSuchUpload` |

In `ObjectOperationsSuite` nothing changes: the moved helpers keep PutObject's behaviour, and its tests prove it.

- [ ] **Step 2: Run them and watch them fail**

Run: `sbt "core/testOnly *MultipartOperationsSuite"`
Expected: every test fails with 501 `NotImplemented`. Once the `MultipartOperations` object exists for
`parsePartNumber`, the suite compiles.

- [ ] **Step 3: Implement**
  - `MultipartOperations` with the three operations, as in Decisions.
  - `S3Handler.handle` routes the request first (with its raw body), then calls `RequestBody.prepare(...,
    bodyChecksumHeaders = operation != CompleteMultipartUpload)`. It dispatches with the `S3Request` whose
    `http.body` is the digest stream. Routing errors now come before digest-header errors; if an existing test
    pins the old order, ledger it as a ruling and update the test.
  - `dispatch` gains the three cases.
  - Move `refusedHeader` and `writePrecondition` into `ObjectHeaders` as `refused` and `writePrecondition`.

- [ ] **Step 4: Run them and watch them pass** — `sbt "core/testOnly *MultipartOperationsSuite *ObjectOperationsSuite *S3HandlerSuite"`.

- [ ] **Step 5: Document** in `CLAUDE.md`:
  - Add `MultipartOperations` to the `s3` row.
  - The `S3Handler.handle` bullet now reads: authenticate, route, `RequestBody.prepare`, dispatch.
  - Start a "Multipart (`MultipartOperations`)" bullet group before "Every other operation", with Create,
    UploadPart and Abort from Decisions.

- [ ] **Step 6: Run the full suite and commit**

```bash
git add core CLAUDE.md
git commit -m "Serve CreateMultipartUpload, UploadPart and AbortMultipartUpload; route before preparing body digests"
```

---

### Task 5: CompleteMultipartUpload over HTTP

**Files:**
- Modify: `s3/MultipartOperations.scala`, `s3/S3Handler.scala` (dispatch), `MultipartOperationsSuite.scala`,
  `CLAUDE.md`
- Modify: `xml/XmlReader.scala` (add `XmlElement.leafText`) and `s3/DeleteObjectsOperation.scala` (use it
  instead of its private `textOf`)

**Interfaces:**
- Consumes: Task 4's suite helpers and handler ordering; Task 2's `completeMultipartUpload`.
- Produces:
  - `MultipartOperations.completeMultipartUpload`.
  - `object MultipartOperations` gains `val MaxCompleteBytes: Long = 8L << 20` and `val MaxCompleteElements:
    Int = 8 * Multipart.MaxPartNumber`.
  - `XmlElement.leafText(name: String): Either[S3Error, Option[String]]`, with `DeleteObjectsOperation.textOf`'s
    contract: none → `None`; one child without elements → its text; else `MalformedXML`.

- [ ] **Step 1: Write the failing tests.** Helpers:
  - `complete(h, key, id, parts: Seq[(Int, String)], headers = Headers.empty)`, which builds
    `<CompleteMultipartUpload><Part><PartNumber>n</PartNumber><ETag>"etag"</ETag></Part>...`.
  - `completeXml(h, key, id, xml, headers)`.
  - Use 5 MiB parts (`Array.fill(5 << 20)(n.toByte)`) where two parts are needed.

| Test | Assertions |
|---|---|
| `CompleteMultipartUpload makes the object` | Parts 1 (5 MiB) and 2 (3 bytes) → 200, `CompleteMultipartUploadResult` with `Location` `http://<Host>/bkt1/k`, `Bucket`, `Key`, `ETag` = quoted `md5(md5₁ ++ md5₂)-2`; GET returns the 5 MiB + 3 bytes with that ETag |
| `a retried completion answers the same object` | Complete twice with the same parts → both 200 with the same `ETag` |
| `malformed completions are MalformedXML and complete nothing` | Empty body; `not xml`; root `Parts`; no `Part`; `Part` without `PartNumber`; without `ETag`; `PartNumber` `x`; `PartNumber` twice in a `Part`; 10001 `Part`s → each 400 `MalformedXML`; afterwards a correct completion succeeds |
| `CompletedMultipartUpload is accepted as the root` | The same parts under `CompletedMultipartUpload` → 200 |
| `part errors are rendered` | Wrong ETag → 400 `InvalidPart`; parts `2, 1` → 400 `InvalidPartOrder`; two 1-byte parts → 400 `EntityTooSmall` with `ProposedSize` 1 and `MinSizeAllowed` 5242880; unknown upload → 404 `NoSuchUpload` |
| `the checksum header is the object's, not the body's` | Upload created with `SHA256`, one part with its `x-amz-checksum-sha256`. Complete with `x-amz-checksum-sha256: <composite>-1` → 200 with `ChecksumSHA256` `<composite>-1` and `ChecksumType` `COMPOSITE`. With `x-amz-checksum-sha256: bad` → 400 `BadDigest` (not `InvalidRequest`). The part's `ChecksumSHA256` in the XML equal to the stored one → accepted; another value → `InvalidPart` |
| `a full-object CRC upload answers the combined CRC` | Created `CRC32` + `FULL_OBJECT`, parts of 5 MiB and 3 bytes with their CRC32 headers → `ChecksumCRC32` = CRC32 of all the bytes (no `-N`), `ChecksumType` `FULL_OBJECT`; HEAD with `x-amz-checksum-mode: ENABLED` → the same header and `x-amz-checksum-type: FULL_OBJECT` |
| `x-amz-mp-object-size is checked` | Right total → 200; wrong → 400 `InvalidRequest`; `abc` → 400 `InvalidArgument` |
| `a body over 8 MiB is MalformedXML` | `Content-Length: 8388609` → 400 `MalformedXML`, body cancelled unread |
| `If-None-Match on completion is NotImplemented` | `If-None-Match: *` → 501 |

`XmlReaderSuite`: `leafText` none / one / nested / repeated (three assertions in one test, `"leafText reads a
unique leaf child"`).

- [ ] **Step 2: Run them and watch them fail**

Run: `sbt "core/testOnly *MultipartOperationsSuite *XmlReaderSuite"`
Expected: does not compile until `leafText` and `MaxCompleteBytes` exist; then the new tests fail with 501.

- [ ] **Step 3: Implement**
  - `completeMultipartUpload` follows DeleteObjects' order:
    1. Refuse a declared length over the cap.
    2. `readAll` (`BodyTooLarge` → `MalformedXML`).
    3. Await `digests`.
    4. Parse.
    5. Read the headers (checksum with `-N` stripped, object size, precondition).
    6. Call the backend.
    7. Render.
  - Switch `DeleteObjectsOperation` to `leafText`.

- [ ] **Step 4: Run them and watch them pass** — `sbt "core/testOnly *MultipartOperationsSuite *XmlReaderSuite *DeleteObjectsOperationSuite"`.

- [ ] **Step 5: Document** the Complete bullets in `CLAUDE.md`'s Multipart group (body, parsing, header use,
  validation order, ETag, checksums, idempotency, response).

- [ ] **Step 6: Run the full suite and commit**

```bash
git add core CLAUDE.md
git commit -m "Serve CompleteMultipartUpload: verified XML body, part checks, multipart ETag and checksums, idempotent retries"
```

---

### Task 6: ListParts and ListMultipartUploads over HTTP

**Files:**
- Modify: `s3/MultipartOperations.scala`, `s3/ListOperations.scala` (`parseCount`; make its `Writer`
  `private[s3]` for reuse), `s3/S3Handler.scala` (dispatch), `MultipartOperationsSuite.scala`,
  `S3HandlerSuite.scala`, `CLAUDE.md`

**Interfaces:**
- Consumes: Task 3's backend listings.
- Produces: `MultipartOperations.listParts` and `MultipartOperations.listMultipartUploads`.
  - `ListOperations.parseCount(name: String, value: Option[String]): Either[S3Error, Int]` (`private[s3]`). The
    error message is `"Provided <name> not an integer or within integer range"`, with the same ArgumentName.

- [ ] **Step 1: Write the failing tests**

| Test | Assertions |
|---|---|
| `ListParts lists the parts` | Parts 2 and 1 uploaded → `ListPartsResult` with `Bucket`, `Key`, `UploadId`, `PartNumberMarker` `0`, `NextPartNumberMarker` `2`, `MaxParts` `1000`, `IsTruncated` `false`, `Initiator/ID` and `Owner/ID` = the access key id, `StorageClass` `STANDARD`; `Part`s 1, 2 with `ETag` quoted, `Size`, `LastModified` |
| `ListParts pages` | 3 parts, `max-parts=2` → parts 1, 2, `IsTruncated` `true`, `NextPartNumberMarker` `2`; `part-number-marker=2` → part 3 |
| `ListParts parameters are checked` | `max-parts=x` → 400 `InvalidArgument` (`ArgumentName` `max-parts`); `part-number-marker=x` → ArgumentName `part-number-marker`; `max-parts=5000` → `MaxParts` `1000` |
| `ListParts shows checksums` | Upload with `CRC32`: `ChecksumAlgorithm` `CRC32`, `ChecksumType` `COMPOSITE`, each `Part` has `ChecksumCRC32` |
| `ListMultipartUploads lists uploads` | Uploads of `a`, `b`, `b` → `ListMultipartUploadsResult` with `Bucket`, `KeyMarker` `""`, `UploadIdMarker` `""`, `Prefix` `""`, `MaxUploads` `1000`, `IsTruncated` `false`; `Upload`s `a, b, b` in that order with `UploadId`, `Initiator`, `Owner`, `StorageClass`, `Initiated` |
| `ListMultipartUploads pages with key-marker and upload-id-marker` | `max-uploads=2` → `a`, first `b`, `IsTruncated`, `NextKeyMarker` `b`, `NextUploadIdMarker` = first `b`'s id; next page with both markers → second `b` only; `upload-id-marker` alone is ignored |
| `encoding-type=url encodes keys and prefixes` | Upload of key `"x y/ü"`, delimiter `/`, `encoding-type=url` → `CommonPrefixes/Prefix` `x%20y/`, `EncodingType` `url`; prefix `x y/` → `Key` `x%20y/%C3%BC`, `Prefix` `x%20y/` |
| `ListMultipartUploads of a missing bucket is NoSuchBucket` | `GET /nobkt?uploads` → 404 |

`S3HandlerSuite`: "unimplemented Phase 1 operations are 501 NotImplemented naming the operation" uses `GET
/b?uploads`, which is now implemented, and after this task every Phase 1 operation is. Rename it `"operations
outside Phase 1 are 501 NotImplemented"` and send `GET /b?acl`; keep its other assertions, with the message
naming `acl`.

- [ ] **Step 2: Run them and watch them fail** — `sbt "core/testOnly *MultipartOperationsSuite"`; expected: the
  new tests fail with 501.

- [ ] **Step 3: Implement** both operations and their dispatch cases, as in Decisions. `ListOperations` uses
  `parseCount("max-keys", ...)`.

- [ ] **Step 4: Run them and watch them pass** — `sbt "core/testOnly *MultipartOperationsSuite *ListOperationsSuite *S3HandlerSuite"`.

- [ ] **Step 5: Document** the two listings in `CLAUDE.md`'s Multipart group.

- [ ] **Step 6: Run the full suite and commit**

```bash
git add core CLAUDE.md
git commit -m "Serve ListParts and ListMultipartUploads"
```

---

### Task 7: GET and HEAD of one part (`?partNumber=N`)

**Files:**
- Modify: `storage/StorageBackend.scala` (`GetObjectRequest.partNumber` and its doc), `storage/InMemoryBackend.scala`,
  `s3/ObjectOperations.scala`, `StorageBackendConformance.scala`, `ObjectOperationsSuite.scala`, `CLAUDE.md`,
  `Backlog.txt`

**Interfaces:**
- Consumes: Task 2's `StoredObject.partSizes`; Task 4's `MultipartOperations.parsePartNumber`.
- Produces: `GetObjectRequest(bucket, key, select, versionId, partNumber: Option[Int] = None)`.

- [ ] **Step 1: Write the failing tests**

Conformance:

| Test | Assertions |
|---|---|
| `getObject with a partNumber serves that part of a multipart object` | A completed upload of parts 5 MiB and 3 bytes: part 2 → `range` `Some(ByteRange(5 MiB, 5 MiB + 2))` and its 3 bytes; part 1 → the first 5 MiB; part 3 → `InvalidPart` |
| `partNumber 1 of a non-multipart object is the whole object` | PUT `body`: part 1 → `range` `None`, bytes `body`; part 2 → `InvalidPart` |
| `select is applied before the part` | `select` returning `Left(PreconditionFailed("If-Match"))` with `partNumber` 1 → that error |

`ObjectOperationsSuite`: replace `partNumber on GET is NotImplemented until multipart` with:

| Test | Assertions |
|---|---|
| `GET partNumber of a multipart object is a 206 of the part` | A 2-part object made over HTTP. `?partNumber=2` → 206, `Content-Range: bytes 5242880-5242882/5242883`, `Content-Length` 3, `x-amz-mp-parts-count: 2`, `ETag` the object's. HEAD with the same query → 206 with the same headers and no body |
| `GET partNumber 1 of a PUT object is the whole object` | 200, body as put, no `x-amz-mp-parts-count`; `partNumber=2` → 400 `InvalidPart` |
| `partNumber with Range, or invalid, is refused` | `partNumber=1` + `Range: bytes=0-1` → 400 `InvalidRequest`; `partNumber=0` → 400 `InvalidArgument` |

- [ ] **Step 2: Run them and watch them fail** — `sbt testkit/test "core/testOnly *ObjectOperationsSuite"`.
  Expected: the conformance tests do not compile until `partNumber` exists. After that they fail because the
  part is ignored (the whole object is served); the HTTP tests fail with 501.

- [ ] **Step 3: Implement**
  - The backend applies `partNumber` after `select`, as in Decisions.
  - `ObjectOperations`:
    - `readChecks` validates `partNumber` (and refuses it with `Range`).
    - GET passes it on.
    - HEAD with `partNumber` uses `getObject` and cancels the body.
    - Both add `x-amz-mp-parts-count` when `partNumber` is set and `info.partsCount` is defined.

- [ ] **Step 4: Run them and watch them pass** — `sbt testkit/test "core/testOnly *ObjectOperationsSuite"`.

- [ ] **Step 5: Document**
  - **`CLAUDE.md`:**
    - In the GetObject bullets, replace "`partNumber` on GET/HEAD → `NotImplemented` until L9" with the part rules.
    - Update the Storage SPI bullet: `GetObjectRequest.partNumber`, and "CompleteMultipartUpload uses
      `Multipart.complete`".
  - **`Backlog.txt`:**
    - Remove the L2, L5 and L6 items this plan closed.
    - Add "Follow-ups from L9 (2026-12-16)": UploadPartCopy NotImplemented; `x-amz-checksum-type` on UploadPart
      ignored; `Location` in CompleteMultipartUploadResult always says `http://`.

- [ ] **Step 6: Run the full suite and commit**

```bash
git add core testkit CLAUDE.md Backlog.txt
git commit -m "Serve one part of an object with GET/HEAD ?partNumber; close the L9 backlog items"
```
