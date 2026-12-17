# L4: Streaming Bodies Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Accept the bodies modern S3 clients send. This means `aws-chunked` with per-chunk SigV4 signatures (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, with or without `-TRAILER`) or unsigned with a trailing checksum (`STREAMING-UNSIGNED-PAYLOAD-TRAILER`). Verify `Content-MD5` and `x-amz-checksum-*` (in headers or trailers: CRC32, CRC32C, CRC64NVME, SHA1, SHA256). Compute the running MD5 and the requested checksum while the body streams, so later chunks hand them to the backend.

**Architecture:**
- A new package `io.github.aspen_ddp.asyncs3.body` holds the digest side:
  - `ChecksumAlgorithm` (with a JDK-free `Crc64Nvme`).
  - `DigestStream`, a `ByteStream` that computes MD5 and the checksum, verifies them at end of stream and completes a `Future[BodyDigests]`.
  - `RequestBody.prepare`, which validates the checksum headers and builds the `DigestStream`.
- `auth` gains `AwsChunkedStream`, which decodes the framing, verifies each chunk's signature as its last byte passes, and parses and verifies the trailer.
- `SigV4Authenticator` checks the streaming headers before the key lookup and returns the decoded body. This replaces L3's `NotImplemented` (the Backlog item).
- `S3Handler` wraps the authenticated body in a `DigestStream` before routing. It passes `contentLength` and `digests` to `dispatch` in `RequestContext`.

**Tech Stack:** Scala 3.7.3, sbt, ScalaTest 3.2.18. JDK only: `java.util.zip.CRC32`/`CRC32C`, `MessageDigest` MD5/SHA-1/SHA-256, `java.util.Base64`, and the existing `SigV4` HMAC.

**Spec:** `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md` (chunk L4; "Core library shape": composable `ByteStream` decoders, and "the core computes MD5 (for the ETag) and the requested checksums while streaming and hands the finished values to the backend's commit step"). Reference: `../ceph/src/rgw/rgw_auth_s3.cc` (`AWSv4ComplMulti`), which is lax where this plan is strict (see rulings below).

## Global Constraints

- Everything in `CLAUDE.md`'s "Global constraints" applies (Scala 3.7.3, Futures with `given ExecutionContext`, `core` depends only on ScalaTest, quiet syntax, `read()`/`cancel()` never block, no adapter buffers a whole body)
- Bodies are never buffered whole. `AwsChunkedStream` passes data on as slices of the buffers it reads, without copying. It holds at most one header or trailer line, capped at 4096 bytes
- S3's error codes, statuses and messages where S3's are known. Where they are not, the choice is a ruling recorded below
- Every vector below was computed outside this codebase with Python (`hmac`, `hashlib`, `zlib`, bitwise CRC32C/CRC64NVME) before it was written here. The CRC check values for `123456789` match the CRC catalogue: CRC-32 `cbf43926`, CRC-32C `e3069283`, CRC-64/NVME `ae8b14860a799888`

**Decisions this plan takes (rulings, cost if wrong in brackets):**
- Malformed aws-chunked framing is `InvalidRequest("The aws-chunked body is malformed.")` [a different 400 code than S3's]. A body that ends early is `IncompleteBody()`.
- A decoded length other than `x-amz-decoded-content-length` is `IncompleteBody("The decoded length of the aws-chunked body does not match x-amz-decoded-content-length.")`. A missing `x-amz-decoded-content-length` is `MissingContentLength()` (411).
- A bad trailer section is the new `MalformedTrailerError` (400, S3's code), and so is a missing, unexpected or repeated trailer line.
- S3's 8 KiB minimum for signed non-final chunks (`InvalidChunkSizeError`) is not enforced, like rgw [we accept bodies S3 refuses].
- The final empty line may be missing (EOF in its place is accepted, as rgw does). Line endings must otherwise be CRLF.
- A chunk signature mismatch is `SignatureDoesNotMatch` with the chunk's (or trailer's) string to sign, the signature sent and the seed request's canonical request.
- `STREAMING-AWS4-ECDSA-P256-SHA256-*` stays `NotImplemented` (SigV4a is out of scope).
- Body-header validation (`Content-MD5`, `x-amz-checksum-*`, `x-amz-sdk-checksum-algorithm`) runs after authentication and before routing.

## Review Focus

1. **Chunk boundaries anywhere in the network buffers.** A size line, `;chunk-signature=`, a CRLF or a trailer line can be split across reads (Netty hands over 64 KiB pieces), and one read can hold several chunks. The decoded bytes and verdict must not depend on the split (Task 2: every split position of a small body, and fixed-stride splits of the AWS example).
2. **Truncated or overlong bodies.** A client that disconnects mid-chunk, or declares a size past `x-amz-decoded-content-length`, must fail the read. It must never end the stream cleanly with fewer bytes. An overlong chunk size fails at its header, before any of its data streams (Task 2).
3. **Tampered, reordered or replayed chunks.** The chained signature makes swapping two equal-size chunks fail. A bad chunk fails with `SignatureDoesNotMatch` before its last slice is returned, so a handler that reads to the end never commits it. That is the same contract as `PayloadSha256Stream` (Task 2, Task 3 over Netty).
4. **Trailer spellings SDKs send.** Mixed-case trailer names, spaces after `:`, a missing final CRLF, and CRC64NVME (the AWS CLI's default for some operations). Each must verify, and a wrong checksum must be `BadDigest` (400), not 500 (Task 1, Task 2).
5. **Unbounded buffering.** A size or trailer line that never ends (gigabytes of hex digits), or endless trailer lines, must fail at 4096 bytes or at 16 trailer lines. It must not grow memory (Task 2).

---

### Task 1: Checksums, digests and body-header validation

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/body/ChecksumAlgorithm.scala` (enum, `ChecksumDigest`, `Crc64Nvme`)
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/body/DigestStream.scala` (`BodyDigests`, `TrailingChecksum`, `DigestStream`, `RequestBody`)
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/body/ChecksumAlgorithmSuite.scala`, `.../body/DigestStreamSuite.scala`

**Interfaces:**
- Produces:
  - `trait ChecksumDigest { def update(buf: ByteBuffer): Unit; def result(): Array[Byte] }`. `update` reads the buffer's remaining bytes and leaves its position unchanged. `result` is big-endian for the CRCs.
  - `enum ChecksumAlgorithm(val name: String, val digestLength: Int)` with `CRC32("CRC32", 4)`, `CRC32C("CRC32C", 4)`, `CRC64NVME("CRC64NVME", 8)`, `SHA1("SHA1", 20)` and `SHA256("SHA256", 32)`. Members:
    - `def headerName: String`, which is `"x-amz-checksum-" + name.toLowerCase(Locale.ROOT)`
    - `def newDigest(): ChecksumDigest`
    - `def parse(base64: String): Option[Array[Byte]]`: strict `Base64.getDecoder`, `Some` only when exactly `digestLength` bytes come out
    - `def encode(digest: Array[Byte]): String` (standard Base64, padded)
  - `object ChecksumAlgorithm`:
    - `def fromName(s: String): Option[ChecksumAlgorithm]` (case-insensitive, `Locale.ROOT`)
    - `def fromHeader(name: String): Option[ChecksumAlgorithm]` (case-insensitive)
  - `final case class BodyDigests(length: Long, md5: Array[Byte], checksum: Option[(ChecksumAlgorithm, Array[Byte])])` with `def md5Hex: String` (lowercase) and `def checksumBase64: Option[String]`
  - `final case class TrailingChecksum(algorithm: ChecksumAlgorithm, value: () => Option[String])`. `value` is the trailer's value as sent, and is readable once the stream that carries it has ended.
  - `final class DigestStream(inner: ByteStream, contentMd5: Option[Array[Byte]], checksum: Option[ChecksumAlgorithm], expected: Option[Expected])(using ExecutionContext) extends ByteStream`, with `def digests: Future[BodyDigests]`.
    - `enum Expected { case Header(value: Array[Byte]); case Trailer(header: String, value: () => Option[String]) }`, nested in `object DigestStream`.
    - It passes `inner` through unchanged, always computing MD5 and the length, plus `checksum` if set.
    - At the first end of stream it checks in this order, and the first failure fails that read, every later read and `digests`:
      1. `contentMd5` differs: `BadDigest()`.
      2. `Trailer` value is `None`: `MalformedTrailerError()`.
      3. `Trailer` value does not `parse`: `InvalidRequest(s"Value for $header trailing header is invalid.")`.
      4. Checksum differs: `BadDigest(s"The ${alg.name} you specified did not match the calculated checksum.")`.
    - Otherwise `digests` succeeds.
    - A failure of `inner` fails `digests` with the same exception. `cancel()` cancels `inner` and fails `digests` with `StreamAborted`.
  - `object RequestBody { def prepare(headers: Headers, body: ByteStream, trailing: Option[TrailingChecksum])(using ExecutionContext): Either[S3Error, DigestStream] }` checks these in order:
    1. `Content-MD5` present but not Base64 of 16 bytes: `InvalidDigest()`.
    2. More than one of the five `x-amz-checksum-*` headers, or one of them together with `trailing`: `InvalidRequest("Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed.")`.
    3. That header's value does not `parse`: `InvalidRequest(s"Value for ${alg.headerName} header is invalid.")`.
    4. `x-amz-sdk-checksum-algorithm` present but unknown: `InvalidRequest("Value for x-amz-sdk-checksum-algorithm header is invalid.")`.
    5. `x-amz-sdk-checksum-algorithm` present with no checksum header and no trailer, or naming a different algorithm: `InvalidRequest("x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found.")`.
    6. Otherwise `Right(DigestStream(...))`, with the algorithm and `Expected` from the header or the trailer.
  - `S3Error.MalformedTrailerError(message = "The request contained trailing data that was not well-formed or did not conform to our published schema.")` (400). Add it here because `DigestStream` uses it.

- [ ] **Step 1: Write the failing tests**

  `ChecksumAlgorithmSuite`. `encode(digest(x))` must give these values. Feed each digest in one buffer and also one byte per buffer:

  | input | CRC32 | CRC32C | CRC64NVME | SHA1 | SHA256 |
  |---|---|---|---|---|---|
  | `123456789` | `y/Q5Jg==` | `4waSgw==` | `rosUhgp5mIg=` | `98O8HYCOBHMq32eZZczDTKeuNEE=` | `FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU=` |
  | empty | `AAAAAA==` | `AAAAAA==` | `AAAAAAAAAAA=` | `2jmj7l5rSw0yVb/vlWAYkK/YBwk=` | `47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=` |
  | `"a" * 66560` | `sK4Y7A==` | `sOO8/Q==` | `pRf+emrnL+A=` | `qOlv5ixdz2jRNhlSLmgH6iaTKRI=` | `zWnTiHxq+SZLEA17dgIzEzXZqn4718MM3G1vS/uzyIg=` |

  Also test that `update` leaves the buffer's position unchanged. Test `fromHeader("X-Amz-Checksum-CRC64NVME") == Some(CRC64NVME)`, `fromName("crc32c") == Some(CRC32C)` and `fromName("MD5") == None`. `parse` rejects `y/Q5` (3 bytes), `rosUhgp5mIg=` for CRC32 (8 bytes) and `!!!!`.

  `DigestStreamSuite`. MD5 vectors: `123456789` gives `JfnnlDI7RTiF9RgfG2JNCw==`, empty gives `1B2M2Y8AsgTpgAmY7PhCfg==`, and `"a" * 66560` gives `2g0uF81ajxRjPGtK661+Ag==`.
  - Pass-through and digests: the bytes come out unchanged, and `digests` gives length 9, the MD5 above and `checksum == Some(CRC32 -> y/Q5Jg==)` when `CRC32` is requested.
  - Every failure in the list above, each in its own test:
    - The failing read and the next read both fail with the error, and `digests` fails with the same error.
    - The bytes before the end still pass through.
    - Content-MD5 is checked before the checksum when both are wrong.
  - A trailer `value` that turns `Some` only after the inner stream ends is read at end of stream. This test fails if `value()` is evaluated early.
  - `cancel()` fails `digests` with `StreamAborted`, and a failure of `inner` fails `digests` with that failure.
  - `RequestBody.prepare` (one test per rule, in the order above): each error with its exact message. It also accepts:
    - a lowercase `x-amz-sdk-checksum-algorithm: crc32` matching `x-amz-checksum-crc32`
    - a trailer with `x-amz-sdk-checksum-algorithm` naming the trailer's algorithm
    - no checksum headers at all (MD5 only, `checksum == None`)

- [ ] **Step 2: Run the tests and check they fail**

  Run: `sbt "core/testOnly *ChecksumAlgorithmSuite *DigestStreamSuite"`
  Expected: compile failure, because `ChecksumAlgorithm`, `DigestStream` and `RequestBody` are not defined.

- [ ] **Step 3: Implement** the two files and `MalformedTrailerError`.
  - CRC32 and CRC32C use `java.util.zip.CRC32`/`CRC32C` (`update(ByteBuffer)` on a `duplicate()`).
  - CRC64NVME is a reflected, table-driven CRC-64: polynomial `0x9a6c9329ac4bc9b5` (reflected `0xad93d23594c93659`), init all ones, final xor all ones. Build the table once in `object Crc64Nvme`.
  - SHA1 and SHA256 use `MessageDigest`.
  - `DigestStream`'s state is `@volatile` (reads are sequential but complete on different threads), as in `PayloadSha256Stream`. `digests` is a `Promise`.

- [ ] **Step 4: Run the tests and check they pass**

  Run: `sbt core/test`
  Expected: PASS, all core suites green, no warnings.

- [ ] **Step 5: Commit**

  ```bash
  git add core/src/main/scala/io/github/aspen_ddp/asyncs3/body core/src/test/scala/io/github/aspen_ddp/asyncs3/body core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Error.scala
  git commit -m "Add checksum algorithms, body digests and checksum header validation"
  ```

---

### Task 2: aws-chunked decoding with chunk and trailer signatures

**Files:**
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/auth/AwsChunkedStream.scala` (`ChunkSigning`, `AwsChunkedStream`)
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/auth/SigV4.scala` (two string-to-sign functions)
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/auth/AwsChunkedStreamSuite.scala`, `SigV4Suite.scala` (add cases)

**Interfaces:**
- Consumes: `ChecksumAlgorithm` and `MalformedTrailerError` (Task 1); `SigV4.signature`, `sha256Hex`, `EmptySha256` (L3).
- Produces:
  - `SigV4.chunkStringToSign(amzDate: String, scope: String, previousSignature: String, chunkSha256Hex: String): String` is `"AWS4-HMAC-SHA256-PAYLOAD\n$amzDate\n$scope\n$previousSignature\n$EmptySha256\n$chunkSha256Hex"`.
  - `SigV4.trailerStringToSign(amzDate: String, scope: String, previousSignature: String, canonicalTrailers: String): String` is `"AWS4-HMAC-SHA256-TRAILER\n$amzDate\n$scope\n$previousSignature\n" + sha256Hex(canonicalTrailers as UTF-8)`. `canonicalTrailers` is one `name:value\n` per trailer other than `x-amz-trailer-signature`, with the name lowercased and the value trimmed, sorted by name.
  - `final case class ChunkSigning(accessKeyId: String, signingKey: Array[Byte], amzDate: String, scope: String, seedSignature: String, canonicalRequest: String)`
  - `final class AwsChunkedStream(inner: ByteStream, signing: Option[ChunkSigning], trailer: Option[ChecksumAlgorithm], decodedLength: Long)(using ExecutionContext) extends ByteStream`, with `def trailerValue: Option[String]`. That is the declared trailer's value (trimmed, as sent) once `read()` has returned `None`, and `None` before then.
    - **Grammar.** In signed mode each chunk header is `hex;chunk-signature=sig\r\n`. In unsigned mode it is `hex\r\n`, with nothing after the hex. Then come exactly `size` data bytes and `\r\n`. A size of 0 is the final chunk, which has no data and no CRLF after it.
    - **Trailer section** (only when `trailer` is set):
      - Lines `name:value\r\n`. The name is compared case-insensitively, and the value is trimmed.
      - Exactly the declared header once and, in signed mode, `x-amz-trailer-signature` once.
      - Then the closing `\r\n`, which may be missing at EOF.
      - Without `trailer`, the final chunk is followed by `\r\n` (or EOF).
    - **Limits.**
      - `hex` is 1 to 16 hex digits (either case).
      - In signed mode, `sig` is 64 hex digits.
      - A line is at most 4096 bytes before its CRLF.
      - The trailer section has at most 16 lines.
    - **Signatures.** `prev` starts as `seedSignature`. When a chunk's last data byte is consumed, the chunk's signature is compared before the slice holding that byte is returned: constant-time, on lowercase. The final chunk is checked with `chunkSha256Hex = EmptySha256`. The trailer signature uses the final chunk's signature as `prev`.
    - **Errors** (each fails that read, every later read, and nothing after it is returned):
      - EOF before the framing is complete: `IncompleteBody()`.
      - Bad framing, a line over 4096 bytes, or bytes after the end: `InvalidRequest("The aws-chunked body is malformed.")`.
      - A chunk size that takes the total past `decodedLength`, or a final chunk reached short of it: `IncompleteBody("The decoded length of the aws-chunked body does not match x-amz-decoded-content-length.")`, raised at the chunk header.
      - Chunk or trailer signature mismatch: `SignatureDoesNotMatch(accessKeyId, stringToSign, sigSent, canonicalRequest)`.
      - Any trailer problem: `MalformedTrailerError()`.
    - Output buffers are non-empty slices (`duplicate()` with position and limit set) of the inner buffers. One inner buffer may yield several reads. `cancel()` cancels `inner`.

- [ ] **Step 1: Write the failing tests**

  **Shared values.** AWS's published `sigv4-streaming` example:
  - Secret `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY`, `20130524T000000Z`, `us-east-1`, scope `20130524/us-east-1/s3/aws4_request`.
  - Seed `4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9` (checked in Python from the example's canonical request).
  - Data `"a" * 65536` then `"a" * 1024`, so `decodedLength` is 66560 and the encoded length is 66824.
  - Chunk signatures:
    - chunk 1: `ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648`
    - chunk 2: `0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497`
    - final chunk: `b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9`

  `SigV4Suite`:
  - `signature(key, chunkStringToSign(..., seed, sha256Hex("a" * 65536)))` gives chunk 1's signature.
  - For the trailer `x-amz-checksum-crc32c:sOO8/Q==\n` after the final signature above, `trailerStringToSign` gives exactly `"AWS4-HMAC-SHA256-TRAILER\n20130524T000000Z\n20130524/us-east-1/s3/aws4_request\nb6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9\n1e376db7e1a34a8ef1c4bcee131a2d60a1cb62503747488624e10995f448d774"`, and its signature is `838d1eeafd0ec086f3e98ef47cfb73e3cf6fea3c489e22a61089fa643e8b4b61`.

  `AwsChunkedStreamSuite`. The helper `decode(encoded: Array[Byte], splits: Seq[Int], ...)` feeds `ByteStream(pieces*)` and reads everything.
  1. **AWS example, signed.** The encoded body is `10000;chunk-signature=ad80…\r\n` + data + `\r\n` + `400;chunk-signature=0055…\r\n` + data + `\r\n` + `0;chunk-signature=b6c6…\r\n\r\n` (66824 bytes). It decodes to the 66560 `a`s:
     - fed in one buffer
     - split every 997 bytes
     - split just before and after each CRLF and each `;`
  2. **Signed trailer.** Same chunks, then `0;chunk-signature=b6c6…\r\nx-amz-checksum-crc32c:sOO8/Q==\r\nx-amz-trailer-signature:838d1eea…\r\n\r\n` with `trailer = Some(CRC32C)`. It decodes, and `trailerValue == Some("sOO8/Q==")`.
  3. **Unsigned trailer.** `10000\r\n…\r\n400\r\n…\r\n0\r\nX-Amz-Checksum-Crc32c: sOO8/Q==\r\n\r\n` with `signing = None`. It decodes, with `trailerValue == Some("sOO8/Q==")`. Also with the final `\r\n` missing.
  4. **Every split position.** An unsigned three-byte body `3\r\nabc\r\n0\r\nx-amz-checksum-crc32:wrong-but-unchecked\r\n\r\n` is split at every single position, and also as one byte per buffer. Each gives `abc` and the same `trailerValue`. (The checksum value is `DigestStream`'s to check.)
  5. **Errors.** Each must fail with the exact error, then fail the next read too:
     - one byte of chunk 2's data flipped: `SignatureDoesNotMatch` whose `stringToSign` names chunk 2. All 65536 bytes of chunk 1 were returned first, and the read holding chunk 2's last byte fails.
     - chunk 1 and chunk 2 swapped, encoded with their original signatures: `SignatureDoesNotMatch`
     - a wrong final-chunk signature
     - a wrong trailer signature
     - the trailer signature line missing in signed mode: `MalformedTrailerError`
     - a trailer present when none is declared, a different trailer name, the trailer repeated, or 17 trailer lines: `MalformedTrailerError`
     - EOF mid-data: `IncompleteBody()`. EOF mid-header and EOF before the final chunk also give `IncompleteBody()`.
     - `decodedLength = 66559`: the error comes at chunk 2's header, after exactly 65536 bytes were returned
     - `decodedLength = 66561`: the error comes at the final chunk
     - `zz\r\n`, `10000;chunk-signature=short\r\n`, a `;chunk-signature=` in unsigned mode, data not followed by CRLF, 17 hex digits, bytes after the final CRLF, a bare `\n` line ending: `InvalidRequest("The aws-chunked body is malformed.")`
     - 5000 `1`s without CRLF fail once 4096 bytes are buffered, before the inner stream ends. The inner stream yields 5000 one-byte buffers and then would block forever (a `Promise` never completed), so the test only passes if the decoder stops at the limit.
  6. `cancel()` cancels the inner stream.

- [ ] **Step 2: Run the tests and check they fail**

  Run: `sbt "core/testOnly *AwsChunkedStreamSuite *SigV4Suite"`
  Expected: compile failure, because `AwsChunkedStream`, `ChunkSigning`, `chunkStringToSign` and `trailerStringToSign` are not defined.

- [ ] **Step 3: Implement** the two `SigV4` functions, then `AwsChunkedStream` as a state machine:
  - States: `Header`, `Data(remaining)`, `DataCrlf`, `Trailer`, `Done`, `Failed`.
  - It keeps the current inner buffer (or its remainder), a 4096-byte line accumulator, a SHA-256 `MessageDigest` for the current chunk, `prev`, and the decoded total.
  - `read()` loops on the current buffer and calls `inner.read()` (with `flatMap`) only when that buffer is empty. It returns as soon as it has a data slice, or `None` at `Done`.
  - State is `@volatile`, for the same reason as `DigestStream`.

- [ ] **Step 4: Run the tests and check they pass**

  Run: `sbt core/test`
  Expected: PASS, all core suites green, no warnings.

- [ ] **Step 5: Commit**

  ```bash
  git add core/src/main/scala/io/github/aspen_ddp/asyncs3/auth core/src/test/scala/io/github/aspen_ddp/asyncs3/auth
  git commit -m "Decode aws-chunked bodies, verifying chunk and trailer signatures"
  ```

---

### Task 3: Streaming payloads in the authenticator and the handler

**Files:**
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/auth/SigV4Authenticator.scala`, `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Handler.scala`
- Modify: `core/src/test/scala/io/github/aspen_ddp/asyncs3/auth/TestSigner.scala` (an aws-chunked encoder), `SigV4AuthenticatorSuite.scala`, `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/S3HandlerSuite.scala`, `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/NettyS3Suite.scala`
- Modify: `CLAUDE.md`, `Backlog.txt`

**Interfaces:**
- Consumes: Task 1 (`RequestBody.prepare`, `DigestStream.digests`, `TrailingChecksum`, `BodyDigests`, `ChecksumAlgorithm.fromHeader`) and Task 2 (`AwsChunkedStream`, `ChunkSigning`).
- Produces:
  - `final case class Authenticated(accessKeyId: String, body: ByteStream, decodedLength: Option[Long] = None, trailing: Option[TrailingChecksum] = None)`
  - `final case class RequestContext(requestId: String, accessKeyId: String, contentLength: Option[Long], digests: Future[BodyDigests])`:
    - `contentLength` is `decodedLength` for an aws-chunked body, otherwise the `Content-Length` header (`None` when absent).
    - `digests` completes only if the body is read to its end.
  - `S3Handler.handle` runs: authenticate, `RequestBody.prepare(request.headers, auth.body, auth.trailing)`, route with `body = digestStream`, then `dispatch(s3Request, RequestContext(...))`.
  - In `SigV4Authenticator.check`, right after `payload`, a new step runs when the payload is `STREAMING-AWS4-HMAC-SHA256-PAYLOAD[-TRAILER]` or `STREAMING-UNSIGNED-PAYLOAD-TRAILER`. It runs before the key lookup:
    1. `x-amz-decoded-content-length` absent: `MissingContentLength()`. Not a non-negative decimal `Long`: `InvalidArgument("x-amz-decoded-content-length must be a non-negative integer", Some("x-amz-decoded-content-length" -> v))`.
    2. `-TRAILER` payload: `x-amz-trailer` must be exactly one of the five checksum header names (case-insensitive, trimmed). Otherwise `InvalidRequest("x-amz-trailer must name one of x-amz-checksum-crc32, x-amz-checksum-crc32c, x-amz-checksum-crc64nvme, x-amz-checksum-sha1, x-amz-checksum-sha256")`.
    3. Any other payload carrying `x-amz-trailer`: `InvalidRequest("x-amz-trailer is only allowed with a STREAMING-*-TRAILER x-amz-content-sha256")`.
  - In `verify`, after the signature check:
    - signed streaming: `AwsChunkedStream(body, Some(ChunkSigning(akid, key, amzDate, scope, signature, creq)), trailer, len)`
    - unsigned trailer: `AwsChunkedStream(body, None, trailer, len)`
    - In both cases `Authenticated` carries `Some(len)` and `trailing = trailer.map(TrailingChecksum(_, () => stream.trailerValue))`.
    - ECDSA streaming payloads stay `NotImplemented`.

- [ ] **Step 1: Write the failing tests**
  - `TestSigner.awsChunked(data: Seq[Array[Byte]], signing: Option[ChunkSigning], trailer: Option[(String, String)]): Array[Byte]` encodes a body. It uses `SigV4.chunkStringToSign`/`trailerStringToSign` and is checked against Task 2's AWS-example bytes in one test, so the encoder itself is pinned. `TestSigner.sign` returns the seed signature and signing key the encoder needs (add a variant if needed).
  - `SigV4AuthenticatorSuite`, one test each:
    - A signed `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` request authenticates. Its body reads back as the decoded data, and `decodedLength` is `Some(n)`.
    - The `-TRAILER` and `STREAMING-UNSIGNED-PAYLOAD-TRAILER` variants authenticate, and `trailing.value()` gives the trailer after the body has been read.
    - A missing `x-amz-decoded-content-length` gives `MissingContentLength`, and `abc` gives `InvalidArgument`. In both cases the provider is never called, which the existing `CountingProvider` helper checks.
    - `x-amz-trailer` missing, or naming `x-amz-checksum-md5`, on a trailer payload gives `InvalidRequest`. `x-amz-trailer` with `UNSIGNED-PAYLOAD` gives `InvalidRequest`.
    - `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD` still gives `NotImplemented`.
    - The L3 test that expected `NotImplemented` for `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` is replaced by the first test above.
  - `S3HandlerSuite`, with a handler whose `dispatch` reads the body and answers with `md5Hex`, `checksumBase64` and `contentLength`:
    - a plain signed PUT with `x-amz-checksum-crc32: y/Q5Jg==` and body `123456789` answers with the MD5 and checksum
    - the same with `x-amz-checksum-crc32: AAAAAA==` gives 400 `BadDigest`
    - an unsigned-trailer aws-chunked PUT with a correct `x-amz-checksum-crc64nvme` trailer answers with `contentLength` = the decoded length
    - the same with a wrong trailer gives 400 `BadDigest`
    - a bad `Content-MD5` gives 400 `InvalidDigest`
  - `NettyS3Suite` (over a real socket):
    - A signed aws-chunked PUT of 200000 bytes (64 KiB chunks plus a CRC32C trailer) is sent in several TCP writes that split chunk headers. It answers with the right MD5 and CRC32C.
    - The same body with one data byte flipped gives 403 `SignatureDoesNotMatch`.

- [ ] **Step 2: Run the tests and check they fail**

  Run: `sbt test`
  Expected: compile failure, because `RequestContext` has no `digests` and `Authenticated` has no `decodedLength`.

- [ ] **Step 3: Implement** the authenticator and handler changes. Then update the docs:
  - `CLAUDE.md`:
    - Add the `asyncs3.body` package to the module table.
    - In "S3 protocol behavior", replace "`STREAMING-*` → `NotImplemented` until L4" with the aws-chunked rules: the streaming header checks, the error mapping and the tolerances (from this plan's Decisions).
    - Add a "Body digests" bullet covering `RequestBody.prepare`, `DigestStream`, and `RequestContext.contentLength`/`digests`.
    - Update the `S3Handler.handle` bullet.
  - `Backlog.txt`:
    - Remove the "Follow-ups from L3" item.
    - Add "Follow-ups from L4":
      - L6: the stored `Content-Encoding` drops `aws-chunked` (S3 stores none when it was the only coding).
      - L6/L9: PUT handlers read the body to its end before committing, take MD5 and the checksum from `context.digests`, and return the checksum as an `x-amz-checksum-*` response header.
      - S3's 8 KiB minimum chunk size (`InvalidChunkSizeError`) is not enforced.

- [ ] **Step 4: Run the tests and check they pass**

  Run: `sbt test`
  Expected: PASS, all core and netty suites green, no warnings.

- [ ] **Step 5: Commit**

  ```bash
  git add -A core netty CLAUDE.md Backlog.txt
  git commit -m "Accept aws-chunked streaming payloads and verify body checksums in S3Handler"
  ```
