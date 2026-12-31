# async-s3-server

A Scala 3 library implementing the S3 protocol, so that S3 clients (SDKs, rclone, restic, backup tools, data lake
engines) can use any storage. It is independent of the storage backend and of the HTTP server that carries its traffic.
`amoebas3` implements the storage interface on Aspen and ships the runnable server; other Scala projects can use the
library to put S3 in front of their own storage. Design spec: `../amoebas3/docs/superpowers/specs/2026-12-16-s3-server-design.md`.
A local Ceph clone at `../ceph` is a reference for S3 behaviour.

## Modules

| Module  | Package                             | Purpose                                                            |
|---------|-------------------------------------|--------------------------------------------------------------------|
| `core`  | `io.github.aspen_ddp.asyncs3.http`  | Server-agnostic HTTP types (`ByteStream`, `HttpRequest`, ...)      |
| `core`  | `io.github.aspen_ddp.asyncs3.xml`   | Minimal XML writer (`XmlWriter`) and StAX-based reader (`XmlReader`, DTDs refused, optional element budget; attribute values dropped but `xsi:type`, `XmlElement.hasAttributes` says whether there were any) |
| `core`  | `io.github.aspen_ddp.asyncs3.json`  | Strict JSON reader (`JsonReader`): a name given twice is an error, at most 32 levels deep |
| `core`  | `io.github.aspen_ddp.asyncs3.s3`    | S3 protocol: `S3Error`, `Router`, `S3Handler`, `PlainRequest`, `BaseDomains`, `Authorization`, `S3Action`, `AclOperations`, `AclHeaders`, `BucketOperations`, `BucketName`, `ObjectOperations`, `CopyOperation`, `TaggingOperations` (the three calls), `TagDocument` (their XML), `TagHeader` (`x-amz-tagging`), `AttributesOperation` (GetObjectAttributes), `ListOperations`, `DeleteObjectsOperation`, `MultipartOperations`, `RangeRequest`, `Preconditions`, `DeleteConditions`, `ObjectHeaders`, `CorsOperations` (the three calls), `CorsDocument` (their XML), `CorsMatching` (which rule, which headers), `CorsResponses` (preflights, and the headers on other responses), `LifecycleOperations` (the three calls), `LifecycleDocument` (their XML), `VersioningOperations`, `ObjectLockOperations` (the six calls), `ObjectLockConfigurationDocument`, `RetentionDocument` and `LegalHoldDocument` (their XML), `LockDates`, `ObjectLockHeaders`, `PolicyOperations`, `PolicyDocument` (a policy's JSON to its rules), `PublicAccessBlockOperations`, `PublicAccessBlockDocument`, `OwnershipOperations` (the three calls), `OwnershipDocument` (its XML), `JudgedRead` (a read's access: by the object's ACL, the further rights it needs, and what a missing key is answered), `CopySourceRead` (the same of a copy's source, with the right to its tags and the size limit), `RequestRules` (the rules of put, copy and delete, over values), `SeenAccess` (the access an operation answers from), `SmallBody` (a request's small document) |
| `core`  | `io.github.aspen_ddp.asyncs3.auth`  | SigV4 (`SigV4`, `SigV4Authenticator`), `Requester` (an `AccountId`, or `Anonymous`), `Credentials` and `CredentialProvider`, aws-chunked (`AwsChunkedStream`) |
| `core`  | `io.github.aspen_ddp.asyncs3.body`  | Checksums (`ChecksumAlgorithm`), `DigestStream`, `RequestBody`     |
| `core`  | `io.github.aspen_ddp.asyncs3.storage` | Storage SPI (`StorageBackend` and its request/result types, `BucketAccess`, `Permission`, `Authorize`, `CorsConfiguration`, `CorsRule`, `BucketPolicy`, `PublicRules`, `KeyPattern`, `PublicAccessBlock`, `CannedAcl`, `ObjectOwnership`, `ObjectAcl`, `ObjectTags`, `BucketVersioning`, `ListedVersion`, `ObjectLock`, `ObjectLockConfiguration` and `ObjectLockRules`, which judges what is protected and what may change, `LifecycleConfiguration` and its rules, which judges what expires and what is aborted), `Listing`, `InMemoryBackend` (its objects in `InMemoryVersions`) |
| `netty` | `io.github.aspen_ddp.asyncs3.netty` | Netty adapter serving `core` handlers; `StandaloneServer` (in-memory server main for external clients); depends on `core` |
| `testkit` | `io.github.aspen_ddp.asyncs3.testkit` | `StorageBackendConformance`, the suite every backend runs against itself, mixing the area traits `BucketConformance`, `ObjectConformance`, `ListingConformance`, `MultipartConformance`, `CopyConformance`, `PartCopyConformance`, `AccessConformance`, `CorsConformance`, `PublicAccessConformance`, `AclConformance`, `TagConformance`, `AttributesConformance`, `LifecycleConformance`, `VersioningConformance`, `ObjectLockConformance` over `ConformanceSupport` (ScalaTest in compile scope; published for amoebas3) |

`core` must stay free of HTTP-server dependencies; anything that touches Netty belongs in `netty`.

## Global constraints

- Organization `io.github.aspen-ddp`, version `0.1-SNAPSHOT`, Scala `3.7.3`, `scalacOptions ++= Seq("-feature", "-deprecation")`
- Asynchrony uses Scala `Future`s with `given ExecutionContext`; no Java interface is required
- `core` has no library dependencies besides ScalaTest (test scope) and none on any HTTP server
- Every API that runs callbacks takes a `given ExecutionContext`
- No adapter ever buffers a whole body in memory; bodies flow as `ByteStream`s
- `ByteStream.read()` and `cancel()` must not block: the Netty adapter calls them on the network event loop. A stream that has to wait returns a `Future` instead
- Scala 3 quiet syntax: indentation-based, `if/then/else` indented, `test("..."):` style in ScalaTest

## S3 protocol behavior

- Addressing: path-style, and virtual-hosted below `S3Config.baseDomains` (none by default; each as
  `BaseDomains.validate` wants it: lowercased labels of letters, digits and inner hyphens, one being enough, no scheme,
  port or path, and a last label that is not all digits; upper case is allowed, and `S3Config` throws
  `IllegalArgumentException` for any other). `BaseDomains.bucketOf` reads the `Host` header without its
  port and one final dot, in lowercase: below a base domain (`<bucket>.<domain>`, the longest domain winning) the bucket
  is all that precedes it, dots included; a host that is itself a base domain (which wins over being below another), any
  other host, no `Host` or several are path-style. `PlainRequest.of` then puts `/<bucket>` in front of the raw path as
  sent (`GET /` lists the bucket, `PUT /` creates it; an empty path is the bucket too); a bucket with a character other
  than letters, digits, `.`, `-` and `_` is `InvalidURI`, and so is any other path that does not start with `/` (`%2Fk`
  is signed as `/k` is, but would be another key)
- `Router.route` splits the raw path at its first `/` after the leading one (bucket,
  then key) before percent-decoding each part once: `/b/a%2Fb` is key `a/b`, `/b//k` is key `/k`, `+` stays `+`.
  `rawPath`/`rawQuery` are byte strings (one char per byte), so unescaped UTF-8 decodes like its escaped form.
  In the query, `+` decodes to a space (as rgw does); a parameter without `=` has value `""`. Bad escapes, invalid
  UTF-8 or an empty bucket → `InvalidURI`; a key over 1024 UTF-8 bytes → `KeyTooLongError`
- `OPTIONS` is a CORS preflight and never routed (below). Methods other than `GET HEAD PUT POST DELETE`, or anything but
  `GET` on `/` → `MethodNotAllowed` (with `Method` and `ResourceType`). Known subresources not served
  (a bucket's `?tagging`, `?website`, `?logging`, ...; one that is served, with a method it is not served for, as
  `DELETE` of `?versioning`), POST uploads → `NotImplemented` (501). `PUT` with `uploadId` is always `UploadPart`, or
  `UploadPartCopy` with `x-amz-copy-source` (even without `partNumber`); any other `PUT` of an object with
  `x-amz-copy-source` is `CopyObject`. Other query parameters (`x-id`, `response-*`, `versionId`) do not affect routing
- `GET`, `PUT` and `DELETE` of a bucket's `?cors` are GetBucketCors, PutBucketCors and DeleteBucketCors, routed before
  the other PUTs and DELETEs, so that none of them creates or deletes the bucket. So are those of `?policy`
  (Get/Put/DeleteBucketPolicy) and `?publicAccessBlock` (Get/Put/DeletePublicAccessBlock), and `GET` of `?policyStatus`
  (GetBucketPolicyStatus), of `?lifecycle` (Get/PutBucketLifecycleConfiguration, DeleteBucketLifecycle), of
  `?versioning` (`GET` and `PUT`: Get/PutBucketVersioning), `GET` of `?versions` (ListObjectVersions), and `GET` and
  `PUT` of `?object-lock` (Get/PutObjectLockConfiguration). One subresource is served at a time, of a bucket or an
  object
- Of an object, `GET` and `PUT` of `?acl` are Get/PutObjectAcl; `GET`, `PUT` and `DELETE` of `?tagging`
  Get/Put/DeleteObjectTagging; `GET` of `?attributes` GetObjectAttributes; `GET` and `PUT` of `?retention` and of
  `?legal-hold` Get/PutObjectRetention and Get/PutObjectLegalHold. They are routed before the other methods, so
  that no such request writes or deletes the object; every other method on them is `NotImplemented`, as are two of them
  in one query (`?acl&tagging`)
- `PlainRequest.of` (after authentication, before routing) makes the plain form the router, `RequestBody` and the
  operations read: path-style (above) and, for a presigned request, with the query's `x-amz-*` parameters as headers
  (below). `S3Request.http` is that form; `S3Request.received` is the request as sent, whose body must not be read
- `S3Error` is a sealed hierarchy of S3's exact codes, statuses and extra fields (sizes, keys, ...), with no stack
  trace; `ErrorResponse` renders `<Error>` with Code, Message, the error's extra fields, Resource (the raw path as sent,
  never the query, which holds a presigned URL's signature), RequestId and HostId (= `x-amz-id-2`). Error documents
  always parse: characters XML 1.0 forbids become U+FFFD in Message, and an extra field or Resource holding one is left
  out (listings will escape them as `&#xH;`, as S3 does). Errors to `HEAD` keep the status but have no body; an error's
  `responseHeaders` are sent with it, and
  `NotModified` (`304`, for L6's conditional GET/HEAD) has `ETag` and `Last-Modified` and neither body nor
  `Content-Type`
- Authentication (`SigV4Authenticator`, before anything else but for `OPTIONS`, on the request as sent): SigV4 in the
  `Authorization` header or a presigned URL's query (below), service `s3`, the handler's region. Neither → unsigned,
  not authenticated (below) (SigV2 query → `InvalidRequest`, saying to sign with SigV4, in boto3
  `Config(signature_version='s3v4')`); `Authorization` together with presigned or SigV2 query parameters →
  `InvalidArgument` ("Only one auth mechanism allowed", `ArgumentName`
  `Authorization`). For the header: another algorithm (SigV2, SigV4a) → `InvalidRequest`; bad components, credential
  scope, wrong region (with `<Region>`, for SDK redirects), service, terminal or credential date →
  `AuthorizationHeaderMalformed`; no valid `x-amz-date`/`Date` → `AccessDenied`; more than 15 min off →
  `RequestTimeTooSkewed`; `x-amz-content-sha256` missing → `InvalidRequest`, not a hash, `UNSIGNED-PAYLOAD` or a
  `STREAMING-*` value → `InvalidArgument`; the aws-chunked headers (below); `host` or an `x-amz-*` header (but `x-amz-content-sha256`) unsigned →
  `AccessDenied` with `HeadersNotSigned`; then the key lookup (`InvalidAccessKeyId`; it also gives the key's account)
  and the
  constant-time signature check (`SignatureDoesNotMatch` with AWS's diagnostic fields). Every check before the key
  lookup runs
  without asking the `CredentialProvider`; only the lookup, the signature check and the choice of body decoder
  (below) come after it
- Presigned URLs: a request is presigned if its query has `X-Amz-Algorithm`, `X-Amz-Credential` or `X-Amz-Signature`
  (a query that does not decode, a bad escape or not UTF-8, is not read, so without `Authorization` it is
  `AccessDenied`). In order: the six `X-Amz-Algorithm`, `-Credential`, `-Date`, `-Expires`, `-SignedHeaders`,
  `-Signature` (as spelled) each once and not empty, the algorithm `AWS4-HMAC-SHA256`, the credential (five parts,
  region with `<Region>`, service, terminal), the date and its day the credential's, `X-Amz-Expires` an integer of at
  most 604800 → `AuthorizationQueryParametersError`; signed over 15 min ahead → `AccessDenied` "Request is not valid
  yet"; expired (`now >= date + expires`, or expires zero or less; no skew allowed) → `AccessDenied` "Request has
  expired" with `X-Amz-Expires`, `Expires`, `ServerTime`; the payload hash; an `x-amz-trailer` header →
  `InvalidRequest`; an empty name in `X-Amz-SignedHeaders` → `AuthorizationQueryParametersError`; `host` and
  `x-amz-*` headers signed (as above, else `HeadersNotSigned`); then key and signature. The canonical query is the
  whole query but `X-Amz-Signature`. Expiry is checked once, on arrival. The payload hash is the query's
  `x-amz-content-sha256` (name in any case), else the header if signed, else `UNSIGNED-PAYLOAD`; a `STREAMING-*` value
  in the query or the header, signed or not → `InvalidRequest`; any other value that is neither a hash nor
  `UNSIGNED-PAYLOAD` → `InvalidArgument`, except that an unsigned header's is ignored
- A presigned request's `x-amz-*` query parameters (names in any case) become headers once the signature has verified
  (`PlainRequest.withQueryHeaders`), decoded once to byte strings (`+` a space). Not the six, `x-amz-content-sha256`,
  `x-amz-security-token`, `x-amz-checksum-*` or `x-amz-sdk-checksum-algorithm`, which are ignored (AWS ignores them
  there; the JavaScript SDK signs an empty body's CRC32 into every PUT URL). A name that is no header name, or a value
  with a control character other than tab → `InvalidArgument`; `x-amz-trailer` → `InvalidRequest`; a name given
  different values, in the query or as a header → `InvalidRequest` (equal ones count once). A request signed in
  `Authorization` has no such translation
- Canonical request: the path and each query name/value are decoded once and re-encoded (as rgw: `~`/`%7E`,
  `%2F`/`/` sign alike; `+` in the query is a space); header values trimmed, inner whitespace collapsed, repeats
  joined by `,`. Header values, like `rawPath`/`rawQuery`, are byte strings, and the canonical request is hashed
  as ISO-8859-1 bytes, i.e. exactly the bytes the client signed
- Payload: a signed SHA-256 is checked as the body streams (`PayloadSha256Stream`): a mismatch fails the read at
  end of stream with `XAmzContentSHA256Mismatch`, so a handler must read to the end before committing.
  `UNSIGNED-PAYLOAD` passes the body through. `STREAMING-AWS4-ECDSA-*` (SigV4a) → `NotImplemented`
- aws-chunked (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD[-TRAILER]`, `STREAMING-UNSIGNED-PAYLOAD-TRAILER`):
  `x-amz-decoded-content-length` missing → `MissingContentLength`, not a non-negative integer → `InvalidArgument`;
  a `-TRAILER` payload needs `x-amz-trailer` naming one `x-amz-checksum-*` header, any other payload must not send
  it (`InvalidRequest`). `AwsChunkedStream` decodes the body without copying, checks each chunk's signature
  (chained from the seed) before returning the slice with its last byte, then the final chunk's and the trailer's.
  Errors: EOF too early → `IncompleteBody`; sizes not adding up to the decoded length → `IncompleteBody` (at the
  chunk header); bad framing, a line over 4096 bytes, a bare LF or bytes after the end → `InvalidRequest`; a bad,
  missing, repeated or undeclared trailer line, or more than 16 → `MalformedTrailerError`; a bad signature →
  `SignatureDoesNotMatch` (the chunk's or trailer's string to sign). Tolerated: a missing final empty line,
  trailer names in any case, spaces around trailer values. The trailer signature verifies over AWS's canonical
  form (lowercase name, trimmed value) or the lines exactly as sent (as rgw signs them), hashed as ISO-8859-1
  bytes. A signed data chunk under 8 KiB followed by another data chunk → `InvalidChunkSizeError` (403, with
  `Chunk` and `BadChunkSize`; status from memory of AWS's answer, code and message from client reports; rgw does
  not check); unsigned chunks have no minimum. In `AwsChunkedStream` and `DigestStream`, `cancel()` wins
  over a pending inner read, and any exception (even a synchronous throw from the inner `read()`) fails that read
  and every later one
- Body digests (`RequestBody.prepare`, after authentication and routing): `Content-MD5` not canonical Base64 of
  16 bytes (unused bits must be zero) → `InvalidDigest`; more than one `x-amz-checksum-*` (header or trailer) →
  `InvalidRequest`; an invalid header value → `BadDigest` (as rgw; AWS does not document it);
  `x-amz-sdk-checksum-algorithm` unknown, or without a matching checksum header or trailer → `InvalidRequest`.
  `DigestStream` computes MD5, the length and the checksum (CRC32, CRC32C, CRC64NVME, SHA1, SHA256, SHA512, MD5, XXHASH64, XXHASH3,
  XXHASH128; the xxHash ones in `body/XxHash.scala`, no dependency; CRC64NVME sliced by 8, about 1.7 GiB/s, MD5
  about 1 GiB/s) as the body
  streams and checks them at its end: a mismatch or an invalid trailer value → `BadDigest`.
  For CompleteMultipartUpload (`bodyChecksumHeaders = false`) the `x-amz-checksum-*` header is the object's
  checksum: it and `x-amz-sdk-checksum-algorithm` are not applied to the body (`Content-MD5` and a trailer are)
- `S3Handler.handle`: an `OPTIONS` goes to `CorsResponses.preflight`; any other request, its response decorated by
  `CorsResponses.decorate`, is authenticated unless it is unsigned, then `PlainRequest.of`, route,
  `RequestBody.prepare`, then `dispatch(request, RequestContext(requestId, accessKeyId, requester, contentLength,
  digests))` (overridable; a synchronous throw counts as a failure). `contentLength` is
  `x-amz-decoded-content-length` for aws-chunked, else `Content-Length`; `digests` completes once the body is read
  to its end, so an operation reads the body fully before committing and takes MD5 and the checksum from there. `S3Error`
  failures are rendered as themselves, and any failed request's body is cancelled (whoever refused it); any other failure is logged to `System.err` and becomes `InternalError`
  without leaking its message. Every response carries `x-amz-request-id` (16 hex chars), `x-amz-id-2` and `Date`
  (`EEE, dd MMM yyyy HH:mm:ss 'GMT'`; SDKs correct clock skew from it)
- Identity: an `AccountId` (32 bytes, as text 64 lowercase hex digits, S3's canonical user id form) owns every
  bucket, object and upload; its text is what answers show as `ID` and as `DisplayName`. `CredentialProvider.lookup`
  answers `Credentials(accessKeyId, secretAccessKey, account)`. `RequestContext.requester` is that account, or
  `Anonymous`, with no key, for an unsigned request; `RequestContext.account`, for what only an account can do, throws
  `AccessDenied` for `Anonymous`. There are no users inside accounts
- Unsigned requests (`SigV4Authenticator.isUnsigned`: no `Authorization` header, not even an empty one, and a query that
  is neither presigned nor SigV2's). `Authorization.Unsigned` lists the operations they may ask for: GetObject,
  HeadObject, GetObjectTagging, GetObjectAttributes, ListObjects (V1 and V2), HeadBucket and GetBucketLocation,
  served as a signed request is, if the bucket's policy or ACLs allow them (below). Every other operation, and a request
  that does not route, is `AccessDenied` with storage and body untouched: a new operation is refused until it is added
  there. `response-*` on GetObject and HeadObject → `InvalidRequest`. A private bucket is `AccessDenied`, a missing one
  `NoSuchBucket`, so bucket names can be probed without a key. A bad or incomplete signature is its error, on a public
  bucket too. An unsigned request that may be served costs the read of the bucket that checking takes
- Permissions (`Authorization`): a bucket's `BucketAccess` is its owner and its grants, each an account with `Read`,
  `Write` or both (`Write` does not include `Read`). How grants are made is the backend's business; S3 has no call for
  it here. `BucketAccess` also holds what the bucket's policy gives everyone and its ACL and Object Ownership (below).
  The owner may do everything; a grant allows, for the whole bucket (an object's writer gets no rights by it):
  - `Read`: GetObject, HeadObject, GetObjectTagging, GetObjectAttributes (which needs `s3:GetObject` and
    `s3:GetObjectAttributes`), ListObjects, ListObjectVersions (`s3:ListBucketVersions`), HeadBucket; a copy's source
  - `Write`: PutObject, CreateMultipartUpload, UploadPart, CompleteMultipartUpload, AbortMultipartUpload, ListParts,
    PutObjectTagging, DeleteObjectTagging, DeleteObject, each key of DeleteObjects; a copy's target. A PUT,
    CreateMultipartUpload or CopyObject that sends tags needs `s3:PutObjectTagging` too
  - either: ListMultipartUploads, GetBucketLocation, GetBucketVersioning, GetObjectLockConfiguration
    (`s3:GetBucketObjectLockConfiguration`)
  - of Object Lock, the same with and without a `versionId`: `s3:GetObjectRetention` and `s3:GetObjectLegalHold` are the
    owner's and `Read`'s; `s3:PutObjectRetention` and `s3:PutObjectLegalHold` (a write that names a hold, `OFF` too, and
    `PUT ?legal-hold` with `ON`) the owner's and `Write`'s; to lift a hold (`PUT ?legal-hold` with `OFF`, also if none
    is on: `S3Action.LiftObjectLegalHold`, which has the wire name of `PutObjectLegalHold`),
    `s3:BypassGovernanceRetention` and `s3:PutBucketObjectLockConfiguration` the owner's alone
  - of a request that names a version (`Authorization.ofVersion`), the action is its version counterpart:
    `s3:GetObjectVersion`, `s3:GetObjectVersionTagging` and `s3:GetObjectVersionAttributes` are the owner's and
    `Read`'s; `s3:PutObjectVersionTagging` and `s3:DeleteObjectVersionTagging` the owner's and `Write`'s;
    `s3:DeleteObjectVersion` (DeleteObject and a key of DeleteObjects with a `versionId`, `null` included),
    `s3:GetObjectVersionAcl` and `s3:PutObjectVersionAcl` the owner's alone, so a `Write` grant destroys no version that
    has an id. Neither a policy nor a bucket ACL gives any of them, nor `s3:ListBucketVersions`; a version's own ACL
    gives `s3:GetObjectVersion`
  - the owner alone: DeleteBucket, PutBucketVersioning, Get/PutBucketAcl, Get/PutObjectAcl, Get/Put/DeleteBucketCors
    (the actions `s3:GetBucketCORS` and, for Put and Delete alike, `s3:PutBucketCORS`), Get/Put/DeleteBucketPolicy,
    GetBucketPolicyStatus, Get/Put/DeletePublicAccessBlock (`s3:GetBucketPublicAccessBlock` and, for Put and Delete
    alike, `s3:PutBucketPublicAccessBlock`), Get/Put/DeleteBucketOwnershipControls (`s3:GetBucketOwnershipControls` and,
    for Put and Delete alike, `s3:PutBucketOwnershipControls`)
  - every account: CreateBucket, ListBuckets (which lists its own buckets only)
  A refusal is `403 AccessDenied` (DeleteObjects answers `200` with it per key); a missing bucket is `NoSuchBucket`
  for every account, and for the unsigned reads (above). `x-amz-expected-bucket-owner`, and
  `x-amz-source-expected-bucket-owner` for a copy's source, must be the id of the bucket's owner, else `AccessDenied`
  for everyone (CreateBucket and ListBuckets have no bucket to check).
  The check comes before anything about the bucket's content: a refused caller learns neither whether a key or upload
  exists nor whether a condition holds, and none of its body is read. Checks of the request alone (malformed or refused
  arguments and headers) may come first. CompleteMultipartUpload and DeleteObjects read their own XML body before the
  check, since the backend call needs what it says. A condition may need a second right (`Authorization.writing` and
  `deleting`), as AWS documents: `If-Match` on a write, `*` included, and an ETag to match on a delete need
  `s3:GetObject` too; `If-None-Match: *`, and `If-Match: *` on a delete, do not. A delete's size and date, of which
  AWS says nothing, need it as an ETag does. Without it the answer is `AccessDenied`, whatever the condition's outcome.
  In DeleteObjects each `Object` is judged with its own condition
- Requests from values: `RequestRules` (the limits of keys, metadata and retention dates, a copy onto itself, the
  checks `ofPut` and `ofDelete`, the governance bypass), `CopySourceRead`, `JudgedRead` (`shown`: the info as its caller
  may see it) and `BodyDigests.of` also serve callers that make a request without HTTP (amoebas3's `transact`). The
  operations judge what they read from headers by the same code, so a rule changed there changes for both.
  `RequestRules.metadata` alone is for values: it refuses what no header could carry
- A missing key (`JudgedRead`), for GetObject, HeadObject, GetObjectTagging, GetObjectAttributes and a copy's source
  (PutObjectTagging and DeleteObjectTagging tell a writer `NoSuchKey`): `NoSuchKey` only to a requester who may
  list the bucket with that key as the prefix, else `AccessDenied`, as on AWS. An owner and a `Read` grant may; someone
  who reads by the policy may if the policy lets them list that key, and a bucket's public ACL lists too. Judged on the
  access the read itself passed, and told only if that access is still held (or the object was found).
  GetObjectTagging and GetObjectAttributes first need their own right (`s3:GetObjectTagging`,
  `s3:GetObjectAttributes`), which an ACL never gives: without it the answer is `AccessDenied` whether or not the key
  exists. Of reading the object (GetObject, HeadObject, a copy's source, and GetObjectAttributes once
  `s3:GetObjectAttributes` is held), someone who may list but not read by grant or policy gets `NoSuchKey` while ACLs
  are on and not ignored, as the entry is looked up for the object's ACL, and `AccessDenied` otherwise, refused before
  it
  - A version that is missing or a delete marker (`NoSuchVersion`, `405`) is told of only to who may list the bucket's
    versions; who may not gets `AccessDenied`, and none of the marker headers. A `NoSuchKey` behind which is a marker
    loses those headers for who may list the bucket but not its versions
- Object Ownership (`OwnershipOperations`): `BucketOwnerEnforced` turns ACLs off and is a new bucket's (CreateBucket
  takes `x-amz-object-ownership`, another value or two → `InvalidArgument`); `BucketOwnerPreferred` and `ObjectWriter`
  have them on, as has a bucket whose setting was deleted. `?ownershipControls`: PUT `200`, one `Rule` with one
  `ObjectOwnership`, else `MalformedXML`; DELETE `204`, also without one; GET without one `404
  OwnershipControlsNotFoundError`. `BucketOwnerEnforced` while the bucket's ACL is not private → `400
  InvalidBucketAclWithObjectOwnership`. Turning ACLs off keeps objects' ACLs, without effect until they are on again;
  a `private` put meanwhile is stored
  - The owner shown (GetObjectAcl, listings, ListParts, ListMultipartUploads; `Authorization.shownOwner`) is the
    bucket's owner with `BucketOwnerEnforced`, and with `BucketOwnerPreferred` for a write that carried
    `bucket-owner-full-control`, else the writer. No right depends on it; an upload's `Initiator` stays who began it
- ACLs (`AclOperations`, `AclHeaders`): served are `private`, `public-read` and `authenticated-read`, and on an object
  `bucket-owner-full-control` (private, and the fact is kept, which PutObjectAcl never changes)
  - `x-amz-acl` on PutObject, CopyObject and CreateMultipartUpload sets the object's ACL (an upload's object gets it);
    without it the object is private: no overwrite or copy takes an ACL over. PUT `?acl` takes the header or a body
    of at most 64 KiB, not both (`InvalidRequest`), and changes the ACL alone. A body is the owner shown with
    `FULL_CONTROL` and at most one `READ` for the group `AllUsers` or `AuthenticatedUsers`; neither, or a body that is
    no ACL → `MalformedACLError`. GET `?acl` answers the group's grant first, then the owner's; while ACLs are off, the
    owner's alone. `IgnorePublicAcls` does not change it
  - Refused, before a write's body is read, in order: no canned ACL, or two values → `400 InvalidArgument`; lacking
    rights → `403` (a public ACL needs `s3:PutObjectAcl`, the owner's alone); ACLs off and anything but `private` (on
    an object `bucket-owner-full-control` too) → `400 AccessControlListNotSupported`; `BlockPublicAcls` and
    `public-read`, `public-read-write` or `authenticated-read` → `403`, naming it; any other canned ACL, `x-amz-grant-*`
    or grant → `501 NotImplemented`. CreateBucket judges as a new, blocked bucket: with ACLs off any ACL but `private`
    is `InvalidBucketAclWithObjectOwnership`, else a public one `AccessDenied`; no bucket is public from its creation
  - While ACLs are on and `IgnorePublicAcls` off, `public-read` gives everyone, `authenticated-read` every account: on a
    bucket ListObjects, V2 and HeadBucket (not its objects, nor its uploads); on an object GetObject, HeadObject and a
    copy's source. `If-Match` and a delete's ETag condition still need `s3:GetObject` by grant, policy or ownership.
    `RestrictPublicBuckets` suspends policies only; `BlockPublicAcls` leaves ACLs already there in force.
    GetBucketPolicyStatus is public for a public bucket ACL with ACLs on too
- A read's access (`JudgedRead`): `Authorization.reading` answers allowed, refused, or the object's ACL decides. Only
  `JudgedRead` passes the third to the backend, and judges the info it is shown before conditions, ranges and part
  numbers; an answer whose info was not judged is refused. Every other operation counts it as refused. The ACL gives
  `s3:GetObject` alone: an object public by its ACL only shows neither its tags nor its attributes to the public
- Versioning (`VersioningOperations`, `ListOperations.listObjectVersions`):
  - PUT `?versioning` (owner): a `VersioningConfiguration`, at most 64 KiB, with `Status` `Enabled` or `Suspended`;
    `MfaDelete` `Disabled` is taken, `Enabled` is `NotImplemented`; no `Status` → `400
    IllegalVersioningConfigurationException`, anything else in it `MalformedXML`; the bucket is checked before the body is
    read. `200`. GET `?versioning`: the `Status`, or an empty document if never set
  - `?versions`: `ListVersionsResult` of `Version` and `DeleteMarker` elements in one order, by key and then newest
    first, `IsLatest`, `CommonPrefixes`, paging by `key-marker` and `version-id-marker` (without `key-marker`:
    `InvalidArgument`), `NextKeyMarker` and `NextVersionIdMarker`, `encoding-type` as ListObjects. A bucket never
    versioned lists its objects with the id `null`
  - `versionId` (and `?versionId=` of `x-amz-copy-source`) is passed to the backend as sent, the empty one included,
    which judges it: not an id → `400 InvalidArgument`. No such version: a read, tags or ACL → `404 NoSuchVersion`,
    DELETE → `204`. GET or HEAD of a marker by its id → `405 MethodNotAllowed` with `x-amz-delete-marker: true` and
    `Last-Modified`; without an id, over a current marker → `404 NoSuchKey` with `x-amz-delete-marker: true` and
    `x-amz-version-id`. Tags, ACL or attributes of a marker → `405`, without an id `NoSuchKey`. A marker as a copy's
    source → `InvalidRequest` by its id (the backend fails `DeleteMarkerRead`), without one `NoSuchKey`. In
    DeleteObjects an empty `VersionId` is none
  - `x-amz-version-id` on what reads or writes a version in a bucket whose versioning was set; a PUT, copy or Complete
    that makes the null version sends none. DELETE answers the id of the marker it made or of the version it removed,
    with `x-amz-delete-marker: true` if that is a marker. A copy also sends `x-amz-copy-source-version-id`;
    UploadPartCopy does too, but not once its keep-alive answer has begun
  - A DELETE's conditions apply to the version it names, or to the current one. Without a `versionId`, over a current
    delete marker every condition, `If-Match: *` too, is `412`; over a key with no version it succeeds and writes no
    marker. A marker named by its id is removed whatever the condition. A copy onto itself without `REPLACE` is allowed
    with a `versionId`: it restores that version
- Object Lock (`ObjectLockOperations`, `ObjectLockHeaders`, `storage.ObjectLockRules`):
  - A version is protected while its hold is `ON`, or until its retention's date, by `COMPLIANCE` from everyone, by
    `GOVERNANCE` from who does not bypass it. A delete marker never is. `x-amz-bypass-governance-retention: true` from
    one without the right counts as not sent
  - CreateBucket's `x-amz-bucket-object-lock-enabled`: `true` or `false` in any case, anything else, or two values →
    `InvalidArgument`. PUT `?object-lock` (owner; the bucket is checked before the body is read; at most 64 KiB): turns
    it on, and replaces the default. `ObjectLockEnabled` must be `Enabled`; at most one `Rule` with a
    `DefaultRetention` of a `Mode` and either `Days` or `Years`, else `MalformedXML`; below 1, over 36,500 days or 100
    years → `400 InvalidRetentionPeriod`; versioning not `Enabled` → `409 InvalidBucketState`, as is `Suspended` in PUT
    `?versioning` once it is on. GET: `404 ObjectLockConfigurationNotFoundError` without it.
    `x-amz-bucket-object-lock-token` is ignored
  - `x-amz-object-lock-mode`, `-retain-until-date` and `-legal-hold` on PutObject, CopyObject and CreateMultipartUpload:
    a mode without a date or the reverse, a bad or doubled value, a date not after now → `InvalidArgument`, before the
    body is read. No `Content-MD5` is demanded, as AWS does. An upload's retention is kept though its date passes
    before the Complete; without one the default counts from the Complete. GET and HEAD show the three, each only to who
    has the right to see it (`JudgedRead.visible`)
  - `?retention` and `?legal-hold`: markers and missing versions as for `?tagging`; what the version never had → `404
    NoSuchObjectLockConfiguration`; a bad document, an empty `Retention` too, → `MalformedXML`. The object is read
    first, then the body, then the change is made, checked again. A date not after now → `InvalidArgument`; a
    retention in force made shorter, or of another mode, → `AccessDenied`, unless it is governance and bypassed. To
    the same mode with the same or a later date it always changes
  - Any of these on an object, or a lock asked for by a write, in a bucket without Object Lock → `400 InvalidRequest`,
    after the rights (`Authorization.takesLocks`, on `BucketAccess.objectLock`)
  - A delete that names a protected version → `403 AccessDenied` (`ObjectLockRules.refusal`), after its condition, so a
    false one is `412`
- Storage SPI (`storage.StorageBackend`): S3-shaped operations, each taking a request case class, so later phases
  add defaulted fields without breaking backends, but `authorize`, which every request naming a bucket (CreateBucket
  apart) must carry, with no default: a backend calls it on the access (owner, grants, public rules, ACL, ownership and
  block) of the bucket incarnation acted on, as just read, before anything else is read, revealed or changed, and before
  the body is read; its `Left` fails the call, cancelling the body. A write never lands in a bucket it was not checked
  against (a retry or commit that finds another incarnation checks that one, or fails `NoSuchBucket`), a call that
  cannot tell whether an earlier attempt of its own committed never fails `AccessDenied`, and an access change that
  completed before a call began is seen by it. A copy has `authorizeSource` too, both called before the source is read;
  DeleteObjects' is per key. A read's pass may leave it to the object's ACL: `select`, or a copy's `selectSource`, must
  be shown the info, again after any later call of that `authorize`.
  Phase 1
  backends refuse a later-phase field that is set with `NotImplemented`; `copyObject` has a default that refuses it, so
  backends need not implement it. A backend that keeps no versions must refuse every `versionId`, in DeleteObjects by
  failing the whole call before anything is deleted: the core passes each on as sent. One that keeps no locks must
  refuse what asks for one, `CreateBucketRequest.objectLock` or the `lock` of a write, or it is lost silently; one that
  does gives each version `ObjectLockRules.onWrite`, judges a delete with `protects` as it removes the version, with
  `bypassGovernance` asked of the access that `authorize` passed, takes what it cannot read of a lock as protecting, and
  calls `takesRetention`, `takesConfiguration` and `takesVersioning` at every attempt, on what that attempt changes.
  `getObjectLockConfiguration` answers `None` by default, `putObjectLockConfiguration`, `putObjectRetention` and
  `putObjectLegalHold` `NotImplemented`. `getBucketVersioning` (`None`: never
  set), `putBucketVersioning` and `listObjectVersions` have defaults as lifecycle's (get answers `None`, the others
  `NotImplemented`); `putObjectAcl` and `putObjectTags` answer the id of the version changed, `None` in a bucket whose
  versioning was never set. `getBucketCors` (`Option[CorsConfiguration]`), `putBucketCors` (replaces all rules)
  and `deleteBucketCors` (succeeds without rules) keep a bucket's CORS rules, which go with the bucket; a put or delete
  that completed is seen by every call that begins later. Their defaults: get checks through `headBucket` and answers
  `None`, the others are `NotImplemented`. The handler also calls `getBucketCors` with `Authorize.Always`, for
  preflights and responses, and only to match: the lookup never shows the rules. A backend bounds its reads: the handler
  sets no timer. `getBucketPolicy`, `putBucketPolicy` (`BucketPolicy`: the text, kept byte for byte, and the rules the
  core read in it), `deleteBucketPolicy`, `getPublicAccessBlock`, `putPublicAccessBlock` and `deletePublicAccessBlock`
  have the like contract and defaults. The access passed to `authorize` holds the policy's rules and the block, both as
  one read found them. `putBucketPolicy` calls `Authorization.takesPolicy` on the access its write replaces, at every
  attempt, so that no policy lands in a bucket whose block refuses it by then. So do `putBucketOwnership`
  (`takesOwnership`) and `putBucketAcl` (`takesAcl`); with `getBucketOwnership`, `deleteBucketOwnership` and
  `putObjectAcl` their defaults are as above (get answers `None`, the others `NotImplemented`). PutObject, CopyObject
  and CreateMultipartUpload carry the object's `ObjectAcl`, which `ObjectInfo` and `UploadInfo` give back. They carry
  its `ObjectTags` likewise (CopyObject's are optional: none means the source's), and `ObjectInfo` and `UploadInfo` give
  those back too. A backend that does not keep tags must refuse a request that carries any (`NotImplemented`): the core
  cannot tell, and they would be lost silently. `putObjectTags` (an empty set removes them) and `listObjectParts`
  (`select` as GetObject's; no parts for an object not uploaded in parts) default to `NotImplemented`. There is no call
  to read tags: they are in `headObject`'s answer.
  `createBucket` gives the bucket the request's ownership, a private ACL, no policy and `PublicAccessBlock.All`. A copy
  has the source's content, ETag, checksum, parts count and part boundaries, and `selectSource` sees the info of exactly
  what is copied. Conditional writes and deletes are part of the contract: a `precondition` (`WritePrecondition.check`,
  judged at commit) or `condition` (`DeleteCondition.check`, judged as the object is removed) is honoured, never
  ignored; PUT and Complete over no object fail `If-Match` with
  `NoSuchKey`, a delete of one succeeds, but over a current delete marker it fails every condition
  (`DeleteCondition.overDeleteMarker`); there is no empty `DeleteCondition`, no condition is `None`. Bucket
  `created` and object `lastModified` are kept to the millisecond. `InMemoryBackend` runs every operation on its `ExecutionContext`, never on the caller's thread, and
  serves read-only views of an object's immutable chunks captured under its lock (an overwrite never alters a GET
  under way). Backends own their `ExecutionContext`, may be called concurrently, are strongly
  consistent, and fail with `S3Error`s. A PUT/UploadPart backend reads the body to its end, then awaits `digests`
  (fails if the body did not verify), and only then commits (ETag = `digests.md5Hex`). GetObject's `select` sees
  the metadata from the same snapshot as the bytes and picks the range or fails; a range outside the object is
  `InvalidRange`. Listing: keys in UTF-8 byte
  order (`Listing.Utf8Order`, code points; not `String.compareTo`), `after` exclusive, and an `after` containing the
  delimiter past the prefix skips its whole group (rgw); `maxKeys` 0 is an empty, untruncated page. `Listing.page`
  implements this over a key-ordered scan from `Listing.start(prefix, after)`; `Listing.Pager` over a scan that is
  asynchronous or seeks: it is offered one key at a time and answers `Continue`, `SkipGroup(g)` (the scan may seek to
  `Listing.successorBytes(g)`) or `Done`, and `startBytes` starts a byte-ordered scan past the group of `after`.
  Multipart uploads list by key, then `uploadId` (ids should sort by creation). `storage.Multipart` holds what
  every backend shares: `complete` (part checks, ETag, checksum), `partChecksum`, `etag`; `GetObjectRequest.partNumber`
  serves one part (`InvalidPart` past the count). CompleteMultipartUpload is
  idempotent: a retry after the upload is gone returns the object those parts produced (rgw)
- Buckets (`BucketOperations`; owner = the requester's account):
  - CreateBucket checks the name (`BucketName`: 3-63 of `a-z0-9.-`, letter/digit at both ends, no `..` `.-` `-.`,
    not an IPv4 form, AWS's reserved prefixes `xn--` `sthree-` `amzn-s3-demo-` and suffixes `-s3alias` `--ol-s3`
    `.mrap` `--x-s3` `--table-s3` → `InvalidBucketName`); `x-amz-bucket-object-lock-enabled` (Object
    Lock, above); ACL headers as above. The body (at most 1 MiB, else `MalformedXML`, stream cancelled) is
    read and verified before the backend is called (a `Content-Length` over the limit is refused unread): empty, or `CreateBucketConfiguration` (namespace optional)
    whose trimmed non-empty `LocationConstraint` must be the region (`IllegalLocationConstraintException`); other
    roots, bad XML or a DTD → `MalformedXML`. Answer `200`, `Location: /<bucket>`. Re-creating your own bucket:
    `200` in `us-east-1`, changing nothing whatever ACL or ownership is asked for, but `409
    BucketAlreadyOwnedByYou` if Object Lock is asked for and the bucket has none, and in every other region always;
    another owner's → `409 BucketAlreadyExists`
  - Only CreateBucket checks names; other operations on any missing name → `NoSuchBucket`
  - DeleteBucket `204` (`BucketNotEmpty` if it holds objects, versions or delete markers; uploads in progress are
    discarded); HeadBucket `200` with `x-amz-bucket-region`; GetBucketLocation needs the bucket (empty constraint for
    `us-east-1`); the versioning calls are below
  - ListBuckets: the requester's buckets by name, `Owner` ID and DisplayName = the account id, `CreationDate`
    `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'`, `BucketRegion`; `prefix` (echoed) and `bucket-region` filter; `max-buckets` (1..10000, else `InvalidArgument`) pages with a `ContinuationToken` (the listing token format) while more remain; without it, all buckets
- Objects (`ObjectOperations`; owner = the requester's account):
  - PutObject: no `Content-Length` (and not aws-chunked) → `411 MissingContentLength`; over 5 GiB → `EntityTooLarge`
    (both refused unread, body cancelled). Stored as received (byte strings): `Content-Type`, `Content-Encoding`
    (every `aws-chunked` coding removed, the rest joined with `, `; none left → not stored), `Content-Disposition`, `Content-Language`,
    `Cache-Control`, `Expires`; `x-amz-meta-*` names lowercased without the prefix, first-appearance order, repeats
    (any case) joined with `,`, values decoded as text (`MetadataText`: RFC 2047 encoded-words decoded, other
    non-ASCII octets read as UTF-8 when valid, else ISO-8859-1); more than 2048 UTF-8 bytes of names and values →
    `MetadataTooLarge`. `NotImplemented`:
    `x-amz-server-side-encryption*`, `x-amz-website-redirect-location`,
    `If-None-Match` other than `*`, `If-Unmodified-Since`. `If-Match` (an ETag or `*`) or `If-None-Match: *` goes to
    the backend as a `precondition` (false → `412`, `If-Match` over no object → `404`); both → `InvalidRequest`.
    ACL and Object Lock headers as above; `x-amz-tagging` below. Ignored: `If-Modified-Since`, `x-amz-storage-class`.
    Answer `200` with `ETag`, `x-amz-checksum-<alg>` and `x-amz-checksum-type: FULL_OBJECT`: the checksum the body
    carried, or S3's default, a CRC64NVME the server computes (`S3Handler.defaultChecksum`, also for UploadPart;
    `BodyDigests.checksumDefaulted` marks it), stored like a sent one and so shown by checksum mode and listings
  - GetObject/HeadObject: `Last-Modified`, quoted `ETag`, `Content-Type` (default `binary/octet-stream`), the other
    stored content headers, `x-amz-meta-*` (a non-ASCII value as one RFC 2047 `=?UTF-8?B?...?=` word, as S3
    documents), `Accept-Ranges: bytes`; `response-content-type` etc. override; the
    checksum only with `x-amz-checksum-mode: ENABLED` and never on a `206`. HEAD sets its own `Content-Length`
  - Conditions (`Preconditions`, evaluated in the backend's `select`, so on the bytes' snapshot): `If-Match` false →
    `412` (Condition `If-Match`); else, without `If-Match`, `If-Unmodified-Since` false → `412`; then `If-None-Match`
    matching → `304`; else, without `If-None-Match`, `If-Modified-Since` not modified → `304`. ETag lists comma-separated,
    quoted or not, `*` any; dates in any of RFC 9110's three forms (RFC 850 two-digit years within 50 years ahead), an
    unparsable one ignored; compared at whole seconds. Before the range
  - `Range` (`RangeRequest`): one `bytes=first-[last]` or `bytes=-n`; anything else (several ranges, `last < first`,
    overflow) is ignored. `first >= size`, `-0`, or any range of an empty object → `416 InvalidRange`; `last` clipped;
    `206` with `Content-Range: bytes f-l/size` (HEAD too)
  - `x-amz-tagging-count` on GET and HEAD, of a range or part too, if the object has tags and the caller may read them
  - `versionId` as above (Versioning); `partNumber=N` on GET/HEAD
    (as UploadPart's, else `InvalidArgument`; with `Range` → `InvalidRequest`) reads one part: the conditions apply,
    then a `206` with `Content-Range` and `x-amz-mp-parts-count` for a multipart object (HEAD reads it through
    `getObject` and cancels the body), the whole object (`200`) for part 1 of a PUT object, `InvalidPart` past
    the count. In checksum mode a part shows its own checksum (`ObjectData.partChecksum`) with the object's
    `x-amz-checksum-type` (s3-tests)
  - DeleteObject `204`, a missing key too, whatever its conditions (a current delete marker is `412` for any).
    `If-Match` (an ETag or `*`),
    `x-amz-if-match-last-modified-time` (an HTTP date or ISO-8601, compared at whole seconds) and
    `x-amz-if-match-size` (`DeleteConditions`; unparsable → `InvalidArgument`) go to the backend as a `condition`,
    all of which must hold, else `412`. `If-None-Match` and `If-Unmodified-Since` → `NotImplemented`;
    `If-Modified-Since` is ignored
- CopyObject (`CopyOperation`; the request's body is not used; owner = the requester):
  - `x-amz-copy-source` is `[/]bucket/key`, percent-decoded (a `+` stays a `+`), with an optional `?versionId=`, split
    off before decoding, which names the version to copy. No key, or bad encoding → `InvalidArgument`
  - `x-amz-metadata-directive`: `COPY` (the default) keeps the source's metadata whatever was sent, `REPLACE` takes
    the request's, anything else → `InvalidArgument`. Onto itself without `REPLACE` → `InvalidRequest`, unless the source
    names a `versionId`
  - `x-amz-tagging-directive`, independent of the metadata's: `COPY` (the default) gives the copy the source's tags and
    ignores `x-amz-tagging`, `REPLACE` the request's, or none; anything else → `InvalidArgument`. Replacing the tags
    alone onto itself is still `InvalidRequest`. With `COPY`, a source that has tags needs `s3:GetObjectTagging`, judged
    after the right to read it and before the conditions, and again on the copy answered
  - `x-amz-copy-source-if-*` combine as on GET, every failure a `412`. Then a source over 5 GiB → `InvalidRequest`;
    then `x-amz-checksum-algorithm` other than the source's own full-object checksum's → `NotImplemented`. All three
    are judged in the request's `selectSource`. `If-Match` / `If-None-Match: *` are the target's, as on PUT
  - `NotImplemented`: what PUT refuses, `x-amz-copy-source-range`,
    `x-amz-copy-source-server-side-encryption-*`
  - Answer: `CopyObjectResult` with `LastModified`, `ETag`, and the checksum with its type, if any
- UploadPartCopy (`CopyOperation`; the request's body is not used):
  - `partNumber` as UploadPart's, `x-amz-copy-source` as CopyObject's. `x-amz-copy-source-range` is `bytes=first-last`,
    anything else → `InvalidArgument`. Encryption headers, the part's or the source's → `NotImplemented`
  - The upload is judged before the source. The request's `select` judges the source: `x-amz-copy-source-if-*` (every
    failure a `412`), then a range not wholly inside it → `InvalidRange`, then over 5 GiB to copy → `InvalidRequest`
  - `StorageBackend.uploadPartCopy`'s default streams `getObject` into `uploadPart` through a `DigestStream` (checksum:
    the upload's algorithm, or CRC64NVME as a default), after `listParts` with `maxParts` 0 (the upload alone). Both
    `listParts` and `uploadPart` check the target, so a grant revoked in between refuses the copy
  - Answer: `CopyPartResult` with `LastModified`, `ETag` and the part's checksum. It goes through `KeepAliveResponse`
    (`S3Handler`'s `keepAlive`): after 10 s a chunked `200` with the XML declaration, a space every 10 s, then the
    document, an `Error` if it failed. A client that disconnects does not stop the copy
- Listing (`ListOperations`, ListObjects V1 and V2):
  - `prefix` (default `""`), `delimiter` (empty = none), `max-keys` (absent or empty → 1000; digits fitting an
    `Int`, else `InvalidArgument` with ArgumentName `max-keys`; over 1000 clamped, `MaxKeys` echoes the clamped
    value), `encoding-type` (`url` in any case, else `InvalidArgument`), rgw's `allow-unordered` (`true` in any
    case with a non-empty delimiter → `InvalidArgument`, ArgumentName `allow-unordered`; otherwise accepted, and
    listings stay ordered). Ignored: `fetch-owner` in V1, `x-amz-optional-object-attributes`
  - V1: `after` = `marker`; `Marker` always echoed (`""`); `NextMarker` whenever truncated (rgw; AWS only with a
    delimiter). `Owner` always
  - V2: the continuation token is unpadded URL-safe Base64 of the last key or common prefix returned; a present
    token (even `""`) replaces `start-after`; one that is not Base64 of UTF-8 → `InvalidArgument` (ArgumentName
    `continuation-token`). `ContinuationToken` and `StartAfter` are echoed when sent; `KeyCount` = keys + common
    prefixes; `Owner` only with `fetch-owner=true`
  - Contents: `Key`, `LastModified` (`yyyy-MM-dd'T'HH:mm:ss.SSS'Z'`), quoted `ETag`, `Size`, `StorageClass`
    `STANDARD`, `Owner` (ID and DisplayName = the object's owner), and `ChecksumAlgorithm`/`ChecksumType` when the
    object has a checksum
  - `encoding-type=url` percent-encodes (`SigV4.uriEncode`, `/` kept) `Key`, V2's own `Prefix` (V1's is sent as
    given, as rgw does and botocore expects), `Delimiter`, `CommonPrefixes/Prefix`, and V1's `Marker`/`NextMarker`
    or V2's `StartAfter`; tokens are already URL-safe.
    Without it, characters below U+0020 are `&#xH;` (as S3; not XML 1.0, which is why SDKs ask for `url`)
- DeleteObjects (`DeleteObjectsOperation`, `POST /<bucket>?delete`):
  - The bucket is checked first (`headBucket`, as rgw, with the expected owner alone; rights are judged per key): a
    missing one is `NoSuchBucket` whatever the body. Then
    `Content-MD5`, an `x-amz-checksum-*` header or an `x-amz-trailer` is required, as on AWS (rgw does not):
    `InvalidRequest` "Missing required header for this request: Content-MD5 OR x-amz-checksum-*". A presigned one
    needs the header too: the URL's checksum parameters are ignored
  - Body at most 8 MiB (`MaxDeleteBytes`; a larger `Content-Length` is refused unread, a longer stream too:
    `MalformedXML`). The whole body is read and `digests` awaited before parsing, so a wrong `Content-MD5`,
    checksum or payload hash deletes nothing
  - Whole-request `MalformedXML` (nothing deleted): root not `Delete` (any namespace), no `Object` or more than
    1000, an `Object` without a non-empty `Key`, a `Key` or `VersionId` given twice or holding elements, more than 8000 elements (`MaxElements`, bounding the parse
    tree's memory), bad XML or a DTD. `ETag`, `LastModifiedTime` and `Size` in an
    `Object` are its `condition`, as DeleteObject's headers; one that does not parse, is given twice or holds
    elements makes the whole request `MalformedXML`. `Quiet` is on when its trimmed text is `true` in any case.
    Keys are taken untrimmed; an empty `VersionId` is none
  - Per-key errors from the core, never sent to the backend: a key over 1024 UTF-8 bytes → `KeyTooLongError`. The
    backend, which judges version ids, gets the rest in one `deleteObjects` call, even when none remain. Results not
    matching the identifiers sent, one each in order, are a broken backend contract → `InternalError`
  - `200` `DeleteResult`, one entry per `Object` in request order: `Deleted` (`Key`, `VersionId` when sent,
    `DeleteMarker`/`DeleteMarkerVersionId` when the backend reports a marker), left out when quiet; `Error`
    (`Key`, `VersionId` when sent, `Code`, `Message`) always. Ignored: `x-amz-mfa`,
    `x-amz-bypass-governance-retention`, `x-amz-request-payer`, and the condition
    headers (`If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`, `x-amz-if-match-*`): its
    conditions are in the XML
- Tags (`ObjectTags`): at most 10, keys of 1 to 128 UTF-8 bytes (AWS counts characters) and values of 0 to 256, no
  key twice or starting with `aws:` in any case, no control character nor one XML 1.0 cannot hold, else `400
  InvalidTag`. Stored and shown sorted by key in UTF-8 byte order
  - `x-amz-tagging` (PutObject, CreateMultipartUpload, CopyObject's `REPLACE`) is written as a query (`+` a space);
    empty is none; one that does not decode, or is sent twice → `InvalidArgument`; refused before the body is read. An
    overwrite has the tags it was sent, or none
  - `GET ?tagging`: `200`, a `TagSet`, empty without tags (AWS CLI 2 asks before a copy in parts). `PUT ?tagging`: the
    bucket and object are checked (`headObject`) before the body is read, and again by `putObjectTags`; at most 64 KiB
    of `Tagging` with exactly one `TagSet` of `Tag`s, each with one `Key` and one `Value`, untrimmed, else
    `MalformedXML`; `Content-MD5` and checksums are verified if sent; `200`; it replaces all tags. `DELETE ?tagging`:
    `204`, also without tags. Conditions are ignored; a change leaves all else of the object, last-modified included
- GetObjectAttributes (`AttributesOperation`): `x-amz-object-attributes` names, comma-separated and in one or more
  headers, `ETag`, `Checksum`, `ObjectParts`, `StorageClass`, `ObjectSize`, exactly; none or another →
  `InvalidArgument`. `x-amz-max-parts` and `x-amz-part-number-marker` as ListParts' `max-parts` and
  `part-number-marker`; `x-amz-server-side-encryption*` → `NotImplemented`; conditions as on HEAD, judged after the
  right to read. `200` with `Last-Modified` and `GetObjectAttributesResponse` of what was asked, in that order: `ETag`
  without quotes; `Checksum` (with `ChecksumType`), left out without one; `ObjectParts` (`PartsCount` of all,
  `PartNumberMarker`, `NextPartNumberMarker` if any part, `MaxParts`, `IsTruncated`, `Part`s of `PartNumber`, `Size`,
  `Checksum<ALG>`), left out for an object not uploaded in parts, parts listed with or without a checksum and numbered
  1 to N by their places; `StorageClass` `STANDARD`; `ObjectSize`. `listObjectParts` is called only if `ObjectParts` is
  asked for, else `headObject`
- Multipart (`MultipartOperations`; limits in `storage.Multipart`: parts 1-10000, at most 5 GiB, all but the
  last at least 5 MiB in a completion):
  - CreateMultipartUpload (`POST ?uploads`): metadata and refused headers as PutObject (`ObjectHeaders.metadata`,
    `ObjectHeaders.refused`). `x-amz-checksum-algorithm` (any case; unknown → `InvalidRequest`) and
    `x-amz-checksum-type` (`COMPOSITE`/`FULL_OBJECT`, any case; else, or without an algorithm → `InvalidRequest`;
    default `FULL_OBJECT` for CRC64NVME, else `COMPOSITE`; CRC64NVME+`COMPOSITE` or SHA*+`FULL_OBJECT` →
    `InvalidRequest`). `200` `InitiateMultipartUploadResult` (`Bucket`, `Key`, `UploadId`), with
    `x-amz-checksum-algorithm`/`x-amz-checksum-type` headers when set. The body is not read. Condition headers are
    ignored, here and on UploadPart: neither replaces an object. `x-amz-tagging` as PutObject's (ignored on
    UploadPart and UploadPartCopy)
  - UploadPart: `partNumber` absent, not digits or outside 1-10000 → `InvalidArgument` (ArgumentName
    `partNumber`); no length → `MissingContentLength`; over 5 GiB → `EntityTooLarge`;
    `x-amz-server-side-encryption*` → `NotImplemented` (all refused unread, body cancelled). The backend checks
    the upload (`NoSuchUpload`, also for another key's upload) before reading and again at commit; when the
    upload has a checksum algorithm the part must carry that checksum (`InvalidRequest`, "Checksum Type
    mismatch"; the server's default does not count: `actual checksum Type: null`); without one the part keeps
    what it carried or the default CRC64NVME (`Multipart.partChecksum`). `200` with the quoted `ETag` and the
    part's `x-amz-checksum-<alg>` (no type)
  - CompleteMultipartUpload (`POST ?uploadId=`): body at most 8 MiB (`MaxCompleteBytes`; larger declared or
    streamed → `MalformedXML`), read whole and `digests` awaited before parsing. Root `CompleteMultipartUpload` or
    `CompletedMultipartUpload` (old SDK bug, rgw accepts), any namespace. `MalformedXML`: empty or bad XML, more
    than 80000 elements, no `Part` or over 10000, a `Part` without `PartNumber` (trimmed digits fitting an `Int`)
    or `ETag`, either given twice or holding elements (`XmlElement.leafText`). `ETag` trimmed, quotes removed; a
    part's `Checksum<ALG>` as sent. Headers: one `x-amz-checksum-<alg>` is the object's checksum (a trailing `-N`
    removed); `x-amz-checksum-type` (`COMPOSITE`/`FULL_OBJECT`, any case, else `InvalidRequest`; must be the
    upload's type, else `InvalidRequest`); `x-amz-mp-object-size` (digits, else `InvalidArgument`); `If-Match`,
    `If-None-Match` and `If-Unmodified-Since` as on PutObject. A condition that fails leaves the upload and its parts
    as they were
  - `Multipart.complete` checks, in order: part numbers ascending (`InvalidPartOrder`; a number repeated in a
    row counts once, its last entry winning, as rgw: s3-tests `test_multipart_resend_first_finishes_last`); each part uploaded
    with that ETag and, when sent, that checksum (`InvalidPart`; a subset of the parts may be listed, the rest are
    discarded); all but the last at least 5 MiB (`EntityTooSmall` with ProposedSize/MinSizeAllowed);
    `x-amz-mp-object-size` = total (`InvalidRequest`); then the checksum. ETag `hex(md5(part MD5s))-N`. With an
    algorithm: composite = digest of the part digests (shown with `-N`), full object = the parts' CRCs joined
    (`CrcCombine`, zlib's x^(2^k) table method: a few polynomial products per part). Without one: S3's default, the
    parts' CRC64NVMEs joined as a full-object checksum, when every part has one (else none). A sent checksum is
    checked only against an algorithm chosen at Create: differs → `BadDigest`; sent for an upload without an
    algorithm → `InvalidRequest`
  - Idempotent: when the upload is gone and the key's object has the ETag these parts make, that object is
    returned (rgw), whatever the condition, once `x-amz-mp-object-size`, the checksum and the checksum type agree
    with it (`Multipart.retried`). `200` `CompleteMultipartUploadResult`: `Location` (`S3Config.publicEndpoint` + the
    plain path-style raw path, else `http://<Host>` + the raw path as sent; both address the object), `Bucket`, `Key`,
    quoted `ETag`, and `Checksum<ALG>` + `ChecksumType` when the object has a checksum
  - AbortMultipartUpload: `204`; a missing upload → `NoSuchUpload`; parts still streaming fail `NoSuchUpload`
  - ListParts (`GET ?uploadId=`): `max-parts` as `max-keys` (`ListOperations.parseCount`, ArgumentName
    `max-parts`), `part-number-marker` (digits fitting an `Int`, else `InvalidArgument`). `200` `ListPartsResult`:
    `Bucket`, `Key`, `UploadId`, `PartNumberMarker` (`0` when absent), `NextPartNumberMarker` (the last part
    returned, when any), `MaxParts`, `IsTruncated`, `Initiator`/`Owner` (= the upload's owner), `StorageClass`,
    `ChecksumAlgorithm`/`ChecksumType` when set, `Part`s (`PartNumber`, `LastModified`, quoted `ETag`, `Size`,
    `Checksum<ALG>`)
  - ListMultipartUploads (`GET /<bucket>?uploads`): `prefix`, `delimiter`, `encoding-type` as in listing,
    `max-uploads` as `max-keys`, `key-marker`, `upload-id-marker` (ignored without `key-marker`, as AWS). `200`
    `ListMultipartUploadsResult`: `Bucket`, `KeyMarker`, `UploadIdMarker` (always), `NextKeyMarker`/
    `NextUploadIdMarker` when truncated, `Delimiter`, `Prefix`, `MaxUploads`, `IsTruncated`, `Upload`s (`Key`,
    `UploadId`, `Initiator`, `Owner`, `StorageClass`, `Initiated`, checksum algorithm and type), `CommonPrefixes`,
    `EncodingType`; with `url`, `Key`, `Prefix`, `Delimiter`, `KeyMarker`, `NextKeyMarker` and common prefixes
    are percent-encoded
- CORS calls (`CorsOperations`, `CorsDocument`; `x-amz-expected-bucket-owner` counts):
  - PutBucketCors: the bucket is checked (`headBucket` for `s3:PutBucketCORS`) before the body is read, and again by
    `putBucketCors`. `200`, empty; it replaces all rules. `Content-MD5` and checksums are verified if sent, not required
  - The body is `CORSConfiguration` (any namespace) of `CORSRule`s, each of `ID`, `AllowedHeader`, `AllowedMethod`,
    `AllowedOrigin`, `ExposeHeader` and `MaxAgeSeconds`, values trimmed. In order: over 64 KiB (declared or read), not
    XML, another root, no rule, an element with no place there, `ID` or `MaxAgeSeconds` twice, `MaxAgeSeconds` not an
    integer from 0 to 2^31-1, a rule without a method or an origin → `MalformedXML`; then over 100 rules →
    `InvalidRequest`; then, rule by rule, `InvalidRequest` for an `ID` over 255 characters, a method other than exactly
    `GET`, `PUT`, `POST`, `DELETE`, `HEAD`, two `*` in an origin or allowed header, any `*` in an exposed header, an
    origin that is empty or not all visible ASCII, a header that is no header name. What is sent back in headers cannot
    break one
  - GetBucketCors: `200` with the rules and values in the order given; without rules `404 NoSuchCORSConfiguration`.
    DeleteBucketCors: `204`, also without rules
- Lifecycle calls (`LifecycleOperations`, `LifecycleDocument`), for the bucket's owner alone
  (`x-amz-expected-bucket-owner` counts; `s3:GetLifecycleConfiguration`, and `s3:PutLifecycleConfiguration` for PUT and
  DELETE):
  - PUT: checked before the body is read, as PutBucketCors. `200`, empty; it replaces all rules; a rule without an `ID`
    (or with an empty one) gets 32 random hex characters. GET: `200`, the rules in the order given, a prefix where it
    was given (in `Filter` or, the old form, the rule); without rules `404 NoSuchLifecycleConfiguration`. DELETE: `204`,
    also without rules
  - `MalformedXML`: over 512 KiB, not XML, another root, no rule, an unknown element, one given twice, an attribute on
    any element (namespace declarations and `xsi:schemaLocation` and `xsi:noNamespaceSchemaLocation` excepted), a
    `Status` other than exactly `Enabled` or `Disabled`, neither or both of `Filter` and `Prefix`, no action, a `Filter`
    with more than one element outside `And` or an `And` without any, an `Expiration` without exactly one of `Days`,
    `Date` and `ExpiredObjectDeleteMarker`, a value that does not parse. Then over 1,000 rules → `InvalidRequest`. Then
    rule by rule: `NotImplemented` for `Transition` or `NoncurrentVersionTransition`; `InvalidRequest` for the same tag
    key twice, a `GreaterThan` size not below the `LessThan` size, a tag or size with
    `AbortIncompleteMultipartUpload`, a tag with `ExpiredObjectDeleteMarker`, a character XML 1.0 forbids;
    `InvalidArgument` for an `ID` over 255 characters, days below 1, a `Date` that is not midnight UTC. Then an `ID`
    used twice → `InvalidArgument`
  - `NewerNoncurrentVersions` over 100 → `InvalidArgument`. `x-amz-transition-default-minimum-object-size` is ignored
  - `x-amz-expiration` (`expiry-date="<HTTP date>", rule-id="<URL-encoded id>"`) on successful GET (ranges too), HEAD,
    PUT, CopyObject and CompleteMultipartUpload, from `ObjectInfo.expiration`; a date past the year 9999 is left out.
    `x-amz-abort-date` and `x-amz-abort-rule-id` are not sent
  - The library judges (`LifecycleConfiguration`), the backend carries out: by the earliest of the matching enabled
    rules, `Days` after the last write rounded up to midnight UTC, exactly midnight too. A rule with a tag or size
    condition aborts no upload and removes no delete marker
  - An expired current object is deleted as by a DELETE without a `versionId`. A noncurrent version, marker or not,
    goes `NoncurrentDays` after it stopped being current, once `NewerNoncurrentVersions` noncurrent ones are newer,
    matched or not. A current marker without other versions goes at once by `ExpiredObjectDeleteMarker`, and by `Days`
    or `Date` as an object. A run judges noncurrent versions first. `x-amz-expiration` is for current versions only
- Policies (`PolicyOperations`, `PolicyDocument`), for the bucket's owner alone (`x-amz-expected-bucket-owner` counts):
  - PutBucketPolicy: checked before the body is read, as PutBucketCors; `204`; it replaces the policy. GetBucketPolicy:
    `200`, `application/json`, the text exactly as put, else `404 NoSuchBucketPolicy`. DeleteBucketPolicy: `204`, also
    without one. GetBucketPolicyStatus: `IsPublic` is whether there is a policy, whatever the block says
  - Only a policy that gives everyone reads is taken, and all it says is enforced. JSON of at most 20480 bytes:
    `Statement` (one or an array), optional `Version` (`2012-10-17`, `2008-10-17`) and `Id`. A statement: optional
    `Sid`; `Effect` `Allow`; `Principal` `"*"`, `{"AWS": "*"}` or `{"AWS": ["*"]}`; `Action` of `s3:GetObject`,
    `s3:GetObjectTagging`, `s3:GetObjectAttributes`, `s3:ListBucket`, `s3:GetBucketLocation`, in any case; `Resource` of
    `arn:aws:s3:::bucket` and `arn:aws:s3:::bucket/keys`, this bucket's; and, if `s3:ListBucket` is its only action, a
    `Condition`, either `{"StringLike": {"s3:prefix": patterns}}` or `{"StringEquals": {"s3:prefix": texts}}`, not both.
    Keys and patterns are literal, with at most one `*`, at the end. A text of `StringEquals` is that very prefix; one
    with `*` or `?`, literal there, is `NotImplemented`, as people and `PublicRules`' readers would take it for a
    wildcard
  - `s3:GetObject`, `s3:GetObjectTagging` and `s3:GetObjectAttributes` apply to resources with keys, the others to the
    bucket. A resource no action applies to gives
    nothing
  - `400 MalformedPolicy`: not JSON, a name twice, too large, an unknown or missing element, a wrong type, another
    bucket's resource, an action without a resource it applies to, `NotPrincipal` with `Allow`. `501 NotImplemented`,
    naming it: valid on AWS but not served (`Deny`, other principals, actions, wildcards or conditions, `NotAction`,
    `NotResource`, `${`). The shape of every statement is judged first. A refused policy changes nothing
  - What the rules give everyone, unsigned or not, besides grants: `s3:GetObject`: GetObject, HeadObject and a copy's
    source, for matching keys; `s3:GetObjectTagging`: GetObjectTagging, the count header and a copy's tags;
    `s3:GetObjectAttributes`: GetObjectAttributes, which needs `s3:GetObject` too, by rule or ACL; `s3:ListBucket`:
    ListObjects and V2, and HeadBucket, but with a condition only listings whose `prefix` is sent and matches;
    `s3:GetBucketLocation`: GetBucketLocation
  - MinIO's `mc anonymous set download` works on a bucket and on a prefix, once the block is lifted. For the prefix
    `photos` it sends `s3:GetObject` on `photos*`, which covers `photos-private/` too (so `photos/` is better), and
    `s3:ListBucket` with `StringEquals` `photos`: listing works for that very prefix only
- Public access block (`PublicAccessBlockOperations`, `PublicAccessBlockDocument`), for the owner alone. CreateBucket
  turns all four settings on:
  - PutPublicAccessBlock: `200`; it replaces all four, one left out being false; at most 64 KiB; anything unknown, given
    twice, or neither `true` nor `false` → `MalformedXML`. DeletePublicAccessBlock: `204`, nothing is blocked then.
    GetPublicAccessBlock: `200`, or after a delete `404 NoSuchPublicAccessBlockConfiguration`
  - `BlockPublicPolicy`: PutBucketPolicy is `403 AccessDenied`, naming it; a policy already there stays in force.
    `RestrictPublicBuckets`: the policy gives nothing while it is on; grants still hold. `BlockPublicAcls`: new public
    ACLs are refused; those there stay in force. `IgnorePublicAcls`: public ACLs give nothing while it is on
- Matching (`CorsMatching`): the first rule, in order, that allows the origin (equal, case and all, or a pattern whose
  one `*` stands for any characters, none included, prefix and suffix not overlapping), the method, and, on a preflight,
  every name of `Access-Control-Request-Headers` (every such header, split at commas, trimmed, empty skipped), in any
  case, by the same patterns. Several `Origin` headers, or an empty one, match no rule, not even `*`
- Preflight (`CorsResponses.preflight`; every `OPTIONS`): no authentication; a signature, the query and the key's length
  are not looked at, nor whether the key exists; the body is cancelled unread. The bucket is the path's or the
  hostname's. In order: a URI that does not parse (a bad escape in the path, a hostname bucket no hostname could have) →
  `InvalidURI`; no `Origin` → `400 BadRequest`; `Access-Control-Request-Method` missing or not one of the five → `400
  BadRequest` (nothing is read from storage so far); no bucket (`/`), no such bucket or no rules → `403 AccessForbidden`
  "CORSResponse: CORS is not enabled for this bucket."; no rule matches → `403 AccessForbidden` "CORSResponse: This CORS
  request is not allowed.", with `Vary`; else `200`, empty, with the headers below. Both `403`s have `Method` (the one
  asked for) and `ResourceType`. A failed lookup is answered with its error
- Other responses (`CorsResponses.decorate`): for a request with an `Origin` whose path or hostname names a bucket, the
  lookup starts before authentication and runs beside the request; the response waits for both. It depends on the bucket
  alone, so a request whose key is too long or does not decode has the headers too. Everything the handler answers has
  them: errors, `304`, `HEAD`, refused signatures, the early `200` of a slow UploadPartCopy; what the Netty adapter
  refuses itself has none. A lookup that fails changes nothing but the headers (there are none) and is logged, unless it
  is `NoSuchBucket`. The method matched is `Access-Control-Request-Method` if sent, else the request's
- CORS headers, in order: `Access-Control-Allow-Origin` (`*` if the rule has the origin `*`, else the request's),
  `-Allow-Credentials: true` (not with `*`), `-Allow-Methods` (all the rule's, `, `), `-Allow-Headers` (preflight only:
  the requested ones, lowercased), `-Expose-Headers` and `-Max-Age` (the rule's), each left out when empty; then `Vary:
  Origin, Access-Control-Request-Headers, Access-Control-Request-Method`, which every response to a request with an
  `Origin` to a bucket with rules has, matched or not (but for a preflight's `400`s), so that a shared cache keeps the
  answers apart. Without an `Origin` there is no lookup and no `Vary`
- Every Phase 1 operation is served; later-phase ones are refused by the router with `NotImplemented`

## Netty adapter behavior

- Pipeline: `HttpServerCodec(NettyServer.decoderConfig(...))` (line/header limits, `maxChunkBytes` chunks), `ConnectionHandler`; no `HttpObjectAggregator`
- `maxChunkBytes` default 64 KiB, measured with `ThroughputBenchmark` (loopback, 2 GiB): upload 8 KiB 2525 MiB/s, 64 KiB 3506, 256 KiB 3600, 1 MiB 3572; 64 KiB is the smallest within 10% of the best
- Child channels run with `AUTO_READ` off; all channel state is touched only on the channel's event loop
- One request at a time per connection; pipelined requests wait in a backlog until the response before them completes
- Request bodies are pulled: each `HttpContent` is copied to a heap `ByteBuffer` and released at once; `ctx.read()` only while a body `read()` is pending and nothing is queued
- `rawPath`/`rawQuery` reach the handler undecoded; an absolute-form target (`http://host/p`) is reduced to its path; any other target not starting with `/` (`*`, `foo`) gets `400` with `Connection: close`
- Response framing is owned by `ResponseWriter`: `contentLength = Some(n)` sets `Content-Length: n` and a body of any other length closes the connection; `None` uses chunked encoding
- Response bodies are pulled with backpressure, one `read()` outstanding at a time: each buffer is written and flushed, and the next `read()` is issued at once while the channel is writable, else on `channelWritabilityChanged`; reading overlaps with socket writes. Child channels get `WRITE_BUFFER_WATER_MARK` from `writeBufferLowWaterMark` / `writeBufferHighWaterMark` (defaults 32 KiB / 64 KiB), which bound the queued response bytes (plus one buffer). The response completes when its `LastHttpContent` write completes; any failed write fails it. The head is written unflushed and goes out with the first body buffer (or the end of the body), unless the body's first `read()` is not already complete when it returns: then the head is flushed at once, so a slow backend does not hold back status and headers
- Responses that never have a body (to HEAD, or status 1xx, 204, 205, 304): status and headers only; `contentLength` is ignored, the handler's own `Content-Length` (if any) is kept as given and none is synthesised (except `205`, which Netty's encoder always sends with `Content-Length: 0`), no `Transfer-Encoding`; body cancelled unread; the connection stays usable
- Channel closes while writing a response: the response body is cancelled
- Client disconnect (close or socket error) fails a pending request-body `read()` with `StreamAborted`, and every later read
- Response sent before the request body was fully received: `Connection: close`, then a lingering close (below); the rest of the body never reaches the handler
- Handler `Future` fails, handler throws, or its response cannot be sent: `500` with empty body if nothing was sent yet, else close; logged to `System.err`
- `Expect: 100-continue` on an HTTP/1.1 request: `RequestBody` writes `100 Continue` on the handler's first body `read()`, once, ahead of the `ctx.read()` for the body, and only if no response head was written for the request (nor any body byte received yet). A handler that responds without reading never causes a `100`; its response carries `Connection: close`. The `Expect` header stays in `HttpRequest.headers`. HTTP/1.0 never gets a `100`. `100-continue` may be one of several comma-separated members; other expectations (any value, or empty) are ignored, never `417` (RFC 9110 allows either; S3 ignores them)
- Request line over `maxInitialLineBytes` gets `414`, headers over `maxHeaderBytes` get `431`, other decode failures `400`; all with `Connection: close`, then a lingering close
- Ambiguous framing (`Transfer-Encoding` with `Content-Length`, or more than one `Content-Length` value, even equal ones) is a decode failure: `400`, `Connection: close`, handler not called. `decoderConfig` pins `useRfc9112TransferEncoding = true` and `allowDuplicateContentLengths = false`, so the system property `io.netty.handler.codec.http.rfc9112TransferEncoding=false` cannot make Netty strip `Content-Length` and pass the request on
- `Connection: close` from the client, or HTTP/1.0 without keep-alive: lingering close after the response; HTTP/1.0 unknown-length bodies are sent unchunked and ended by close
- Timeouts (`NettyServerConfig`, defaults 60 s / 30 s / 60 s / 60 s), all in `ConnectionTimers`, owned by `ConnectionHandler`, scheduled on the event loop; each arming has a generation, so a timer firing for an ended phase is ignored, and `stopAll()` cancels them all (except `linger`, below) for good once the connection starts closing:
  - `idleTimeout`: no request in progress and no byte of a new one → close silently (no response). Bytes left in the codec from a pipelined partial head still count as idle
  - `headerTimeout`: a deadline from the read that brought a request's first byte until its head is decoded (not extended by more header bytes) → `408`, `Connection: close`
  - `bodyReadTimeout`: a body `read()` pending on the socket, restarted by each channel read that does not satisfy it. A `read()` made during a channel read (same-thread `ExecutionContext`) is not pending on the socket until that read's `channelReadComplete`, which arms the timer → that read and all later ones fail with `StreamAborted("body read timed out")`; the connection closes after the response (which says `Connection: close`). A response already under way is not cut short (`writeTimeout` bounds it)
  - `writeTimeout`: armed while any response write is incomplete or the channel unwritable (a write that completes at once never arms it); on expiry it checks for flush progress since arming: more of the response's writes completed (a whole message flushed), a different entry at the head of the outbound queue (`outboundBuffer().current()`, by identity: one message can be several entries, e.g. a chunk's size line, data and CRLF, and the head is its own), or the same head entry with `currentProgress()` higher (a partial flush). Queued bytes are not compared, since new writes join the queue while older ones drain. Progress → re-armed; none → the write fails, the body is cancelled, the connection closes
  - A handler slow to respond, or slow to call `read()` on the request body or to yield response body bytes, is never timed
- Closing is owned by `ConnectionHandler` (`closeNow` / `closeAfter`); `ResponseWriter` and `RequestBody` fail their futures rather than closing (except a failed `100 Continue` write, whose channel is already broken):
  - Immediate close (`closeNow`): socket error, malformed chunked body, idle timeout, a failed response (including a write timeout: the client is not reading)
  - Lingering close (`closeAfter`): after every response the connection closes behind (sent before the request body was fully received, client `Connection: close`, HTTP/1.0, a body ended by the close), and after every `400`/`408`/`414`/`431` rejection: pipelined requests may still sit in the codec or the kernel even when the backlog is empty. A client that is done closes on the FIN, which ends the linger at once. The `linger` timer (`lingerTimeout`, default 2 s) starts when the response is written, so it also bounds a client that never reads it. Once the response is flushed: `shutdownOutput()` (FIN), the `HttpServerCodec` is removed from the pipeline (bytes it held are handed on as raw `ByteBuf`s), and raw input is read and released at once until EOF, `lingerBytes` (default 4 MiB) discarded, or the timer fires; then `close()`. `lingerBytes` counts from the FIN: bytes the decoder skipped before the rejection was flushed are bounded only by `lingerTimeout`. Closing with unread bytes makes the kernel send RST, which can destroy the response before the client reads it
  - `linger` lives in `ConnectionTimers` but is not stoppable: `stopAll()` spares it, and it is cancelled in `channelInactive`
- Logging is `System.err` for now; a logging library is chosen in a later chunk

## Conformance suite (testkit)

- Async `AsyncFunSuiteLike` tests: each is a `Future[Assertion]` registered with `conformance(name)`, run on the
  suite's own `executionContext`. Test code never blocks (no `Await`, `Thread.sleep`, latch): Aspen's lockstep
  `TestNetwork` drains its events on the test thread, so blocking would deadlock it
- `backend` is read only inside test bodies, so a suite may build a backend per test in `withFixture`
- `settle()` runs after every test body, passed or failed; the body's failure wins over `settle()`'s, and a failing
  `settle()` fails a passing test. The copy tests also call it mid-body, after deletes and overwrites and before
  reading the survivors. Aspen overrides it with `waitForTransactionsToComplete()`
- `conformanceTimeout` (30 s) bounds a test's body and then its `settle()`, each (`Conformance.timed`), so a
  future that never completes fails the test. A blocked thread is not rescued: on the serial or lockstep context
  it is the thread that would deliver the timeout, so blocking hangs the run (a bounded `Await` fails only by its
  own limit). `NoBlockingSuite` fails if testkit's main sources call `Await.`, `Thread.sleep`, `CountDownLatch`,
  `.wait(` or `blocking(`
- Fresh bucket names and accounts in every test, so one backend may be shared by all of them. A suite gives
  `setGrants(bucket, grants)` (replacing the bucket's grants; no default) and may override `newAccount()` (default: a
  random id), for a backend whose owners must exist
- Areas, each calling only its own and earlier areas' operations: buckets (create/head/delete/list bucket); objects
  (put/get/head/delete object, deleteObjects, no listing); listing (listObjects); multipart (everything, including
  `partNumber` reads); copy (`copyObject`, over all of them); part copy (`uploadPartCopy`); access (each operation's
  check, over all of them); CORS (the three calls, their check, the rules' life with their bucket); public access (a
  policy's and a block's life with their bucket, the check of each call, what everyone may then do, and a policy put
  that races the block; over all but CORS); ACLs (ownership and both kinds of ACL, what they give and when it ends;
  over all but CORS and the policy); tags (set by each kind of write, copied, changed; over multipart); attributes
  (`listObjectParts`; over multipart); lifecycle (the three calls, what a run deletes and aborts, the expiration that
  writes and reads answer; over multipart); versioning (the setting, ids and delete markers, every call with a
  `versionId`, ListObjectVersions, restoring; over copy, part copy, the listing of parts, tags and ACLs; with
  `keepsVersions` false its tests are cancelled, and instead check that every `versionId` is refused); Object Lock (the
  configuration, retention and hold of each version, the rights, and that no delete and no lifecycle run destroys a
  protected version; over copy, versioning and lifecycle; with `keepsLocks` false, by default as `keepsVersions`,
  cancelled likewise. What a run must keep is locked for years, as the backend may judge locks by its own clock, not
  the run's; tests that wait for a date set it `retentionMargin` ahead, 2 s, which a slow backend overrides). A run is
  asked for through `runLifecycle(bucket, now)`, so no test waits
- A new backend-level test goes in the area trait of the operations it exercises; a behaviour every backend owes
  (stated in the SPI scaladoc) belongs here, not in `InMemoryBackendSuite`
- Helper names avoid members a subclass inherits from Aspen's `IntegrationTestSuite`, `AsyncFunSuite` and
  `Matchers` (`complete`, `within`, `inOrder`, `key`, `value`, `testName`, `net`, `client`): hence
  `completeUpload`, `oneAfterAnother`
- Runners (testkit tests): `InMemoryBackendConformanceSuite` (one shared backend on the global pool);
  `PerTestBackendConformanceSuite` (a fresh backend per test on the serial context, in `AspenShapedSuite`, a copy of
  `IntegrationTestSuite`'s members: catches bounded blocking and name clashes); `BucketStageConformanceSuite`,
  `ObjectStageConformanceSuite` and `ListingStageConformanceSuite` (over `StagedBackend`, which refuses later
  areas' operations, a `partNumber` read counting as multipart: each area stands alone); `UnversionedConformanceSuite`
  (a backend with `keepsVersions` false, and so `keepsLocks`); `ConformanceSupportSuite` (timeout and `settle()`
  semantics)

## Build and test

```
sbt test          # all modules
sbt core/test     # core only
sbt netty/test    # netty only
sbt testkit/test  # conformance suite against InMemoryBackend (shared, per-test and staged)
scripts/smoke/aws-cli.sh   # also boto3, rclone, restic, mc, s3fs, mountpoint-s3, registry .sh: clients vs StandaloneServer (77 = missing)
scripts/s3-tests/run.sh    # ceph/s3-tests vs the pass lists in scripts/s3-tests/ (exit 1 = a listed test regressed)
python3 -I -m unittest discover -s scripts/s3-tests -p 'test_*.py'   # tests of the pass-list report and cleanup shim
scripts/smoke/duckdb.sh    # also pyarrow, delta, iceberg, spark, loki, thanos .sh: applications, over lib/clients.sh
scripts/lib/test-clients.sh      # self-test of clients.sh (bucket removed, servers stopped, logs shown, deadlines)
scripts/lib/test-standalone.sh   # self-test of the launcher (fail-fast, no orphan JVM, log kept, exit hooks, cache)
```

## External validation (scripts/)

- `scripts/lib/standalone.sh` starts `StandaloneServer` on a free port (`standalone_start`, which sets `S3_PORT` and
  `S3_ENDPOINT`) and owns the EXIT trap that stops it and removes `standalone_mktemp` directories (the server log is kept, and its path
  printed, when the script fails): scripts that source it must not set their own EXIT trap, and register their own
  cleanup (an unmount) with `standalone_on_exit`, run first, last registered first
- `StandaloneServer` gives each `--key` an account of its own, whose id is the SHA-256 of the access key id in hex;
  `--base-domain D` (repeatable) sets `S3Config.baseDomains`; `--lifecycle-day SECONDS` (at least 1, default 86400) is
  the day its lifecycle runs go by, one every 96th of it but at least a second apart (the header keeps days of 24 hours)
- `run.sh` starts it with `--lifecycle-day $S3TESTS_LC_DAY` (default 10), writes that as `lc_debug_interval`, and runs
  pytest with `TZ=UTC`, as one header test compares with local time
- The boto3 smoke also GETs and PUTs through presigned URLs fetched with `urllib`, path-style and, on
  `bucket.localhost`, virtual-hosted: `boto3.sh` starts the server with `--base-domain localhost`, and an external
  `S3_ENDPOINT` must be configured with it too. It also sets CORS rules and, through presigned URLs, sends the
  preflights and requests of an allowed origin and another; it sets a lifecycle rule and reads the expiration of PUT and
  HEAD; and it opens the bucket with a policy, reads it without a key and closes it with the block. The `mc` script does
  so with `mc anonymous`, lifting the block with `curl --aws-sigv4`, as `mc` cannot, for a prefix and then for the
  bucket
- The `rclone` script turns versioning on with `curl`, overwrites and deletes a file, reads the old versions with
  `--s3-versions` and removes them with `backend cleanup-hidden`; the `mc` one does `version enable`, `ls --versions`,
  `rm`, `undo` and `rm --versions`, then, in a bucket made `--with-lock`, `retention set --default` and `legalhold set`,
  and shows that `rm --version-id` fails until the hold is cleared and `--bypass` given
- The registry script runs a Docker registry (its `s3` driver, redirects on) over the server: skopeo pushes and pulls an
  image (`make_oci_image.py` writes it), and a blob GET must be a 307 to a presigned URL that gives the blob. It stops
  the registry and removes its bucket `smoke-registry` on failure too
- `scripts/lib/clients.sh`, sourced after `standalone.sh`, is what the application scripts share: a bucket emptied
  first and removed at the end, servers in the background (stopped before the bucket goes; the end of their logs shown
  on failure), waits with deadlines, and Python clients through `uv`. `clients_pass` fails a script whose client left an
  upload unfinished. What was written is read back by another process, with no local state, so it came from S3
- `delta.sh` checks in the table's log that commits did lose races (`num_retries`). It reads with delta-rs's
  `datafusion` engine: with the default one a process may hang as it ends, S3 or not
- `spark.sh` tells the committer that wrote by `_SUCCESS`: empty for the classic one, a JSON report for S3A's. Ivy
  looks at Maven Central alone, as a pom without its jar in `~/.m2` fails Spark's own lookup
- Loki writes chunks to S3 on `POST /flush` and its index as it stops, so `loki.sh` does both before it removes the
  disk. Thanos deletes what retention marks only in its next run. Prometheus gets blocks of 10 s in `thanos.sh`, not 2 h
- `scripts/lib/keys.sh` holds the access keys of the scripts (`SMOKE_*`, `S3TESTS_MAIN/ALT/TENANT_*`). With
  `S3_ENDPOINT=http://host:port` set, `standalone_start` starts nothing and sets `S3_PORT` from it, so the smoke scripts
  and `run.sh` run against another server (which must know those keys); nothing is stopped on exit.
  `S3TESTS_EXCEPTIONS=<file>` (`node-id  # reason` lines) names pass-listed tests that are known gaps of that server:
  `report.py --exceptions` leaves them out of the regressions, prints `excepted: N` and lists those that passed;
  an exception not on the pass list exits 2
- The s3fs script renames, chmods and touches (s3fs does those with CopyObject), and renames an object with
  UploadPartCopy in one part (with more, s3fs 1.96 and 1.97 fail on any server: s3fs-fuse issue 2989);
  mountpoint-s3 refuses them. Both FUSE scripts check what the mount wrote through the AWS CLI;
  `aws s3api list-objects-v2` needs `--no-paginate` for `KeyCount` on an empty bucket (the CLI's paginator drops it)
- `scripts/s3-tests/cleanup_shim.py`, a pytest plugin, opens every bucket an S3 client of `boto3`
  makes, as Ceph's buckets start unblocked with ACLs on: CreateBucket without a public ACL, DeletePublicAccessBlock,
  DeleteBucketOwnershipControls (unless an ownership was named), then PutBucketAcl for the ACL held back. The defaults,
  blocked and off, are the conformance suite's to check
- The generated `s3tests.conf` sets each user's `user_id` and `display_name` to its account's id, which `run.sh` asks
  the server for (`ListBuckets`' `Owner`), so it works against any server;
  `api_name = us-east-1`, so `test_bucket_get_location` fails as it would on AWS (us-east-1
  reads back as an empty constraint)
- There are three pass lists, `phase1-pass-list.txt`, `phase2-pass-list.txt` (conditional writes and deletes,
  CopyObject, and what later work made pass, CORS and policies among it) and `phase3-pass-list.txt` (versioning and Object Lock), checked
  as one (`report.py --pass-list`,
  repeated; `--update` adds new passes to the last); `S3TESTS_PASS_LIST`
  replaces all three
- A pass list is the tests that passed in two consecutive runs; a run never modifies the ceph checkout
