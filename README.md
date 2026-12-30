# async-s3-server

A Scala 3 library that implements the S3 protocol on top of Scala `Future`s. It is independent of both the storage
backend (supplied through a storage interface) and the HTTP server carrying the traffic, so other Scala projects can
put an S3 front end on their own storage.

The build has three modules: `core`, which holds the server-agnostic HTTP types and the S3 protocol logic and has
no server dependencies; `netty`, an adapter that serves `core` over Netty; and `testkit`, the conformance suite
every storage backend runs against itself, published so other projects can test their backends.

## Accounts and permissions

Every access key belongs to an account (an `AccountId`, 64 hex digits), which the `CredentialProvider` gives with the
secret. Buckets, objects and uploads are owned by accounts, and every operation is checked. By default only a bucket's
owner has access to it; the storage backend may hold grants of read, write or both on a bucket to other accounts.

- Read allows GetObject, HeadObject, GetObjectTagging, GetObjectAttributes, ListObjects, ListObjectVersions,
  HeadBucket and reading a copy's source. Write allows PutObject, the multipart writes and ListParts, PutObjectTagging,
  DeleteObjectTagging, the deletes and writing a copy's target. It does not include read. Either allows
  ListMultipartUploads, GetBucketLocation, GetBucketVersioning and GetObjectLockConfiguration. Who may
  [lock](#object-lock) versions and see their locks is said there
- DeleteBucket, PutBucketVersioning, deleting an object's [version](#versioning) by its id, the ACL calls, the
  [CORS](#cors) and [lifecycle](#lifecycle-rules) calls and those on a bucket's [policy, public access block and Object
  Ownership](#public-reads) are the owner's alone. Every account may create buckets, and lists its own
- Refused is `403 AccessDenied` (per key in DeleteObjects); a missing bucket is `NoSuchBucket` for every account.
  `x-amz-expected-bucket-owner` and `x-amz-source-expected-bucket-owner` are honoured
- The check comes before anything about the bucket's content, and before the request's body is read, except that
  CompleteMultipartUpload and DeleteObjects read their own XML body first: the backend call needs it
- As on AWS, a write with `If-Match` needs read as well as write, and so does a delete with `If-Match` of an ETag, or
  with a size or a date to match. `If-None-Match: *`, and a delete with `If-Match: *`, need only write
- A caller who may read but not list is told `403 AccessDenied` of a missing key, not `404 NoSuchKey`, as on AWS. Only a
  policy can give the one without the other

There are no users within accounts. A bucket is private until its owner opens it to [public reads](#public-reads), with
a policy or, once ACLs are turned on, with [ACLs](#acls); without a signature nothing else is served but CORS
preflights.

A backend is handed the check with each request, as `authorize`, and calls it on the access of the bucket (owner,
grants, ACL, Object Ownership, and what its policy and public access block say) as just read; `StorageBackend`'s
scaladoc states the contract.

## Public reads

The owner of a bucket can let anyone read it without a key, with a bucket policy. A new bucket has a public access block
that refuses such policies, as on AWS, so lift that first. To let everyone read every object of `photos`, in
`policy.json`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::photos/*"
    }
  ]
}
```

```
aws s3api delete-public-access-block --endpoint-url http://127.0.0.1:9000 --bucket photos
aws s3api put-bucket-policy --endpoint-url http://127.0.0.1:9000 --bucket photos --policy file://policy.json
curl http://127.0.0.1:9000/photos/cat.jpg
```

- For a part of the bucket, end the resource in a prefix: `arn:aws:s3:::photos/public/*`
- To let everyone list it too, add a statement with `s3:ListBucket` on `arn:aws:s3:::photos` (without `/*`). It may have
  the condition `{"StringLike": {"s3:prefix": "public/*"}}`, which allows only listings whose `prefix` matches, or
  `{"StringEquals": {"s3:prefix": "public/"}}`, which allows only listings with exactly that `prefix`. A `*` or `?` in
  `StringEquals`, where AWS takes it literally, is refused
- Without a key, asking for an object that does not exist is answered `404` only where the policy allows a listing with
  that very object key as its `prefix`, else `403`
- `s3:GetObjectTagging` and `s3:GetObjectAttributes` on keys let everyone read
  [tags and attributes](#tags-and-attributes), which `s3:GetObject` alone does not; attributes need `s3:GetObject` too
- `s3:GetObject`, `s3:GetObjectTagging`, `s3:GetObjectAttributes`, `s3:ListBucket` and `s3:GetBucketLocation` for
  everyone, on literal names and prefixes, are all that is taken. A policy with anything else is refused whole:
  `501 NotImplemented` for what AWS would take (`Deny`, named accounts, other actions and conditions),
  `400 MalformedPolicy` for what is wrong. A policy is at most 20 KB
- To close the bucket, delete the policy (`delete-bucket-policy`), or suspend it with `put-public-access-block` and
  `RestrictPublicBuckets=true`. Either holds from the next request. `BlockPublicPolicy=true` only refuses new policies;
  one already there stays in force
- Without a key only GetObject, HeadObject, GetObjectTagging, GetObjectAttributes, ListObjects, HeadBucket and
  GetBucketLocation can be asked for. What is wrong with such a read itself, a `response-*` override included, is
  answered first (`400`). Everything else but CORS preflights is `403 AccessDenied`, whether or not the bucket exists;
  so is a read whose URL makes no valid request (a key over 1024 bytes, a malformed escape)
- Anyone can find out whether a bucket of a given name exists, public or not: an unsigned read is `403` for a private
  one and `404 NoSuchBucket` for a missing one
- The rate of unsigned requests is not limited: put a proxy in front for that
- MinIO's `mc anonymous set download` works on a bucket, or a prefix of it, once the block is lifted (`mc` cannot lift
  it). A prefix without a slash at its end covers every key that starts with it: `photos` also opens `photos-private/`,
  so give `photos/`. Everyone may then list that very prefix only, not a longer one such as `photos/2026/`,
  so an object missing under it is `403`. `mc anonymous set private` on a bucket leaves what was opened by prefix
- A backend keeps both with `putBucketPolicy`, `putPublicAccessBlock` and their gets and deletes. Without them no bucket
  can be opened

## ACLs

A new bucket has ACLs off (`BucketOwnerEnforced`), as on AWS: GetBucketAcl and GetObjectAcl answer the owner with
`FULL_CONTROL`, and only `private` is accepted, or `bucket-owner-full-control` on an object, which gives the same. Turn
them on with `put-bucket-ownership-controls` (`ObjectWriter` or `BucketOwnerPreferred`), and lift the public access
block to make things public:

```
aws s3api put-bucket-ownership-controls --endpoint-url http://127.0.0.1:9000 --bucket photos \
  --ownership-controls 'Rules=[{ObjectOwnership=ObjectWriter}]'
aws s3api delete-public-access-block --endpoint-url http://127.0.0.1:9000 --bucket photos
aws s3api put-object-acl --endpoint-url http://127.0.0.1:9000 --bucket photos --key cat.jpg --acl public-read
```

- `public-read` lets everyone, `authenticated-read` every account: on an object, read it; on a bucket, list it. A
  bucket's ACL does not open its objects
- Set them by `x-amz-acl` on CreateBucket (`private` only, as a new bucket is blocked), PutObject, CopyObject and
  CreateMultipartUpload, or by PutBucketAcl and PutObjectAcl. A write without it makes a private object
- Only the bucket's owner may set or read ACLs; a public one on a write needs that too, not just a write grant
- To close: put `private`, or `IgnorePublicAcls=true`, or `BucketOwnerEnforced` (the bucket's ACL must be private).
  Each holds from the next request. `BlockPublicAcls=true` only refuses new public ACLs
- Under `BucketOwnerPreferred` an object written with `bucket-owner-full-control` shows the bucket's owner as its owner
- `public-read-write`, other canned ACLs, `x-amz-grant-*` and grants to named accounts are `501 NotImplemented`
- A backend keeps them with `putBucketOwnership`, `putBucketAcl`, `putObjectAcl`, the ACL each write carries, and the
  other calls of `StorageBackend`'s scaladoc

## Tags and attributes

PutObject, CreateMultipartUpload and CopyObject (`x-amz-tagging-directive: REPLACE`) take tags in `x-amz-tagging`, and
GetObjectTagging, PutObjectTagging and DeleteObjectTagging read, replace and remove them without touching the data, ETag
or last-modified. GET and HEAD count them in `x-amz-tagging-count`.

- At most 10 tags, a key of 1 to 128 bytes of UTF-8 and a value of 0 to 256, where AWS counts characters. No key twice
  or starting with `aws:`
- Sending tags needs the right to tag as well as to write. A copy takes the source's tags only for a caller who may read
  them, else `403`
- Without that right the count is left out. A public ACL gives reading an object, not its tags or attributes
- Tags on buckets, in POST uploads and in policy conditions are not served

GetObjectAttributes answers an object's ETag (without quotes), checksum, size, storage class and parts without its data,
for those who may read the object and its attributes. Parts are listed for any multipart object, numbered by their
places in it: an upload of parts 1, 3 and 7 shows 1, 2 and 3.

A backend keeps tags from what each write carries, changes them with `putObjectTags` and lists parts with
`listObjectParts`. Without the former, PutObjectTagging and DeleteObjectTagging are `NotImplemented`; without the
latter, so is a GetObjectAttributes that asks for `ObjectParts`, and only that. A backend that does not keep tags must
itself refuse every write that carries any (`NotImplemented`): nothing else does, and they would be lost silently.

## Conditional writes and deletes

PutObject and CompleteMultipartUpload take `If-Match` (an ETag or `*`) and `If-None-Match: *`; DeleteObject takes
`If-Match`, `x-amz-if-match-last-modified-time` and `x-amz-if-match-size`, and DeleteObjects the `ETag`,
`LastModifiedTime` and `Size` of each `Object`. A condition that does not hold is `412 PreconditionFailed`
(`404 NoSuchKey` for `If-Match` on a write with no object; a delete of a missing key succeeds, but one over a current
delete marker fails every condition, `If-Match: *` too). The backend judges them: `WritePrecondition.check` when it
commits a write, `DeleteCondition.check` when it removes an object.

Refused with `NotImplemented`: `If-None-Match` with an ETag and `If-Unmodified-Since` on PutObject and
CompleteMultipartUpload; `If-None-Match` and `If-Unmodified-Since` on DeleteObject. Ignored: `If-Modified-Since` on
these three, and every condition header on DeleteObjects (whose conditions are in its XML), CreateMultipartUpload and
UploadPart.

A client that repeats a conditional PutObject it had already won, its answer lost say, gets `412`: the object it wrote
now fails the condition (unless that object meets it, as any does `If-Match: *`). It can read the object back and
compare. A repeated CompleteMultipartUpload answers the object it made, while the key still holds it.

## Versioning

A bucket can keep every version of its objects, so that an overwrite or a delete loses nothing. The owner turns it on
with PutBucketVersioning (`Enabled`), and can only suspend it again (`Suspended`); GetBucketVersioning answers an empty
document for a bucket whose versioning was never set.

```
aws s3api put-bucket-versioning --endpoint-url http://127.0.0.1:9000 --bucket photos \
  --versioning-configuration Status=Enabled
aws s3api list-object-versions --endpoint-url http://127.0.0.1:9000 --bucket photos
```

- While `Enabled`, a write makes a new version with an id of 32 hex digits, and a DELETE without a `versionId` makes a
  delete marker, over which the object is `404 NoSuchKey`. While `Suspended`, both make the `null` version, which
  replaces the one the key had; other versions stay
- `versionId` is taken by GET, HEAD, DELETE, the tagging and ACL calls, GetObjectAttributes, DeleteObjects and
  `x-amz-copy-source`. Copying an old version onto its own key restores it
- `x-amz-version-id` goes on what reads or writes a version in a bucket whose versioning was set, but not on a
  PutObject, CopyObject or CompleteMultipartUpload while it is `Suspended`. UploadPartCopy's
  `x-amz-copy-source-version-id` is not sent once the answer has begun with the [keep-alive](#uploadpartcopy) `200`
- Rights: reading versions and listing them need read, changing a version's tags write. Deleting a version by its
  `versionId`, which removes it for good, is the owner's alone, as are the ACL of a version and the setting. A grant of
  write thus overwrites and deletes, but destroys no version that has an id; the `null` version it can replace, while
  versioning is `Suspended` or was never set. Naming it, `versionId=null`, is the owner's too, also in a bucket whose
  versioning was never set, where the same delete without the `versionId` needs only write
- A policy or a bucket ACL that lets everyone read or list does not cover old versions. A version's own ACL gives
  reading it, as an object's does
- DeleteBucket needs every version and delete marker gone
- MFA delete is `NotImplemented`. Replication is not served
- A backend implements it with `getBucketVersioning`, `putBucketVersioning`, `listObjectVersions` and the `versionId` of
  its requests. Without them versioning cannot be turned on, and a backend that keeps no versions must itself refuse
  every `versionId` (`NotImplemented`): the core passes each on as sent

## Object Lock

A bucket with Object Lock refuses to destroy a version while its retention or its legal hold protects it. CreateBucket
with `x-amz-bucket-object-lock-enabled: true` makes one, its versioning `Enabled`; PutObjectLockConfiguration turns it
on in a bucket whose versioning is `Enabled`. CreateBucket with that header for a bucket of your own that has no Object
Lock is `409 BucketAlreadyOwnedByYou`, also in `us-east-1`. Nothing turns it off, and versioning can no longer be
suspended (`409 InvalidBucketState`).

```
aws s3api create-bucket --endpoint-url http://127.0.0.1:9000 --bucket backups --object-lock-enabled-for-bucket
aws s3api put-object-lock-configuration --endpoint-url http://127.0.0.1:9000 --bucket backups \
  --object-lock-configuration \
  '{"ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 30}}}'
```

- A retention has a mode and a date. `GOVERNANCE` gives way to a request that sends `x-amz-bypass-governance-retention:
  true` and has the right to; `COMPLIANCE` to none. A legal hold, `ON` or `OFF`, has no date, and no bypass
- PutObject, CopyObject and CreateMultipartUpload set them with `x-amz-object-lock-mode`,
  `x-amz-object-lock-retain-until-date` and `x-amz-object-lock-legal-hold`; PutObjectRetention and PutObjectLegalHold
  set them later, on the current version or the `versionId` named. A write that names no retention gets the bucket's
  default (`Days` of 24 hours, or calendar `Years`), counted from the version's last-modified time, for a multipart
  upload from its completion. A copy never takes its source's lock
- A retention in force can be made longer by whoever may set one. To shorten governance, or turn it into compliance,
  needs the bypass; compliance can be neither shortened nor turned into governance. None can be removed (AWS lets a
  bypass do that): once its date has passed it can be replaced
- GET and HEAD show the retention and the hold in the same three headers, each to those who may see it, and
  GetObjectRetention and GetObjectLegalHold answer them as documents, also once the date has passed or the hold is
  `OFF`. What a version never had is `404 NoSuchObjectLockConfiguration`
- A DELETE by `versionId` of a protected version is `403 AccessDenied`; in DeleteObjects it is that version's own
  error. A DELETE without one puts its delete marker as ever, and markers are never protected. Lifecycle runs pass over
  protected versions
- Rights: the owner and a grant of write may set a retention and put a hold on any version; only the owner may lift a
  hold (a `PUT ?legal-hold` with `OFF`), bypass governance and set the bucket's configuration. The owner and a grant of
  read see a version's lock, the owner and any grant the configuration. The bypass header of someone without the right
  counts as not sent
- A date that is not in the future, a mode without a date or the reverse, and a value that is none are `400
  InvalidArgument`, and so is an `x-amz-bucket-object-lock-enabled` that is neither `true` nor `false`: whoever sends it
  may take the bucket for one that locks. A lock asked for in a bucket without Object Lock is `400 InvalidRequest`
- A backend keeps locks with `putObjectLockConfiguration`, `putObjectRetention`, `putObjectLegalHold`, the lock that
  each write carries and the `bypassGovernance` of each delete, and judges with `ObjectLockRules`. One that keeps none
  must itself refuse a bucket or a write that asks for a lock (`NotImplemented`), or it would be lost silently

## CopyObject

A `PUT` with `x-amz-copy-source` copies an object, within a bucket or between buckets, onto itself included (with
`x-amz-metadata-directive: REPLACE`). The copy keeps the source's ETag, checksum and parts, also for a multipart
object, where AWS would give it a new ETag. The source may be up to 5 GiB. The `x-amz-copy-source-if-*` conditions fail
with `412`, and `If-Match` and `If-None-Match: *` apply to the object replaced, as on PUT. Refused with
`NotImplemented`: what PutObject refuses, the source's encryption headers, `x-amz-copy-source-range`,
and an `x-amz-checksum-algorithm` other than that of the source's own full-object checksum (another would mean reading
the data).

A backend implements it with `StorageBackend.copyObject`; without it, the answer is `NotImplemented`.

## UploadPartCopy

A `PUT` with `x-amz-copy-source` and an `uploadId` fills a part of a multipart upload from an object, or from the range
of it in `x-amz-copy-source-range` (`bytes=first-last`, wholly inside the object, else `416`), up to 5 GiB. It copies
objects over 5 GiB, and managed copies use it over their multipart threshold: 8 MB by default in boto3's `copy()` and in
`aws s3 cp`, `mv` and `sync` between buckets. A range of a small source is allowed, which AWS refuses. The part's
checksum is computed from the bytes copied. `StorageBackend.uploadPartCopy` has a default over `getObject` and
`uploadPart`, which a backend may override.

A copy that takes over 10 s is answered `200` at once, with a space every 10 s until its result is known, as S3 does, so
that the client does not time out. A failure after that is an `Error` document in the `200`, which the AWS SDKs look for.

AWS CLI 2 carries a source's [tags](#tags-and-attributes) over itself: it reads them with GetObjectTagging and sends
them with CreateMultipartUpload. s3fs renames files over 512 MiB with UploadPartCopy, but its versions 1.96 and 1.97
fail to on any server when the copy has more than one part (s3fs-fuse issue 2989).

## Testing a backend

`testkit`'s `StorageBackendConformance` is a ScalaTest `AsyncFunSuite` trait holding the behaviour every
`StorageBackend` must have. Mix it into a suite and supply `backend`. The tests use fresh bucket names and accounts,
so one backend can serve all of them. Supply also `setGrants`, which the permission tests use to give an account rights
on a bucket, and override `newAccount()` if an owner must be an account the backend knows:

```scala
class MyBackendConformanceSuite extends AsyncFunSuite with StorageBackendConformance:
  protected val backend: MyBackend = MyBackend()
  protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]) = backend.grant(bucket, grants)
```

`backend` is read only inside tests, so a suite can instead build one per test in `withFixture`, and override
`settle()` to wait, after each test, for whatever the backend still has running:

```scala
class MyBackendConformanceSuite extends AsyncFunSuite with StorageBackendConformance:
  private var current: MyBackend = null
  protected def backend: MyBackend = current
  protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]) = current.grant(bucket, grants)

  override def withFixture(test: NoArgAsyncTest): FutureOutcome =
    current = MyBackend()
    complete(super.withFixture(test)) lastly { current = null }

  override protected def settle(): Future[Unit] = waitForBackgroundWork()
```

A backend built in stages can mix the area traits one at a time, in order. Each uses only its own operations and
those of the areas before it: `BucketConformance`, `ObjectConformance`, `ListingConformance`,
`MultipartConformance`, `CopyConformance` (for a backend with `copyObject`), `PartCopyConformance`,
`AccessConformance`, `CorsConformance` (for a backend that keeps CORS rules), `PublicAccessConformance` (for one that
keeps policies and public access blocks), `AclConformance` (for one that keeps Object Ownership and ACLs),
`TagConformance` (for one that keeps tags), `AttributesConformance` (for one that lists parts),
`LifecycleConformance` (for one that keeps lifecycle rules; override `runLifecycle` to do a run as of a given time, else
the tests of what a run deletes are cancelled), then `VersioningConformance` (for one that keeps versions; one that
does not overrides `keepsVersions` with false, which cancels those tests and checks instead that it refuses a
`versionId`) and `ObjectLockConformance` (for one that keeps locks too; one that does not overrides `keepsLocks`, which
is `keepsVersions` by default, with the like effect. Some tests wait for a retention to end, `retentionMargin` after
they set it, 2 seconds by default: a backend that is slow to answer needs more). `StorageBackendConformance` has them
all.

The tests never block a thread: each is a `Future` run on the suite's own `ExecutionContext`, so a backend whose
work runs on the test thread passes too. Each test fails after `conformanceTimeout` (30 seconds by default) rather
than hanging the build when its body's future, or `settle()`'s, never completes. (A backend that blocks the test
thread itself cannot be rescued that way.)

## Presigned URLs

Every operation can be called through a presigned URL, which lets someone without keys make the one request a key holder
signed, until it expires (at most 7 days). Only Signature Version 4 is accepted. boto3 signs URLs with the older SigV2
unless told otherwise, so configure it:

```python
import boto3
from botocore.config import Config
s3 = boto3.client("s3", endpoint_url=url, config=Config(signature_version="s3v4"))
s3.generate_presigned_url("get_object", Params={"Bucket": "b", "Key": "k"}, ExpiresIn=3600)
```

- The URL grants what its signer may do at the time it is used. Expiry is checked when the request arrives: a transfer
  under way finishes. A URL also stops working when its key is no longer accepted
- The body of a presigned PUT is not covered by the signature, unless `x-amz-content-sha256` is signed. aws-chunked
  bodies and `x-amz-trailer` are refused
- SDKs move `x-amz-*` headers (metadata, ACL, copy source, expected bucket owner) into the URL's query, and they count
  there as headers. A value given twice must be the same both times
- Checksum parameters in the URL (`x-amz-checksum-*` and `x-amz-sdk-checksum-algorithm`) are all ignored, as AWS is
  reported to: the JavaScript SDK signs an empty body's CRC32 into every PUT URL, so honouring it would fail those
  uploads. The cost: a GET that asks for the checksum in its URL gets none, an upload gets the default CRC64NVME and a
  CopyObject keeps its source's checksum, CompleteMultipartUpload does not check the object's checksum, and
  DeleteObjects needs a `Content-MD5` or `x-amz-checksum-*` header. Checksums sent as signed headers work as ever

## Virtual-hosted addressing

Path-style requests (`s3.example.com/bucket/key`) always work. With `S3Config.baseDomains = Seq("s3.example.com")`
(`StandaloneServer --base-domain s3.example.com`, repeatable), `bucket.s3.example.com/key` addresses the same object.
None is configured by default.

- DNS needs records for both `s3.example.com` and the wildcard `*.s3.example.com`, and a TLS certificate must name both:
  the wildcard does not cover `s3.example.com` itself, which path-style requests and SDK endpoints use. In a
  certificate it covers one label, so use path-style over TLS for buckets with dots in their names
- A proxy in front must pass `Host` on unchanged: it names the bucket and it is signed
- Configure the endpoint's own name. With only `example.com` as a base domain, the host `s3.example.com` is the bucket
  `s3`; with both `example.com` and `s3.example.com`, it is the endpoint
- Hosts that are IP addresses, or below no base domain, are path-style
- boto3 uses path-style with a custom endpoint unless given `Config(s3={"addressing_style": "virtual"})`.
  `bucket.localhost` usually resolves without DNS setup, with `localhost` as a base domain

## CORS

A web page of another origin can use a bucket, above all to upload and download through presigned URLs, once the
bucket has CORS rules that allow it. Rules for uploads from a browser, in `cors.json`:

```json
{
  "CORSRules": [
    {
      "AllowedOrigins": ["https://app.example.com"],
      "AllowedMethods": ["GET", "PUT", "POST", "DELETE"],
      "AllowedHeaders": ["*"],
      "ExposeHeaders": ["ETag"],
      "MaxAgeSeconds": 3000
    }
  ]
}
```

```
aws s3api put-bucket-cors --endpoint-url http://127.0.0.1:9000 --bucket photos --cors-configuration file://cors.json
```

`GET` and `PUT` download and upload; a multipart upload also needs `POST` to start and complete it, `DELETE` to abort
it, and `ETag` exposed, for the page to read each part's.

- PutBucketCors, GetBucketCors and DeleteBucketCors are the bucket owner's alone; no grant allows them. A bucket has at
  most 100 rules, in at most 64 KiB. The first rule that allows the origin, the method and every requested header
  answers
- A rule lets a browser show a page the answer, and decides whether the browser sends a preflighted request at all. It
  gives no right to anything: the request is still signed and checked
- A preflight (`OPTIONS`) is not signed, so anyone can send one, and it reads the bucket's rules from storage, as does
  every request with an `Origin` to a bucket, signed or not
- A bucket that is missing and one without rules are answered alike, but where a backend reads more for a bucket that
  exists they are not answered in the same time, so timing can tell them apart without a key
- A change of the rules applies to every request that begins after it. A browser may hold on to a preflight's answer for
  the rule's `MaxAgeSeconds`
- Errors, refused signatures included, carry the CORS headers too when a rule allows the request, so the page can read
  them
- `Vary` names `Origin` on every response to a request with one, if the bucket has rules; it is absent on a preflight's
  400s and when the lookup of the rules fails. A response to a request
  without an `Origin` has neither `Vary` nor CORS headers, so a URL loaded both ways (by an `<img>` and by `fetch`,
  say) can be cached without CORS headers and then be refused by the browser. Load it one way only
- A backend keeps the rules with `getBucketCors`, `putBucketCors` and `deleteBucketCors`. Without them a bucket has
  none, and PutBucketCors and DeleteBucketCors are `NotImplemented`

## Lifecycle rules

A bucket's rules say which objects expire and which unfinished multipart uploads are given up.
PutBucketLifecycleConfiguration, GetBucketLifecycleConfiguration and DeleteBucketLifecycle are the bucket owner's alone.
To expire logs after 30 days, and abort uploads left unfinished for 7, in `lifecycle.json`:

```json
{
  "Rules": [
    {"ID": "logs", "Filter": {"Prefix": "logs/"}, "Status": "Enabled", "Expiration": {"Days": 30}},
    {"ID": "uploads", "Filter": {}, "Status": "Enabled",
     "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}}
  ]
}
```

```
aws s3api put-bucket-lifecycle-configuration --endpoint-url http://127.0.0.1:9000 --bucket photos \
  --lifecycle-configuration file://lifecycle.json
```

- PUT replaces all rules: at most 1,000, in at most 512 KiB. A rule without an `ID` gets a random one
- An object expires by `Days` since it was last written, rounded up to the next midnight UTC, or on a `Date`, which is
  midnight UTC. A filter takes a prefix, tags and sizes (`ObjectSizeGreaterThan`, `ObjectSizeLessThan`), several of
  them inside `And`; an empty one means every object
- `AbortIncompleteMultipartUpload` goes by the upload's key and age, so it takes no tag or size
- GET, HEAD, PutObject, CopyObject and CompleteMultipartUpload answer `x-amz-expiration` if a rule would expire the
  object: `expiry-date="Fri, 23 Dec 2012 00:00:00 GMT", rule-id="logs"`, the id URL-encoded
- With [versioning](#versioning), `Expiration` by `Days` or `Date` deletes the current object as a DELETE does, so it
  makes a delete marker while `Enabled`. `NoncurrentVersionExpiration` removes a version once `NoncurrentDays` have
  passed since it stopped being current (its age counts from then, not from its write), keeping the newest
  `NewerNoncurrentVersions` (1 to 100) of those no longer current. A delete marker with no version under it goes by
  `ExpiredObjectDeleteMarker`, or by `Days` or `Date` as an object. `x-amz-expiration` is for current versions only
- Refused: `Transition` and `NoncurrentVersionTransition` (`501 NotImplemented`: there is one storage class); a `Filter`
  with several elements outside `And`, an element that is not known and an XML attribute (`MalformedXML`), so that no
  rule matches more than its writer meant. `x-amz-abort-date` and `x-amz-abort-rule-id` are not sent
- The backend carries the rules out, in the background, with `getBucketLifecycle`, `putBucketLifecycle` and
  `deleteBucketLifecycle`, judging with `LifecycleConfiguration`. Without them a bucket has none, and PUT and DELETE are
  `NotImplemented`

## Running against real clients

The `netty` module includes a standalone server over the in-memory backend, for trying clients against. Its data
lives in memory and is lost when it exits:

```
sbt "netty/runMain io.github.aspen_ddp.asyncs3.netty.StandaloneServer --port 9000 --key AKID:SECRET"
```

It prints `listening on 127.0.0.1:9000` once ready. `--key ACCESS:SECRET` may be repeated; `--host` and `--region`
(default `us-east-1`), `--base-domain D` and `--lifecycle-day SECONDS` are optional. It runs lifecycle rules 96 times a
day, at most once a second; `--lifecycle-day`, for tests, shortens the day those runs go by (the `x-amz-expiration`
header still counts days of 24 hours). Each key has an account of its own, whose id is the SHA-256 of the access key id
in hex. Requests are signed with SigV4.

Smoke scripts start the server on a free port, run a client through bucket, object, multipart and listing operations,
and stop the server however they end. Each prints `PASS <client>`, or `SKIP` with exit status 77 when its client is not
installed. The AWS CLI script falls back to `uvx --from awscli aws` (AWS CLI 1, with which it does not check that a
copy in parts carries tags over), and the boto3 one runs in a `uv` environment and
also tries tags, attributes, lifecycle rules, presigned URLs, path-style and virtual-hosted (a server given as
`S3_ENDPOINT` needs `localhost` as a base domain for it), CORS rules with the preflights and requests of an allowed and
another origin, and public reads by policy and by ACL. `mc` is the MinIO Client (its last open-source release, from
github.com/minio/mc); its script also makes a bucket public and private again, and needs `curl`. The s3fs and
mountpoint-s3 scripts mount a bucket with FUSE, work through files, and unmount on exit; they write, read, overwrite and
delete files. The s3fs one also renames, chmods and touches them, which s3fs does with CopyObject (Mountpoint refuses
these). The registry one runs a Docker registry (`docker-registry`, 2.8, or `registry`) with its `s3` storage driver on
the server, pushes and pulls an image with `skopeo`, and follows a blob download's redirect to its presigned URL; it
needs `uv` to make and remove its bucket. The rclone and `mc` ones also go through versioning: rclone reads old versions
with `--s3-versions` (it cannot turn versioning on, so `curl` does), and `mc` turns it on and undoes a delete.
The `mc` one also makes a bucket with Object Lock, and removes a version only once its hold is lifted and governance
bypassed.

Seven scripts take an application through its life cycle with small data. All need `uv`, which fetches the Python
clients (at fixed versions, but for boto3), and each makes and removes a bucket of its own:

- `duckdb`: a partitioned Parquet dataset and a multipart file written with `COPY`, read back with globs and filters
- `pyarrow`: the same through PyArrow's S3 filesystem, and directories and files moved and deleted
- `delta`: a Delta table (delta-rs) to which eight processes append at once, protected by conditional PUTs alone, then
  deletes, compaction, an old version and a vacuum
- `iceberg`: PyIceberg with an SQLite catalog: deletes, a new column, an old snapshot, expiry, and a drop with files
- `spark`: Spark over `s3a`, with the committer that renames and with the "magic" one, and a partition overwritten. It
  needs Java 21 or 17 (`SPARK_JAVA_HOME`, or in `/usr/lib/jvm`), and first fetches about 700 MB of jars into Ivy's cache
- `loki`: lines read back by a Loki that starts with an empty disk, compaction and retention. Needs `loki`; takes about
  100 s, as Loki deletes chunks once a minute
- `thanos`: a block from a Prometheus sidecar and twelve older ones, queried through a store gateway, compacted and
  removed by retention. Needs `thanos`, `prometheus` and `promtool`

```
scripts/smoke/aws-cli.sh
scripts/smoke/boto3.sh
scripts/smoke/rclone.sh
scripts/smoke/restic.sh
scripts/smoke/mc.sh
scripts/smoke/s3fs.sh
scripts/smoke/mountpoint-s3.sh
scripts/smoke/registry.sh
scripts/smoke/duckdb.sh
scripts/smoke/pyarrow.sh
scripts/smoke/delta.sh
scripts/smoke/iceberg.sh
scripts/smoke/spark.sh
scripts/smoke/loki.sh
scripts/smoke/thanos.sh
```

`scripts/s3-tests/run.sh` runs `test_s3.py` and `test_headers.py` from
[ceph/s3-tests](https://github.com/ceph/s3-tests). It needs `uv` and a checkout at `../ceph/src/test/rgw/s3-tests`
(or `S3TESTS_DIR`). A day of a lifecycle rule lasts `S3TESTS_LC_DAY` seconds in the run (default 10). It asks the server
for the account id of each of its keys, then writes `target/s3-tests/junit.xml` and compares it with
`scripts/s3-tests/phase1-pass-list.txt`, `phase2-pass-list.txt` (conditional writes and deletes, CopyObject and what
followed them) and `phase3-pass-list.txt` (versioning and Object Lock), as one list: it fails only if a listed test did
not pass, and names the tests that pass but are not listed yet. To add them to the Phase 3 list, run

```
python3 -I scripts/s3-tests/report.py --junit target/s3-tests/junit.xml \
  --pass-list scripts/s3-tests/phase1-pass-list.txt --pass-list scripts/s3-tests/phase2-pass-list.txt \
  --pass-list scripts/s3-tests/phase3-pass-list.txt --update
```

(it only adds, to the last list given; a test is removed from a list by hand).

With `S3_ENDPOINT=http://host:port` set, the smoke scripts
and `run.sh` run against that server instead of starting one (it must know the keys in `scripts/lib/keys.sh`), and
`S3TESTS_EXCEPTIONS=<file>` (lines `node-id  # reason`) excludes pass-listed tests that are known gaps of it.

As of 2026-12-30, 521 of 998 tests pass (52.2%). Most failures are features outside Phase 1 (public writes
and per-user ACLs, policies that do more than allow everyone to read, encryption, POST uploads, SigV2); the
remaining Phase 1 failures, each kept for a recorded reason, are in `Backlog.txt`.
Extra arguments go to pytest, e.g. `scripts/s3-tests/run.sh -k bucket_list`; such a partial run checks only the
listed tests it ran.
