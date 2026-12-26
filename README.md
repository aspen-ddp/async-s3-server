# async-s3-server

A Scala 3 library that implements the S3 protocol on top of Scala `Future`s. It is independent of both the storage
backend (supplied through a storage interface) and the HTTP server carrying the traffic, so other Scala projects can
put an S3 front end on their own storage.

The build has three modules: `core`, which holds the server-agnostic HTTP types and the S3 protocol logic and has
no server dependencies; `netty`, an adapter that serves `core` over Netty; and `testkit`, the conformance suite
every storage backend runs against itself, published so other projects can test their backends.

## Conditional writes and deletes

PutObject and CompleteMultipartUpload take `If-Match` (an ETag or `*`) and `If-None-Match: *`; DeleteObject takes
`If-Match`, `x-amz-if-match-last-modified-time` and `x-amz-if-match-size`, and DeleteObjects the `ETag`,
`LastModifiedTime` and `Size` of each `Object`. A condition that does not hold is `412 PreconditionFailed`
(`404 NoSuchKey` for `If-Match` on a write with no object; a delete of a missing key succeeds). The backend judges
them: `WritePrecondition.check` when it commits a write, `DeleteCondition.check` when it removes an object.

Refused with `NotImplemented`: `If-None-Match` with an ETag and `If-Unmodified-Since` on PutObject and
CompleteMultipartUpload; `If-None-Match` and `If-Unmodified-Since` on DeleteObject. Ignored: `If-Modified-Since` on
these three, and every condition header on DeleteObjects (whose conditions are in its XML), CreateMultipartUpload and
UploadPart.

A client that repeats a conditional PutObject it had already won, its answer lost say, gets `412`: the object it wrote
now fails the condition (unless that object meets it, as any does `If-Match: *`). It can read the object back and
compare. A repeated CompleteMultipartUpload answers the object it made, while the key still holds it.

## CopyObject

A `PUT` with `x-amz-copy-source` copies an object, within a bucket or between buckets, onto itself included (with
`x-amz-metadata-directive: REPLACE`). The copy keeps the source's ETag, checksum and parts, also for a multipart
object, where AWS would give it a new ETag. The source may be up to 5 GiB. The `x-amz-copy-source-if-*` conditions fail
with `412`, and `If-Match` and `If-None-Match: *` apply to the object replaced, as on PUT. Refused with
`NotImplemented`: what PutObject refuses, tag replacement, the source's encryption headers, `x-amz-copy-source-range`,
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

AWS CLI 2 asks for the source's tags first, so `GET ?tagging` answers an empty `TagSet` for an object that exists;
setting tags is `NotImplemented`. s3fs renames files over 512 MiB with UploadPartCopy, but its versions 1.96 and 1.97
fail to on any server when the copy has more than one part (s3fs-fuse issue 2989).

## Testing a backend

`testkit`'s `StorageBackendConformance` is a ScalaTest `AsyncFunSuite` trait holding the behaviour every
`StorageBackend` must have. Mix it into a suite and supply `backend`. The tests use fresh bucket names and accounts,
so one backend can serve all of them:

```scala
class MyBackendConformanceSuite extends AsyncFunSuite with StorageBackendConformance:
  protected val backend = MyBackend()
```

`backend` is read only inside tests, so a suite can instead build one per test in `withFixture`, and override
`settle()` to wait, after each test, for whatever the backend still has running:

```scala
class MyBackendConformanceSuite extends AsyncFunSuite with StorageBackendConformance:
  private var current: StorageBackend = null
  protected def backend: StorageBackend = current

  override def withFixture(test: NoArgAsyncTest): FutureOutcome =
    current = MyBackend()
    complete(super.withFixture(test)) lastly { current = null }

  override protected def settle(): Future[Unit] = waitForBackgroundWork()
```

A backend built in stages can mix the area traits one at a time, in order. Each uses only its own operations and
those of the areas before it: `BucketConformance`, `ObjectConformance`, `ListingConformance`,
`MultipartConformance`, then `CopyConformance` (for a backend with `copyObject`).

The tests never block a thread: each is a `Future` run on the suite's own `ExecutionContext`, so a backend whose
work runs on the test thread passes too. Each test fails after `conformanceTimeout` (30 seconds by default) rather
than hanging the build when its body's future, or `settle()`'s, never completes. (A backend that blocks the test
thread itself cannot be rescued that way.)

## Running against real clients

The `netty` module includes a standalone server over the in-memory backend, for trying clients against. Its data
lives in memory and is lost when it exits:

```
sbt "netty/runMain io.github.aspen_ddp.asyncs3.netty.StandaloneServer --port 9000 --key AKID:SECRET"
```

It prints `listening on 127.0.0.1:9000` once ready. `--key ACCESS:SECRET` may be repeated; `--host` and `--region`
(default `us-east-1`) are optional. Requests are path-style and signed with SigV4.

Smoke scripts start the server on a free port, run a client through bucket, object, multipart and listing
operations, and stop the server however they end. Each prints `PASS <client>`, or `SKIP` with exit status 77 when its
client is not installed. The AWS CLI script falls back to `uvx --from awscli aws`, and the boto3 one runs in a `uv`
environment. `mc` is the MinIO Client (its last open-source release, from github.com/minio/mc). The s3fs and
mountpoint-s3 scripts mount a bucket with FUSE, work through files, and unmount on exit; they write, read, overwrite
and delete files. The s3fs one also renames, chmods and touches them, which s3fs does with CopyObject (Mountpoint
refuses these).

```
scripts/smoke/aws-cli.sh
scripts/smoke/boto3.sh
scripts/smoke/rclone.sh
scripts/smoke/restic.sh
scripts/smoke/mc.sh
scripts/smoke/s3fs.sh
scripts/smoke/mountpoint-s3.sh
```

`scripts/s3-tests/run.sh` runs `test_s3.py` and `test_headers.py` from
[ceph/s3-tests](https://github.com/ceph/s3-tests). It needs `uv` and a checkout at `../ceph/src/test/rgw/s3-tests`
(or `S3TESTS_DIR`). It writes `target/s3-tests/junit.xml` and compares it with
`scripts/s3-tests/phase1-pass-list.txt` and `phase2-pass-list.txt` (conditional writes and deletes, CopyObject), as one
list: it fails only if a listed test did not pass, and names the tests that pass but are not listed yet. To add them to
the Phase 2 list, run

```
python3 -I scripts/s3-tests/report.py --junit target/s3-tests/junit.xml \
  --pass-list scripts/s3-tests/phase1-pass-list.txt --pass-list scripts/s3-tests/phase2-pass-list.txt --update
```

(it only adds, to the last list given; a test is removed from a list by hand).

With `S3_ENDPOINT=http://host:port` set, the smoke scripts
and `run.sh` run against that server instead of starting one (it must know the keys in `scripts/lib/keys.sh`), and
`S3TESTS_EXCEPTIONS=<file>` (lines `node-id  # reason`) excludes pass-listed tests that are known gaps of it.

As of 2026-12-25, 281 of 998
tests pass (28.2%). Most failures are features outside Phase 1 (versioning, ACLs and policies, Object Lock,
encryption, POST uploads, SigV2, presigned URLs); the remaining Phase 1 failures, each kept
for a recorded reason, are in `Backlog.txt`.
Extra arguments go to pytest, e.g. `scripts/s3-tests/run.sh -k bucket_list`; such a partial run checks only the
listed tests it ran.
