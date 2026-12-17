# L10 Backend Conformance Suite Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the testkit conformance suite one that amoeba-s3 can run against the Aspen backend inside Aspen's
`IntegrationTestSuite`, area by area as the backend grows, and document how.

**Architecture:**
- **Async, never blocking.** Aspen's `IntegrationTestSuite` (`../aspen/src/test/scala/io/github/aspen_ddp/aspen/
  IntegrationTestSuite.scala`) is an `AsyncFunSuite` that builds a fresh `TestNetwork` per test in `withFixture`,
  and its lockstep hosts drain their events on the test thread, through the suite's serial `ExecutionContext`.
  A test that blocks that thread (`Await`, `Thread.sleep`) deadlocks the backend. So every conformance test
  returns a `Future[Assertion]` built only from `map`/`flatMap`, and runs on the suite's own `executionContext`.
- **One trait per area.** The Aspen backend lands in stages (A2 buckets, A3/A4 objects, A5 listing, A6 multipart).
  So the suite is split into `BucketConformance`, `ObjectConformance`, `ListingConformance` and
  `MultipartConformance`, over a shared `ConformanceSupport`. `StorageBackendConformance` mixes all four. Each area
  uses only its own operations and those of earlier areas.
- **Per-test backends.** `backend` is a `def` read only inside test bodies, so a suite may build a new backend per
  test in `withFixture`. A `settle()` hook runs after each test, which Aspen overrides with
  `waitForTransactionsToComplete()`. A per-test timeout fails a hung test instead of hanging the build.
- **Proved here, without Aspen.** Three test-only runners prove it:
  - **Shared:** one `InMemoryBackend` on the global pool serves every test, which shows the tests' unique names
    keep them apart.
  - **Per-test:** a fresh `InMemoryBackend` per test, on the suite's serial context, in a stub with
    `IntegrationTestSuite`'s members and `Matchers`. It catches blocking code and name clashes at compile time.
  - **Staged:** a wrapper backend that refuses every operation past one area, which shows the areas stand alone.

**Tech Stack:** Scala 3.7.3 (quiet syntax), sbt, ScalaTest 3.2.18 (`AsyncFunSuiteLike`).

**Spec:** `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md`.
- **Chunk L10:** "The testkit suite gathered from L5-L9's backend-level tests, run against the in-memory backend.
  (Grow it in each of L5-L9; L10 makes it reusable and documented)".
- **Modules:** testkit is "Published, so amoeba-s3 runs it against the Aspen backend".
- **Validation:** "The testkit conformance suite run by every backend (in-memory in async-s3-server, Aspen in
  amoeba-s3 using Aspen's `IntegrationTestSuite` / `TestNetwork` fixtures and `PinAudit`)".
- **Conventions:** `CLAUDE.md`.

## Global Constraints

- Scala `3.7.3`, quiet syntax, `scalacOptions ++= Seq("-feature", "-deprecation")`; packages under
  `io.github.aspen_ddp.asyncs3`; no warnings
- testkit depends on `core` only, with ScalaTest in compile scope (it is published for amoeba-s3)
- Concurrency is `scala.concurrent.Future` with an explicitly supplied `ExecutionContext`
- No conformance test or helper blocks a thread: no `Await`, `Thread.sleep`, latch or `synchronized` wait
- Every conformance test keeps its current name and assertions; only the plumbing changes, except where a
  Decision below says otherwise
- Work on `main`; run `sbt test` (all modules) before each commit

## Decisions (rulings made while planning)

**`ConformanceSupport`**
- **Declaration:** `trait ConformanceSupport extends AsyncFunSuiteLike` in
  `testkit/.../testkit/ConformanceSupport.scala`. Test code uses the suite's implicit `executionContext`, not
  `ExecutionContext.global`.
- **Overridable members:**
  - `protected def backend: StorageBackend`. Read only inside test bodies, so a backend may be built per test.
  - `protected def settle(): Future[Unit] = Future.unit`. Runs after every test body, whether it passed or failed.
  - `protected def conformanceTimeout: FiniteDuration = 30.seconds`.
- **Registering a test:** `protected def conformance(name: String)(body: => Future[Assertion]): Unit` registers
  `test(name)`. It runs `body` under `Conformance.timed(name, conformanceTimeout)`, then `settle()`. The outcome:
  - the body's failure, if it failed;
  - else `settle()`'s failure, if it failed;
  - else the body's assertion.

  An exception thrown while building `body` counts as a body failure.
- **`object Conformance`:** has `def timed[T](what: String, limit: FiniteDuration)(f: Future[T])(using
  ExecutionContext): Future[T]`. It fails with `java.util.concurrent.TimeoutException(s"$what did not complete
  within $limit")`, scheduled on one daemon-thread `ScheduledExecutorService` held by the object. It cancels the
  scheduled task when `f` completes first.
- **Helpers:** these keep their current names and meanings, async now:
  - `uniqueBucket()` and `uniqueOwner()`;
  - `failure[E <: S3Error](f: Future[?]): Future[E]`, whose test fails if `f` succeeds or fails with another
    type;
  - `newBucket(): Future[String]`, `digestsOf`, `putBytes(...): Future[ObjectInfo]`,
    `bodyOf(data): Future[Array[Byte]]`, `RecordingStream`.

  Two helpers are new:
  - `protected def oneAfterAnother[A, B](as: Seq[A])(f: A => Future[B]): Future[Vector[B]]` runs `f` on each
    element in turn, in order.
  - `protected def randomHex(): String`, which was private before.
- **Helper renames:** some helpers clash, or could clash, with names a subclass inherits. AsyncFunSuite's
  `complete { } lastly { }`, Matchers' `inOrder`, `key` and `value`, and IntegrationTestSuite's `within`,
  `testName`, `net` and `client` are all inherited. The multipart helpers become:
  - `complete` → `completeUpload`;
  - `parts` → `listedParts`;
  - `uploads` → `listedUploads`.

  The stub suite (Task 1) is what proves no other name clashes.

**Areas and what each may use**

| Trait | Tests | May call |
|---|---|---|
| `BucketConformance` | the 9 bucket tests | createBucket, headBucket, deleteBucket, listBuckets |
| `ObjectConformance` | the 14 object and DeleteObjects tests, and 5 tests moved from core | the above, plus put/get/head/deleteObject and deleteObjects |
| `ListingConformance` | the 10 listing tests | the above, plus listObjects |
| `MultipartConformance` | the 25 multipart and part-read tests, and 1 test moved from core | everything |

- **"Delete" tests without listing.** The DeleteObjects tests ("deleteObjects removes the listed keys…" and
  "deleteObjects answers a repeated key once per mention") currently check what remains with `listObjects`.
  They now check with `headObject`: `NoSuchKey` for each deleted key, success for each kept one.
- **"Bucket not empty" test.** "deleteBucket of a bucket holding an object fails BucketNotEmpty" moves to
  `ObjectConformance`.
- **Tests moved from `core/.../storage/InMemoryBackendSuite.scala`.** Each is a backend obligation the SPI doc
  states, so it joins the suite (same names) and leaves core. In `ObjectConformance`:
  - "later-phase object fields are NotImplemented, and a refused PUT's body is cancelled"
  - "deleteObjects with a versionId is NotImplemented and deletes nothing"
  - "a PUT whose digests disagree with its length is IncompleteBody". Add to `PutObjectRequest`'s scaladoc:
    digests whose `length` differs from `contentLength` fail `IncompleteBody` and commit nothing.
  - "served buffers are read-only, so a reader cannot change the stored object". It becomes the contract: if the
    first buffer read is writable, write `'z'` into it; a second read still starts with `'a'`.
  - "a range select picks outside the object is InvalidRange, not a short body"

  In `MultipartConformance`:
  - "a completion with a precondition is NotImplemented"

  These stay in core, as in-memory or type-only tests: the two clock tests, the ExecutionContext test,
  "copyObject is NotImplemented until Phase 2" (a trait default), and the two request/result-type tests.
- **No sleeping.** "a part still uploading when the upload ends fails NoSuchUpload" drops `Thread.sleep(50)`.
  `Held` gets `val started: Future[Unit]`, completed by its first `read()`, and the test ends the upload after
  `started` completes.

**Runners** (all in `testkit/src/test/scala/io/github/aspen_ddp/asyncs3/testkit/`)
- **`InMemoryBackendConformanceSuite`:** `extends AsyncFunSuite with <traits>`, with
  `protected val backend = InMemoryBackend()(using ExecutionContext.global)` shared by every test.
- **`AspenShapedSuite`:** an abstract class that copies the members a subclass of Aspen's `IntegrationTestSuite`
  sees, so a clash fails to compile here.
  - It is `extends AsyncFunSuite with Matchers`.
  - **Fields:** `var net: AnyRef`, `var client: AnyRef`, `var radicle: AnyRef`, `var testName: String`.
  - **Methods:**
    - `def userTypeFactories: List[AnyRef] = Nil`
    - `def subFixtureSetup(): Unit` and `def subFixtureTeardown(): Unit`
    - `inline def atest(testName: String, testTags: Tag*)(testFun: => Future[compatible.Assertion]): Unit`
    - `def waitForTransactionsToComplete(): Future[Unit]` and `def handleEvents(): Unit`
    - `def within[T](limit: FiniteDuration, what: String)(f: Future[T]): Future[T]`
  - **`withFixture`:** runs `subFixtureSetup()`, then `complete { super.withFixture(test) } lastly {
    subFixtureTeardown() }`, as Aspen's does.
- **`PerTestBackendConformanceSuite`:** `extends AspenShapedSuite with <traits>`.
  - `subFixtureSetup` builds `InMemoryBackend()(using executionContext)`, the serial context, so blocking test
    code deadlocks and times out; `subFixtureTeardown` drops it.
  - `backend` throws `IllegalStateException("backend read outside a test")` when no test is running.
  - `settle()` = `waitForTransactionsToComplete()`, counting calls. A last test, registered by the runner itself,
    asserts the count equals the number of conformance tests that ran before it.
- **`StagedBackend(inner: StorageBackend, stage: StagedBackend.Stage)`:**
  - `enum Stage { case Buckets, Objects }`.
  - It delegates the operations allowed at `stage`, as in the table's "May call" column; `Objects` also allows
    the bucket operations.
  - Every other operation fails `S3Error.NotImplemented(s"<operation> is past the <stage> stage")`, and cancels
    a refused request's body (`putObject`, `uploadPart`).
- **Staged runners:**
  - `BucketStageConformanceSuite`: `extends AsyncFunSuite with BucketConformance`, over
    `StagedBackend(InMemoryBackend(), Buckets)`.
  - `ObjectStageConformanceSuite`: `with BucketConformance with ObjectConformance`, over `Stage.Objects`.
- **Migration:** while the tests move, the old blocking class stays as is, with the tests not yet ported. Its
  runner is renamed `UnportedConformanceSuite`. Task 4 deletes both, and Task 5 brings the name
  `StorageBackendConformance` back as the trait.

## Review Focus

1. **Conformance code that blocks the test thread** (an `Await` or `sleep` added later, perhaps inside a helper):
   it deadlocks a lockstep backend. The per-test runner, on the serial context, must catch it as a timeout. Pinned
   by `PerTestBackendConformanceSuite` running every area (Tasks 1–4).
2. **A backend future that never completes:** the test must fail naming the limit, not hang `sbt test`. Pinned
   by `ConformanceSupportSuite` (Task 1).
3. **A `settle()` that is skipped on failure, or a failing `settle()` swallowed:** Aspen would then leave
   transactions running into the next test's network, or hide a stuck transaction. Pinned by
   `ConformanceSupportSuite` (Task 1).
4. **A member name that clashes with `IntegrationTestSuite`, `AsyncFunSuite` or `Matchers`:** amoeba-s3 would not
   compile. Pinned by `PerTestBackendConformanceSuite` extending `AspenShapedSuite` (Tasks 1–5).
5. **An area that quietly calls a later area's operations:** amoeba-s3 could not run it at its stage. Pinned by
   `BucketStageConformanceSuite` and `ObjectStageConformanceSuite` (Tasks 1–2).

---

### Task 1: `ConformanceSupport`, the bucket area, and the three runners

**Files:**
- Create: `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit/ConformanceSupport.scala` (the trait and
  `object Conformance`)
- Create: `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit/BucketConformance.scala`
- Modify: `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit/StorageBackendConformance.scala`: delete
  the 9 bucket tests.
- Rename: `testkit/src/test/.../InMemoryBackendConformanceSuite.scala` → `UnportedConformanceSuite.scala` (class
  `UnportedConformanceSuite extends StorageBackendConformance`, same shared backend).
- Create (test): `InMemoryBackendConformanceSuite.scala`, `AspenShapedSuite.scala`,
  `PerTestBackendConformanceSuite.scala`, `StagedBackend.scala`, `BucketStageConformanceSuite.scala`,
  `ConformanceSupportSuite.scala`.

**Interfaces:**
- Produces: `ConformanceSupport` with the members in Decisions; `Conformance.timed`; `BucketConformance`;
  `AspenShapedSuite`; `StagedBackend` with `Stage.Buckets`. Tasks 2–4 add their trait to the runners'
  `extends` lists.

- [ ] **Step 1: Write `ConformanceSupportSuite` (an `AnyFunSuite`).** Each test runs a probe suite and records
  its events.
  - **The probe:** a local `class Probe(body: () => Future[Assertion], settled: () => Future[Unit], limit:
    FiniteDuration) extends AsyncFunSuite with ConformanceSupport`.
    - It has `backend = throw IllegalStateException()`, `settle() = { settles += 1; settled() }` and
      `conformanceTimeout = limit`.
    - It registers one test, `conformance("probe")(body())`.
  - **Running it:** `probe.run(None, Args(recorder))` with a recording `Reporter`, then
    `status.waitUntilCompleted()`.
  - **Tests:**
    - **"a passing test passes and settles once":** `settles == 1`; one `TestSucceeded`.
    - **"a failing test still settles, and reports the body's failure":** the body is
      `Future.failed(TestFailedException(... "boom" ...))` or a failed `assert`. Then `settles == 1`, and the
      `TestFailed` message contains `"boom"`.
    - **"a test that never completes fails after the timeout":** the body is `Future.never` and `limit =
      200.millis`. The run ends within 5 s; `TestFailed` with a message containing `"probe did not complete
      within 200 milliseconds"`; `settles == 1`.
    - **"a failing settle fails an otherwise passing test":** settle returns `Future.failed(IllegalStateException
      ("stuck"))`, giving `TestFailed` with a message containing `"stuck"`.

- [ ] **Step 2: Run it.**
  Run: `sbt "testkit/testOnly *ConformanceSupportSuite"`
  Expected: compile errors (`ConformanceSupport` not found).

- [ ] **Step 3: Implement `ConformanceSupport.scala`** as in Decisions. Its scaladoc says how to extend it:
  - `backend` is read only inside tests;
  - test code must never block;
  - `settle()` is for a backend's post-test wait.

- [ ] **Step 4: Run it.**
  Run: `sbt "testkit/testOnly *ConformanceSupportSuite"`
  Expected: 4 tests pass.

- [ ] **Step 5: Port the bucket area.**
  - Create `BucketConformance extends ConformanceSupport`, with the 9 bucket tests from
    `StorageBackendConformance` under the same names, written with `conformance(name)` and `Future`
    for-comprehensions.
  - "concurrent creates of one name" keeps its 8 concurrent creates, using `Future.sequence` on the suite's
    context.
  - Delete those 9 tests from `StorageBackendConformance`, and rename its runner to `UnportedConformanceSuite`.
  - Create `InMemoryBackendConformanceSuite`, `AspenShapedSuite`, `PerTestBackendConformanceSuite` (with its
    settle-count test, "settle ran after every conformance test"), `StagedBackend` and
    `BucketStageConformanceSuite`, as in Decisions. Each runner mixes `BucketConformance` only, for now.

- [ ] **Step 6: Run testkit.**
  Run: `sbt testkit/test`
  Expected:
  - All pass, with no warnings.
  - Unported 49, shared 9, per-test 10 (9 + the settle-count test), bucket stage 9, support 4: 81 in all.

- [ ] **Step 7: Prove the per-test runner catches blocking.**
  - Temporarily add `Await.result(backend.headBucket(HeadBucketRequest(b)), 2.seconds)` inside one
    `BucketConformance` test, then run `sbt "testkit/testOnly *PerTestBackendConformanceSuite"`.
  - Expected: that test FAILS, with a `TimeoutException` or a "did not complete within" message.
  - Then remove the line, and ledger the observed failure.

- [ ] **Step 8: Commit.** Run the full `sbt test` first; it must be all green.
  ```bash
  git add testkit && git commit -m "Conformance suite: async ConformanceSupport with timeout and settle hook; bucket area; shared, per-test and staged runners"
  ```

### Task 2: The object area

**Files:**
- Create: `testkit/.../testkit/ObjectConformance.scala`
- Modify: `StorageBackendConformance.scala` (delete the 14 object and DeleteObjects tests),
  `core/.../storage/InMemoryBackendSuite.scala` (delete the 5 moved tests),
  `core/.../storage/StorageBackend.scala` (the `IncompleteBody` sentence)
- Modify (test): the three runners from Task 1 (add `ObjectConformance`), `StagedBackend.scala`
  (`Stage.Objects`). Create (test): `ObjectStageConformanceSuite.scala`.

**Interfaces:**
- Consumes: `ConformanceSupport` (`putBytes`, `bodyOf`, `failure`, `newBucket`, `oneAfterAnother`).
- Produces: `ObjectConformance`; `Stage.Objects`.

- [ ] **Step 1: Write `ObjectConformance`.**
  - The 14 object tests, under the same names, async.
  - The two DeleteObjects tests that listed keys now check with `headObject`, as in Decisions.
  - The 5 tests moved from core, under the same names. They use `newBucket()` and `putBytes`, not the fixed
    `"b1"`.
  - Delete the 14 tests from `StorageBackendConformance` and the 5 from `InMemoryBackendSuite`.
  - Add `ObjectConformance` to all three runners, add `Stage.Objects`, and create `ObjectStageConformanceSuite`.

- [ ] **Step 2: Run testkit.**
  Run: `sbt testkit/test`
  Expected:
  - All pass, with no warnings.
  - Unported 35, shared 28, per-test 29, bucket stage 9, object stage 28, support 4: 133 in all.

  These are existing tests in new plumbing, so passing on the first run is expected; ledger that. The RED for
  this task is the Step 3 check.

- [ ] **Step 3: Prove the object stage refuses listing.**
  - Temporarily make one `ObjectConformance` test call `backend.listObjects(ListObjectsRequest(b))`, then run
    `sbt "testkit/testOnly *ObjectStageConformanceSuite"`.
  - Expected: FAIL with `NotImplemented ... past the Objects stage`.
  - Then remove the call, and ledger the observed failure.

- [ ] **Step 4: Add the SPI sentence.** Add it to `PutObjectRequest`'s scaladoc (Decisions). Then run `sbt test`:
  all green, with core at 370.

- [ ] **Step 5: Commit.**
  ```bash
  git add core testkit && git commit -m "Conformance suite: object area, with the object contract tests moved from core; object stage runner"
  ```

### Task 3: The listing area

**Files:**
- Create: `testkit/.../testkit/ListingConformance.scala`
- Modify: `StorageBackendConformance.scala` (delete the 10 listing tests and the `keys`/`list`/`names` helpers);
  the shared and per-test runners (add `ListingConformance`).

**Interfaces:**
- Consumes: `ConformanceSupport`; `ObjectConformance` is not required. `ListingConformance extends
  ConformanceSupport` and uses `putBytes`.
- Produces: `ListingConformance`, with private helpers `keys(bucket, ks*): Future[Unit]` (puts in order with
  `oneAfterAnother`) and `list(...): Future[ListObjectsResult]`.

- [ ] **Step 1: Write `ListingConformance`.**
  - The 10 listing tests, under the same names, async.
  - "paging with nextAfter returns every key and common prefix exactly once" keeps its case grid. Each case
    pages with a recursive `def page(after, acc): Future[...]`, which fails the test past 50 pages. The cases
    run one after another.
  - "a listing shows committed state only" keeps its stalled PUT, never awaited.
  - Delete the 10 tests from `StorageBackendConformance`, and add the trait to the shared and per-test runners.

- [ ] **Step 2: Run testkit.**
  Run: `sbt testkit/test`
  Expected:
  - All pass, with no warnings.
  - Unported 25, shared 38, per-test 39, bucket stage 9, object stage 28, support 4: 143 in all.

  Passing on the first run is expected (moved tests); ledger it.

- [ ] **Step 3: Commit.** Run the full `sbt test` first.
  ```bash
  git add testkit && git commit -m "Conformance suite: listing area"
  ```

### Task 4: The multipart area; retire the blocking suite

**Files:**
- Create: `testkit/.../testkit/MultipartConformance.scala`
- Delete: `testkit/.../testkit/StorageBackendConformance.scala` (the blocking class, now with only the multipart
  tests), `testkit/src/test/.../UnportedConformanceSuite.scala`
- Modify: `core/.../storage/InMemoryBackendSuite.scala` (delete "a completion with a precondition is
  NotImplemented"); the shared and per-test runners (add `MultipartConformance`).

**Interfaces:**
- Consumes: `ConformanceSupport`.
- Produces: `MultipartConformance`, with these protected helpers:
  - `mib(n, fill): Array[Byte]`
  - `upload(...): Future[UploadInfo]` and `part(...): Future[PartInfo]`
  - `completing(...): CompleteUploadRequest` and `completeUpload(...): Future[ObjectInfo]`

  It has these private helpers: `listedParts`, `listedUploads`, `getPart`, and `Held` with `started`.

- [ ] **Step 1: Write `MultipartConformance`.**
  - The 25 multipart and part-read tests, under the same names, async; the core test is moved too.
  - "a part still uploading when the upload ends fails NoSuchUpload" waits on `Held.started`, not on
    `Thread.sleep`. It runs its two endings ("abort", "complete") one after another.
  - "paging with the markers returns every upload once" uses a recursive page function, which fails the test
    past 10 pages, and expects 3 pages.
  - Delete the old class and `UnportedConformanceSuite`, and add the trait to the shared and per-test runners.

- [ ] **Step 2: Run testkit.**
  Run: `sbt testkit/test`
  Expected:
  - All pass, with no warnings.
  - Shared 64, per-test 65, bucket stage 9, object stage 28, support 4: 170 in all.

  Then run `grep -rn "Await\|Thread.sleep" testkit/src/main`. Expected: no matches.

- [ ] **Step 3: Prove the "still uploading" test still catches its bug.**
  - Temporarily make `InMemoryBackend.uploadPart` skip its recheck that the upload still exists, at commit.
  - Run: `sbt "testkit/testOnly *InMemoryBackendConformanceSuite -- -z \"still uploading\""`
  - Expected: FAIL.
  - Then revert the change, and ledger the observed failure.

- [ ] **Step 4: Commit.** Run the full `sbt test` first; core is at 369.
  ```bash
  git add core testkit && git commit -m "Conformance suite: multipart area; retire the blocking suite"
  ```

### Task 5: `StorageBackendConformance` and the documentation

**Files:**
- Create: `testkit/.../testkit/StorageBackendConformance.scala`
- Modify (test): `InMemoryBackendConformanceSuite.scala` and `PerTestBackendConformanceSuite.scala`, which now
  extend `StorageBackendConformance` instead of listing the four traits.
- Modify: `README.md`, `CLAUDE.md`

**Interfaces:**
- Consumes: the four area traits.
- Produces: `trait StorageBackendConformance extends BucketConformance with ObjectConformance with
  ListingConformance with MultipartConformance`, the published entry point.

- [ ] **Step 1: Create the trait and point the runners at it.** Its scaladoc shows both ways to wire it:
  - **One backend shared by every test.** The tests use fresh bucket names and owners.
  - **A backend per test,** built in `withFixture`, with `settle()` for any post-test wait.

  The scaladoc also says:
  - the areas can be mixed one by one, in the order buckets, objects, listing, multipart;
  - test code never blocks, so a backend whose events run on the test thread works;
  - `conformanceTimeout` bounds each test.

- [ ] **Step 2: Run testkit.**
  Run: `sbt testkit/test`
  Expected: the same 170 tests pass, with no warnings and no duplicate-test-name errors.

- [ ] **Step 3: Update `README.md`.**
  - The module paragraph names three modules; `testkit` is the conformance suite, published for other backends.
  - Add a "Testing a backend" section with two short code examples, taken from the two in-memory runners:
    - the shared one;
    - a per-test one that builds the backend in `withFixture` and overrides `settle()`.
  - The section names the area traits, their order, and the no-blocking rule.

- [ ] **Step 4: Update `CLAUDE.md`.**
  - The testkit row in the module table names `StorageBackendConformance` and the four area traits.
  - Add a "Conformance suite" bullet group:
    - async tests that never block;
    - `backend` is read only in tests;
    - `settle()` runs after every test, pass or fail;
    - `conformanceTimeout`;
    - unique names, so one backend can be shared;
    - which operations each area may call;
    - the three runners and what each proves;
    - new backend-level tests go in the area trait for their operations;
    - helper names avoid those of `IntegrationTestSuite`, `AsyncFunSuite` and `Matchers`.
  - The `sbt testkit/test` line says "conformance suite against InMemoryBackend (shared, per-test and staged)".

- [ ] **Step 5: Commit.** Run the full `sbt test` first; it must be all green.
  ```bash
  git add testkit README.md CLAUDE.md && git commit -m "StorageBackendConformance mixes the four areas; document the testkit"
  ```
