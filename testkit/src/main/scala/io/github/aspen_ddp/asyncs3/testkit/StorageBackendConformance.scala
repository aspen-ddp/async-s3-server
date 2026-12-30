package io.github.aspen_ddp.asyncs3.testkit

/** The behaviour every [[io.github.aspen_ddp.asyncs3.storage.StorageBackend]] must have: all its areas.
  *
  * A backend's own suite mixes it into an `AsyncFunSuite` and supplies `backend` and `setGrants`. With one backend
  * shared by every test (the tests use fresh bucket names and accounts, so they stay apart):
  * {{{
  * class MyBackendConformanceSuite extends AsyncFunSuite with StorageBackendConformance:
  *   protected val backend: MyBackend = MyBackend()
  *   protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]) = backend.grant(bucket, grants)
  * }}}
  * With a backend per test, built in `withFixture`, and `settle()` for whatever must finish after each test:
  * {{{
  * class MyBackendConformanceSuite extends AsyncFunSuite with StorageBackendConformance:
  *   private var current: MyBackend = null
  *   protected def backend: MyBackend = current
  *   override def withFixture(test: NoArgAsyncTest) =
  *     current = MyBackend()
  *     complete(super.withFixture(test)) lastly { current = null }
  *   protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]) = current.grant(bucket, grants)
  *   override protected def settle() = waitForBackgroundWork()
  * }}}
  *
  * A backend that can do a lifecycle run as of a given time overrides `runLifecycle`, else the tests of what a run
  * deletes are cancelled.
  *
  * A backend that keeps no versions of objects overrides `keepsVersions` with false, which cancels
  * [[VersioningConformance]]'s tests, and [[ObjectLockConformance]]'s too. One that keeps versions but no locks
  * overrides `keepsLocks`, which cancels the latter alone.
  *
  * A backend built area by area mixes the area traits instead, in this order, each needing only the operations
  * of those before it: [[BucketConformance]], [[ObjectConformance]], [[ListingConformance]],
  * [[MultipartConformance]], [[CopyConformance]], [[PartCopyConformance]], [[AccessConformance]] (which needs all of
  * them), [[CorsConformance]], [[PublicAccessConformance]] (which needs all but CORS),
  * [[AclConformance]] (which needs all but CORS and the policy), [[TagConformance]],
  * [[AttributesConformance]] and [[LifecycleConformance]] (which need only what [[CopyConformance]] does),
  * [[VersioningConformance]] (which needs what [[CopyConformance]] does, UploadPartCopy, the listing of an object's
  * parts and the changes of its tags and ACL), and [[ObjectLockConformance]] (which needs what [[CopyConformance]]
  * does, versions and lifecycle rules).
  *
  * Test code never blocks a thread, so a backend whose events run on the test thread works (Aspen's lockstep
  * `TestNetwork`). A test whose body or `settle()` never completes fails after `conformanceTimeout` (30 seconds
  * unless overridden, each) rather than hang.
  */
trait StorageBackendConformance
  extends BucketConformance with ObjectConformance with ListingConformance with MultipartConformance
  with CopyConformance with PartCopyConformance with AccessConformance with CorsConformance
  with PublicAccessConformance with AclConformance with TagConformance with AttributesConformance
  with LifecycleConformance with VersioningConformance with ObjectLockConformance
