# async-s3-server

A Scala 3 library that implements the S3 protocol on top of Scala `Future`s. It is independent of both the storage
backend (supplied through a storage interface) and the HTTP server carrying the traffic, so other Scala projects can
put an S3 front end on their own storage.

The build has three modules: `core`, which holds the server-agnostic HTTP types and the S3 protocol logic and has
no server dependencies; `netty`, an adapter that serves `core` over Netty; and `testkit`, the conformance suite
every storage backend runs against itself, published so other projects can test their backends.

## Testing a backend

`testkit`'s `StorageBackendConformance` is a ScalaTest `AsyncFunSuite` trait holding the behaviour every
`StorageBackend` must have. Mix it into a suite and supply `backend`. The tests use fresh bucket names and owners,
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
those of the areas before it: `BucketConformance`, `ObjectConformance`, `ListingConformance`, then
`MultipartConformance`.

The tests never block a thread: each is a `Future` run on the suite's own `ExecutionContext`, so a backend whose
work runs on the test thread passes too. Each test fails after `conformanceTimeout` (30 seconds by default) rather
than hanging the build when its body's future, or `settle()`'s, never completes. (A backend that blocks the test
thread itself cannot be rescued that way.)
