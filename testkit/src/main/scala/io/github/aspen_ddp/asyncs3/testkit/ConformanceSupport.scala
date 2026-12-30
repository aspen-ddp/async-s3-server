package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{Executors, ThreadLocalRandom, TimeUnit, TimeoutException}
import org.scalatest.Assertion
import org.scalatest.funsuite.AsyncFunSuiteLike
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.reflect.ClassTag
import scala.util.{Failure, Success, Try}

/** What the conformance area traits share: the backend under test, how a test is registered, and helpers.
  *
  * A suite mixes it (through the area traits) into an `AsyncFunSuite` and supplies `backend`:
  *   - `backend` is read only inside test bodies, so a suite may build a new backend per test in `withFixture`.
  *   - Test code never blocks a thread: every test is a `Future[Assertion]` run on the suite's own
  *     `executionContext`, so a backend whose events run on the test thread (Aspen's lockstep `TestNetwork`) works.
  *   - `settle()` runs after every test body, passed or failed: a backend waits there for its background work
  *     (Aspen: `waitForTransactionsToComplete()`). A test that reads what deferred work could still change also calls
  *     it in its body.
  *   - A body or `settle()` whose future never completes fails the test once `conformanceTimeout` has passed. A
  *     thread that blocks cannot be rescued, though: on a serial or lockstep context the blocked thread is the
  *     one that would deliver the timeout, so blocking hangs the run (a bounded `Await` fails by its own limit).
  *
  * Every test uses fresh bucket names and accounts, so one backend may also be shared by all of them.
  */
trait ConformanceSupport extends AsyncFunSuiteLike:

  /** The backend under test. Read only inside test bodies. */
  protected def backend: StorageBackend

  /** Runs after every test body, whether it passed or failed (a failure here fails a test that passed), and where a
    * body needs the backend's deferred work done before it goes on. It may run more than once in a test.
    */
  protected def settle(): Future[Unit] = Future.unit

  /** Has the backend do a lifecycle run of `bucket` as of `now`; None: it has no way to, and the tests are cancelled */
  protected def runLifecycle(bucket: String, now: Instant): Option[Future[Unit]] = None

  /** Whether the backend keeps versions; false cancels the tests that need them */
  protected def keepsVersions: Boolean = true

  /** Whether the backend has Object Lock, which needs versions; false cancels the tests that need it */
  protected def keepsLocks: Boolean = keepsVersions

  /** How long a test's body may take, and then how long its `settle()` may take: each is bounded separately. */
  protected def conformanceTimeout: FiniteDuration = 30.seconds

  /** How far ahead the date is of a retention whose end a test waits for. What is to be refused until then must be
    * asked for within it
    */
  protected def retentionMargin: FiniteDuration = 2.seconds

  /** Registers a conformance test: `body`, then `settle()`, each under [[Conformance.timed]]. The body's failure wins
    * over `settle()`'s; an exception thrown while building `body` counts as the body's failure.
    */
  protected def conformance(name: String)(body: => Future[Assertion]): Unit =
    test(name):
      val ran = Conformance.timed(name, conformanceTimeout)(Future.delegate(body))
      ran.transformWith: outcome =>
        Conformance.timed(s"$name: settle()", conformanceTimeout)(Future.delegate(settle())).transform: settled =>
          (outcome, settled) match
            case (Failure(e), _) => Failure(e)
            case (_, Failure(e)) => Failure(e)
            case (ok, _) => ok

  private val counter = AtomicLong()

  protected def randomHex(): String = f"${ThreadLocalRandom.current().nextInt()}%08x"

  /** A fresh, valid bucket name. */
  protected def uniqueBucket(): String = s"conf-${counter.incrementAndGet()}-${randomHex()}"

  /** The owner of the objects and uploads the helpers write, where a test names none. */
  protected val ObjectOwner: AccountId = AccountId.hashOf("OWNER")

  /** A fresh account the backend accepts as the owner of a bucket; a backend that only takes accounts it knows
    * overrides this. The owners recorded on objects and uploads need not be known accounts.
    */
  protected def newAccount(): Future[AccountId] = Future.successful(AccountId.random())

  /** The `E` that `f` fails with; the test fails if `f` succeeds or fails otherwise. */
  protected def failure[E <: S3Error](f: Future[?])(using ct: ClassTag[E]): Future[E] =
    f.transform:
      case Failure(ct(e)) => Success(e)
      case Failure(e) => Try(fail(s"expected ${ct.runtimeClass.getSimpleName}, got $e"))
      case Success(v) => Try(fail(s"expected ${ct.runtimeClass.getSimpleName}, got success $v"))

  /** Runs `f` on each element of `as` in turn, each after the previous one completed. */
  protected def oneAfterAnother[A, B](as: Seq[A])(f: A => Future[B]): Future[Vector[B]] =
    as.foldLeft(Future.successful(Vector.empty[B])): (acc, a) =>
      acc.flatMap(done => f(a).map(done :+ _))

  /** Creates a fresh bucket for a fresh account and returns its name. */
  protected def newBucket(): Future[String] =
    val b = uniqueBucket()
    newAccount().flatMap(owner => backend.createBucket(CreateBucketRequest(b, owner))).map(_ => b)

  /** The digests the core would hand over for `bytes`. */
  protected def digestsOf(bytes: Array[Byte], checksum: Option[ChecksumAlgorithm] = None): BodyDigests =
    val md5 = MessageDigest.getInstance("MD5").digest(bytes)
    val sum = checksum.map: alg =>
      val d = alg.newDigest()
      d.update(ByteBuffer.wrap(bytes))
      alg -> d.result()
    BodyDigests(bytes.length.toLong, md5, sum)

  /** Puts `bytes` (sent as three chunks) and returns the stored info. */
  protected def putBytes(bucket: String, key: String, bytes: Array[Byte], metadata: ObjectMetadata = ObjectMetadata(),
    owner: AccountId = ObjectOwner, checksum: Option[ChecksumAlgorithm] = None): Future[ObjectInfo] =
    val third = (bytes.length + 2) / 3
    val chunks = bytes.grouped(math.max(third, 1)).toSeq
    backend.putObject(PutObjectRequest(Always, bucket, key, bytes.length.toLong, ByteStream(chunks*),
      Future.successful(digestsOf(bytes, checksum)), owner, metadata))

  /** Puts `bytes` under `precondition`. */
  protected def conditional(bucket: String, key: String, bytes: Array[Byte],
    precondition: WritePrecondition): Future[ObjectInfo] =
    backend.putObject(PutObjectRequest(Always, bucket, key, bytes.length.toLong, ByteStream(bytes),
      Future.successful(digestsOf(bytes)), ObjectOwner, precondition = Some(precondition)))

  /** All of a read object's bytes. */
  protected def bodyOf(data: ObjectData): Future[Array[Byte]] = ByteStream.readAll(data.body, Int.MaxValue)

  protected def bytes(s: String): Array[Byte] = s.getBytes(UTF_8)

  /** The stored object's bytes. */
  protected def readObject(bucket: String, key: String): Future[Array[Byte]] =
    backend.getObject(GetObjectRequest(Always, bucket, key)).flatMap(bodyOf)

  /** The stored object's bytes, as text. */
  protected def content(bucket: String, key: String): Future[String] = readObject(bucket, key).map(String(_, UTF_8))

  /** Runs the writes of `key` at once, each paired with the bytes it would store: one succeeds, the others fail
    * `PreconditionFailed`, and the winner's bytes are stored.
    */
  protected def exactlyOneWins(bucket: String, key: String,
    writes: Seq[(String, () => Future[ObjectInfo])]): Future[Assertion] =
    val started = writes.map((_, write) => write().transform(Success(_)))
    for
      outcomes <- Future.sequence(started)
      stored <- content(bucket, key)
    yield
      val winners = writes.zip(outcomes).collect { case ((body, _), Success(_)) => body }
      val refused = outcomes.count:
        case Failure(_: S3Error.PreconditionFailed) => true
        case _ => false
      assert(winners.size == 1 && refused == writes.size - 1, outcomes)
      assert(stored == winners.head)

  /** A body that records reads and cancellation; it holds `bytes`. */
  protected final class RecordingStream(bytes: Array[Byte] = Array.emptyByteArray) extends ByteStream:
    private val inner = ByteStream(bytes)
    @volatile var reads = 0
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] = { reads += 1; inner.read() }
    def cancel(): Unit = { cancelled = true; inner.cancel() }

object Conformance:

  private val timer = Executors.newSingleThreadScheduledExecutor: r =>
    val t = Thread(r, "conformance-timeout")
    t.setDaemon(true)
    t

  /** `f`, or a `TimeoutException` naming `what` once `limit` has passed. */
  def timed[T](what: String, limit: FiniteDuration)(f: Future[T])(using ExecutionContext): Future[T] =
    val p = Promise[T]()
    val alarm = timer.schedule((() =>
      p.tryFailure(TimeoutException(s"$what did not complete within $limit"))): Runnable, limit.toNanos, TimeUnit.NANOSECONDS)
    f.onComplete: r =>
      alarm.cancel(false)
      p.tryComplete(r)
    p.future
