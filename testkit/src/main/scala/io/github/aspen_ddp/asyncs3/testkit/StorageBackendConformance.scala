package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicLong
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.reflect.ClassTag
import scala.util.{Failure, Success, Try}

/** The behaviour every [[StorageBackend]] must have. A backend's own test extends this suite and supplies
  * `backend`. Every test uses fresh bucket names and owners, so one backend may be shared by all of them.
  */
abstract class StorageBackendConformance extends AnyFunSuite:

  protected def backend: StorageBackend

  protected given ExecutionContext = ExecutionContext.global

  protected def timeout: FiniteDuration = 10.seconds

  private val counter = AtomicLong()

  private def randomHex(): String = f"${ThreadLocalRandom.current().nextInt()}%08x"

  /** A fresh, valid bucket name. */
  protected def uniqueBucket(): String = s"conf-${counter.incrementAndGet()}-${randomHex()}"

  /** A fresh owner (access key id). */
  protected def uniqueOwner(): String = s"OWNER${counter.incrementAndGet()}${randomHex().toUpperCase}"

  protected def await[T](f: Future[T]): T = Await.result(f, timeout)

  /** The `E` that `f` fails with; fails the test if `f` succeeds or fails otherwise. */
  protected def failure[E <: S3Error](f: Future[?])(using ct: ClassTag[E]): E =
    Try(Await.result(f, timeout)) match
      case Failure(ct(e)) => e
      case Failure(e) => fail(s"expected ${ct.runtimeClass.getSimpleName}, got $e")
      case Success(v) => fail(s"expected ${ct.runtimeClass.getSimpleName}, got success $v")

  test("createBucket records the name and owner, and headBucket returns the same record"):
    val (b, o) = (uniqueBucket(), uniqueOwner())
    val info = await(backend.createBucket(CreateBucketRequest(b, o)))
    assert(info.name == b && info.owner == o)
    assert(await(backend.headBucket(HeadBucketRequest(b))) == info)

  test("creation times are kept to the millisecond"):
    val info = await(backend.createBucket(CreateBucketRequest(uniqueBucket(), uniqueOwner())))
    assert(info.created.getNano % 1000000 == 0, info.created)

  test("headBucket of a missing bucket fails NoSuchBucket"):
    val b = uniqueBucket()
    assert(failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(b))).bucket == b)

  test("creating your own bucket again fails BucketAlreadyOwnedByYou and keeps the record"):
    val (b, o) = (uniqueBucket(), uniqueOwner())
    val info = await(backend.createBucket(CreateBucketRequest(b, o)))
    assert(failure[S3Error.BucketAlreadyOwnedByYou](backend.createBucket(CreateBucketRequest(b, o))).bucket == b)
    assert(await(backend.headBucket(HeadBucketRequest(b))) == info)

  test("creating another owner's bucket fails BucketAlreadyExists and keeps the record"):
    val b = uniqueBucket()
    val info = await(backend.createBucket(CreateBucketRequest(b, uniqueOwner())))
    assert(failure[S3Error.BucketAlreadyExists](backend.createBucket(CreateBucketRequest(b, uniqueOwner()))).bucket == b)
    assert(await(backend.headBucket(HeadBucketRequest(b))) == info)

  test("deleteBucket removes the bucket, and the name can be created again by anyone"):
    val (b, o2) = (uniqueBucket(), uniqueOwner())
    await(backend.createBucket(CreateBucketRequest(b, uniqueOwner())))
    await(backend.deleteBucket(DeleteBucketRequest(b)))
    failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(b)))
    assert(await(backend.createBucket(CreateBucketRequest(b, o2))).owner == o2)
    assert(await(backend.headBucket(HeadBucketRequest(b))).owner == o2)

  test("deleteBucket of a missing bucket fails NoSuchBucket"):
    val b = uniqueBucket()
    assert(failure[S3Error.NoSuchBucket](backend.deleteBucket(DeleteBucketRequest(b))).bucket == b)

  test("listBuckets returns only the owner's buckets, ordered by name"):
    val (base, o) = (uniqueBucket(), uniqueOwner())
    val names = Seq(s"$base-z", s"$base-a", s"$base-m")
    await(backend.createBucket(CreateBucketRequest(names(0), o)))
    await(backend.createBucket(CreateBucketRequest(s"$base-b", uniqueOwner())))
    await(backend.createBucket(CreateBucketRequest(names(1), o)))
    await(backend.createBucket(CreateBucketRequest(names(2), o)))
    assert(await(backend.listBuckets(ListBucketsRequest(o))).map(_.name) == names.sorted.toVector)
    assert(await(backend.listBuckets(ListBucketsRequest(o))).forall(_.owner == o))
    assert(await(backend.listBuckets(ListBucketsRequest(uniqueOwner()))).isEmpty)

  test("concurrent creates of one name: exactly one owner wins"):
    val b = uniqueBucket()
    val owners = Vector.fill(8)(uniqueOwner())
    val attempts = owners.map(o => Future.delegate(backend.createBucket(CreateBucketRequest(b, o))).transform(Success(_)))
    val results = await(Future.sequence(attempts))
    val winners = results.collect { case Success(info) => info.owner }
    assert(winners.size == 1)
    assert(results.collect { case Failure(_: S3Error.BucketAlreadyExists) => () }.size == 7)
    assert(await(backend.headBucket(HeadBucketRequest(b))).owner == winners.head)
