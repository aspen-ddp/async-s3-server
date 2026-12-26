package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import scala.concurrent.Future
import scala.util.{Failure, Success}

/** Bucket operations: createBucket, headBucket, deleteBucket and listBuckets, and nothing else. */
trait BucketConformance extends ConformanceSupport:

  conformance("createBucket records the name and owner, and headBucket returns the same record"):
    val b = uniqueBucket()
    for
      o <- newAccount()
      info <- backend.createBucket(CreateBucketRequest(b, o))
      head <- backend.headBucket(HeadBucketRequest(Always, b))
    yield
      assert(info.name == b && info.owner == o)
      assert(head == info)

  conformance("creation times are kept to the millisecond"):
    for
      o <- newAccount()
      info <- backend.createBucket(CreateBucketRequest(uniqueBucket(), o))
    yield assert(info.created.getNano % 1000000 == 0, info.created)

  conformance("headBucket of a missing bucket fails NoSuchBucket"):
    val b = uniqueBucket()
    failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, b))).map(e => assert(e.bucket == b))

  conformance("creating your own bucket again fails BucketAlreadyOwnedByYou and keeps the record"):
    val b = uniqueBucket()
    for
      o <- newAccount()
      info <- backend.createBucket(CreateBucketRequest(b, o))
      e <- failure[S3Error.BucketAlreadyOwnedByYou](backend.createBucket(CreateBucketRequest(b, o)))
      head <- backend.headBucket(HeadBucketRequest(Always, b))
    yield assert(e.bucket == b && head == info)

  conformance("creating another owner's bucket fails BucketAlreadyExists and keeps the record"):
    val b = uniqueBucket()
    for
      first <- newAccount()
      second <- newAccount()
      info <- backend.createBucket(CreateBucketRequest(b, first))
      e <- failure[S3Error.BucketAlreadyExists](backend.createBucket(CreateBucketRequest(b, second)))
      head <- backend.headBucket(HeadBucketRequest(Always, b))
    yield assert(e.bucket == b && head == info)

  conformance("deleteBucket removes the bucket, and the name can be created again by anyone"):
    val b = uniqueBucket()
    for
      o1 <- newAccount()
      o2 <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(b, o1))
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, b))
      _ <- failure[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, b)))
      again <- backend.createBucket(CreateBucketRequest(b, o2))
      head <- backend.headBucket(HeadBucketRequest(Always, b))
    yield assert(again.owner == o2 && head.owner == o2)

  conformance("deleteBucket of a missing bucket fails NoSuchBucket"):
    val b = uniqueBucket()
    failure[S3Error.NoSuchBucket](backend.deleteBucket(DeleteBucketRequest(Always, b))).map(e => assert(e.bucket == b))

  conformance("listBuckets returns only the owner's buckets, ordered by name"):
    val base = uniqueBucket()
    val names = Seq(s"$base-z", s"$base-a", s"$base-m")
    for
      o <- newAccount()
      other <- newAccount()
      without <- newAccount()
      creates = Seq(names(0) -> o, s"$base-b" -> other, names(1) -> o, names(2) -> o)
      _ <- oneAfterAnother(creates)((n, owner) => backend.createBucket(CreateBucketRequest(n, owner)))
      mine <- backend.listBuckets(ListBucketsRequest(o))
      none <- backend.listBuckets(ListBucketsRequest(without))
    yield
      assert(mine.map(_.name) == names.sorted.toVector)
      assert(mine.forall(_.owner == o))
      assert(none.isEmpty)

  conformance("concurrent creates of one name: exactly one owner wins"):
    val b = uniqueBucket()
    def createAs(owners: Seq[AccountId]) = Future.sequence(
      owners.map(o => Future.delegate(backend.createBucket(CreateBucketRequest(b, o))).transform(Success(_))))
    for
      owners <- oneAfterAnother(1 to 8)(_ => newAccount())
      results <- createAs(owners)
      head <- backend.headBucket(HeadBucketRequest(Always, b))
    yield
      val winners = results.collect { case Success(info) => info.owner }
      assert(winners.size == 1)
      assert(results.collect { case Failure(_: S3Error.BucketAlreadyExists) => () }.size == 7)
      assert(head.owner == winners.head)
