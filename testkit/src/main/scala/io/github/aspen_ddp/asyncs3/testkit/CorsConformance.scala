package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import scala.concurrent.Future

/** A bucket's CORS rules: kept, replaced and deleted with their bucket, each call checked before anything. */
trait CorsConformance extends ConformanceSupport:

  private val Rules = CorsConfiguration(Vector(
    CorsRule(Vector("PUT", "GET", "POST"), Vector("https://b.example", "https://a.example"),
      Vector("x-amz-*", "Content-Type"), Vector("x-amz-request-id", "ETag"), Some(3000), Some("uploads")),
    CorsRule(Vector("HEAD"), Vector("*")),
    CorsRule(Vector("DELETE"), Vector("http://*.example"), maxAgeSeconds = Some(0), id = Some(""))))

  private val OtherRules = CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector("https://c.example"))))

  private def rulesOf(bucket: String): Future[Option[CorsConfiguration]] =
    backend.getBucketCors(GetBucketCorsRequest(Always, bucket))

  private def putRules(bucket: String, rules: CorsConfiguration): Future[Unit] =
    backend.putBucketCors(PutBucketCorsRequest(Always, bucket, rules))

  private def deleteRules(bucket: String): Future[Unit] =
    backend.deleteBucketCors(DeleteBucketCorsRequest(Always, bucket))

  conformance("CORS rules are kept as given, replaced and deleted"):
    for
      bucket <- newBucket()
      before <- rulesOf(bucket)
      _ <- putRules(bucket, Rules)
      first <- rulesOf(bucket)
      _ <- putRules(bucket, OtherRules)
      replaced <- rulesOf(bucket)
      _ <- deleteRules(bucket)
      deleted <- rulesOf(bucket)
      _ <- deleteRules(bucket)
      _ <- putRules(bucket, Rules)
      again <- rulesOf(bucket)
    yield
      assert(before.isEmpty)
      assert(first.contains(Rules))
      assert(replaced.contains(OtherRules))
      assert(deleted.isEmpty)
      assert(again.contains(Rules))

  conformance("100 CORS rules of 600 characters each are kept"):
    val rules = CorsConfiguration(Vector.tabulate(100): n =>
      CorsRule(Vector("GET"), Vector(f"https://$n%03d.".padTo(597, 'a'))))
    for
      bucket <- newBucket()
      _ <- putRules(bucket, rules)
      kept <- rulesOf(bucket)
    yield assert(kept.contains(rules))

  conformance("the CORS rules of a missing bucket are NoSuchBucket"):
    val bucket = uniqueBucket()
    for
      _ <- failure[S3Error.NoSuchBucket](rulesOf(bucket))
      _ <- failure[S3Error.NoSuchBucket](putRules(bucket, Rules))
      _ <- failure[S3Error.NoSuchBucket](deleteRules(bucket))
    yield succeed

  conformance("each CORS call is checked before it does anything"):
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    for
      bucket <- newBucket()
      _ <- putRules(bucket, Rules)
      _ <- failure[S3Error.AccessDenied](backend.getBucketCors(GetBucketCorsRequest(refuse, bucket)))
      _ <- failure[S3Error.AccessDenied](backend.putBucketCors(PutBucketCorsRequest(refuse, bucket, OtherRules)))
      _ <- failure[S3Error.AccessDenied](backend.deleteBucketCors(DeleteBucketCorsRequest(refuse, bucket)))
      kept <- rulesOf(bucket)
    yield assert(kept.contains(Rules))

  conformance("a new bucket of the name has no CORS rules"):
    val bucket = uniqueBucket()
    for
      owner <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      _ <- putRules(bucket, Rules)
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, bucket))
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      rules <- rulesOf(bucket)
    yield assert(rules.isEmpty)

  conformance("CORS rules change while objects are written"):
    val changes = (1 to 10).map(n => CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector(s"https://$n.example")))))
    for
      bucket <- newBucket()
      changed = oneAfterAnother(changes)(putRules(bucket, _))
      written = Future.sequence((1 to 20).map(n => putBytes(bucket, s"k$n", bytes(s"v$n"))))
      _ <- changed
      _ <- written
      rules <- rulesOf(bucket)
      listed <- backend.listObjects(ListObjectsRequest(Always, bucket))
    yield
      assert(rules.contains(changes.last))
      assert(listed.objects.size == 20)
