package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.Future

/** listObjects, on top of the bucket and object operations (keys are put with putObject). */
trait ListingConformance extends ConformanceSupport:

  /** Puts each key, in order, with the 1-byte body `x`. */
  private def keys(bucket: String, ks: String*): Future[Unit] =
    oneAfterAnother(ks)(k => putBytes(bucket, k, "x".getBytes(UTF_8))).map(_ => ())

  private def list(bucket: String, prefix: String = "", delimiter: Option[String] = None, after: Option[String] = None,
    maxKeys: Int = 1000): Future[ListObjectsResult] =
    backend.listObjects(ListObjectsRequest(Always, bucket, prefix, delimiter, after, maxKeys))

  private def names(r: ListObjectsResult): Vector[String] = r.objects.map(_.key)

  /** A fresh bucket holding `ks`. */
  private def bucketWith(ks: String*): Future[String] =
    for
      b <- newBucket()
      _ <- keys(b, ks*)
    yield b

  private val Empty = ListObjectsResult(Vector.empty, Vector.empty, false, None)

  conformance("listObjects lists keys in UTF-8 byte order with their stored info"):
    for
      b <- newBucket()
      stored <- oneAfterAnother(Seq("a", "\uD83D\uDE00", "~", "A", "\uE000", "b/c"))(k =>
        putBytes(b, k, "x".getBytes(UTF_8)))
      r <- list(b)
    yield
      assert(names(r) == Vector("A", "a", "b/c", "~", "\uE000", "\uD83D\uDE00"))
      assert(r.objects.toSet == stored.toSet && r.commonPrefixes.isEmpty && !r.truncated && r.nextAfter.isEmpty)

  conformance("listObjects of an empty bucket is empty; of a missing bucket NoSuchBucket"):
    for
      b <- newBucket()
      r <- list(b)
      _ <- failure[S3Error.NoSuchBucket](backend.listObjects(ListObjectsRequest(Always, uniqueBucket())))
    yield assert(r == Empty)

  conformance("prefix limits the keys, and a key equal to the prefix is listed"):
    for
      b <- bucketWith("foo", "foo/bar", "foo/baz", "quux")
      foo <- list(b, prefix = "foo")
      fooSlash <- list(b, prefix = "foo/")
      nope <- list(b, prefix = "nope")
    yield
      assert(names(foo) == Vector("foo", "foo/bar", "foo/baz"))
      assert(names(fooSlash) == Vector("foo/bar", "foo/baz"))
      assert(names(nope).isEmpty)

  conformance("a delimiter groups keys into common prefixes after the prefix"):
    for
      b1 <- bucketWith("foo/bar", "foo/bar/xyzzy", "quux/thud", "asdf")
      r1 <- list(b1, delimiter = Some("/"))
      b2 <- bucketWith("bar", "baz", "cab", "foo")
      r2 <- list(b2, delimiter = Some("a"))
      b3 <- bucketWith("asdf", "boo/bar", "boo/baz/xyzzy", "cquux/thud")
      r3 <- list(b3, prefix = "boo/", delimiter = Some("/"))
      b4 <- bucketWith("asdf/")
      r4 <- list(b4, prefix = "asdf/", delimiter = Some("/"))
      b5 <- bucketWith("xa", "xaby", "xabz")
      r5 <- list(b5, delimiter = Some("ab"))
      emptyDelimiter <- list(b5, delimiter = Some(""))
      none <- list(b5)
    yield
      assert(names(r1) == Vector("asdf") && r1.commonPrefixes == Vector("foo/", "quux/"))
      assert(names(r2) == Vector("foo") && r2.commonPrefixes == Vector("ba", "ca"))
      assert(names(r3) == Vector("boo/bar") && r3.commonPrefixes == Vector("boo/baz/"))
      assert(names(r4) == Vector("asdf/"))
      assert(names(r5) == Vector("xa") && r5.commonPrefixes == Vector("xab"))
      assert(emptyDelimiter == none)

  conformance("after is exclusive and need not be a key"):
    for
      b <- bucketWith("bar", "baz", "foo", "quxx")
      blah <- list(b, after = Some("blah"))
      baz <- list(b, after = Some("baz"))
      zzz <- list(b, after = Some("zzz"))
      newline <- list(b, after = Some("\n"))
    yield
      assert(names(blah) == Vector("foo", "quxx"))
      assert(names(baz) == Vector("foo", "quxx"))
      assert(names(zzz).isEmpty)
      assert(names(newline) == Vector("bar", "baz", "foo", "quxx"))

  conformance("an after past the prefix containing the delimiter skips its whole group"):
    val d = Some("/")
    for
      b <- bucketWith("asdf", "boo/bar", "boo/baz/xyzzy", "cquux/bla", "cquux/thud")
      r1 <- list(b, delimiter = d, after = Some("boo/"))
      r2 <- list(b, delimiter = d, after = Some("boo/bar"))
      r3 <- list(b, prefix = "boo/", delimiter = d, after = Some("boo/bar"))
      r4 <- list(b, prefix = "boo/", delimiter = d, after = Some("boo/baz/"))
    yield
      assert(r1.commonPrefixes == Vector("cquux/"))
      assert(r2.commonPrefixes == Vector("cquux/"))
      assert(names(r3).isEmpty && r3.commonPrefixes == Vector("boo/baz/"))
      assert(r4 == Empty)

  conformance("maxKeys counts keys and common prefixes together; nextAfter is the last item"):
    type Page = (Vector[String], Vector[String], Boolean, Option[String])
    val cases: Seq[((Option[String], Int, String), Page)] = Seq(
      (None, 1, "") -> (Vector("asdf"), Vector(), true, Some("asdf")),
      (Some("asdf"), 1, "") -> (Vector(), Vector("boo/"), true, Some("boo/")),
      (Some("boo/"), 1, "") -> (Vector(), Vector("cquux/"), false, None),
      (None, 2, "") -> (Vector("asdf"), Vector("boo/"), true, Some("boo/")),
      (Some("boo/"), 2, "") -> (Vector(), Vector("cquux/"), false, None),
      (None, 1, "boo/") -> (Vector("boo/bar"), Vector(), true, Some("boo/bar")),
      (Some("boo/bar"), 1, "boo/") -> (Vector(), Vector("boo/baz/"), false, None),
      (None, 2, "boo/") -> (Vector("boo/bar"), Vector("boo/baz/"), false, None))
    for
      b <- bucketWith("asdf", "boo/bar", "boo/baz/xyzzy", "cquux/thud", "cquux/bla")
      pages <- oneAfterAnother(cases):
        case ((after, max, prefix), _) =>
          list(b, prefix, Some("/"), after, max).map(r => (names(r), r.commonPrefixes, r.truncated, r.nextAfter))
    yield
      for ((request, expected), page) <- cases.zip(pages) do assert(page == expected, request)
      succeed

  conformance("maxKeys 0 lists nothing and is not truncated"):
    for
      b <- bucketWith("bar", "baz")
      r <- list(b, maxKeys = 0)
    yield assert(r == Empty)

  conformance("paging with nextAfter returns every key and common prefix exactly once"):
    val grid = for delimiter <- Seq(None, Some("/")); prefix <- Seq("", "a/", "d/"); max <- 1 to 4
      yield (delimiter, prefix, max)
    def pages(b: String, prefix: String, delimiter: Option[String], max: Int, after: Option[String],
      objs: Vector[String], prefixes: Vector[String], count: Int): Future[(Vector[String], Vector[String])] =
      if count > 50 then Future.successful(fail(s"more than 50 pages: $delimiter $prefix $max"))
      else
        list(b, prefix, delimiter, after, max).flatMap: r =>
          assert(r.objects.size + r.commonPrefixes.size <= max)
          val (o, p) = (objs ++ names(r), prefixes ++ r.commonPrefixes)
          if r.truncated then pages(b, prefix, delimiter, max, r.nextAfter, o, p, count + 1)
          else Future.successful((o, p))
    for
      b <- bucketWith("a", "a/1", "a/2", "a/b/1", "b", "c/", "c/x", "d/e/f", "d/g", "e", "f/1", "f/2", "g")
      _ <- oneAfterAnother(grid):
        case (delimiter, prefix, max) =>
          for
            whole <- list(b, prefix, delimiter)
            paged <- pages(b, prefix, delimiter, max, None, Vector.empty, Vector.empty, 1)
          yield assert(paged == (names(whole), whole.commonPrefixes), s"$delimiter $prefix $max")
    yield succeed

  conformance("a listing shows committed state only"):
    val stalled = new ByteStream:
      def read() = Future.never
      def cancel() = ()
    for
      b <- bucketWith("gone", "kept")
      _ <- backend.deleteObject(DeleteObjectRequest(Always, b, "gone"))
      newer <- putBytes(b, "kept", "longer".getBytes(UTF_8))
      _ = backend.putObject(PutObjectRequest(Always, b, "pending", 1, stalled, Future.never, ObjectOwner))
      r <- list(b)
    yield assert(r.objects == Vector(newer)) // "pending" absent; "kept" has the new size and ETag
