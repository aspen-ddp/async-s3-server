package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

/** An object's tags: kept as its write gave them, or its copy took them over, until `putObjectTags` changes them
  * alone, and part of the info that every read and listing answers.
  */
trait TagConformance extends MultipartConformance:

  private val Described = ObjectMetadata(contentType = Some("text/plain"), user = Vector("colour" -> "blue"))
  private val Changed = ObjectMetadata(contentType = Some("text/changed"))

  private def tags(entries: (String, String)*): ObjectTags = ObjectTags.of(entries).fold(throw _, identity)

  private val Ab = tags("a" -> "1", "b" -> "")
  private val C = tags("c" -> "3")

  /** As many and as long as they may be, of characters that take several bytes. */
  private val Largest = tags((1 to ObjectTags.MaxTags).map(n => f"$n%02d" + "é" * 63 -> "✓" * 85)*)

  private def head(bucket: String, key: String): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(Always, bucket, key))

  private def tagsOf(bucket: String, key: String): Future[ObjectTags] = head(bucket, key).map(_.tags)

  private def putTags(bucket: String, key: String, tags: ObjectTags, authorize: Authorize = Always): Future[Unit] =
    backend.putObjectTags(PutObjectTagsRequest(authorize, bucket, key, tags))

  private def put(bucket: String, key: String, tags: ObjectTags = ObjectTags.Empty): Future[ObjectInfo] =
    val data = bytes(key)
    backend.putObject(PutObjectRequest(Always, bucket, key, data.length.toLong, ByteStream(data),
      Future.successful(digestsOf(data)), ObjectOwner, Described, acl = ObjectAcl(bucketOwnerFullControl = true),
      tags = tags))

  private def copy(bucket: String, from: String, to: String, tags: Option[ObjectTags] = None,
    metadata: Option[ObjectMetadata] = None): Future[ObjectInfo] =
    backend.copyObject(CopyObjectRequest(Always, Always, bucket, to, CopySource(bucket, from), ObjectOwner, metadata,
      tags = tags))

  /** Uploads `key` in one part. */
  private def uploaded(bucket: String, key: String, tags: ObjectTags = ObjectTags.Empty): Future[ObjectInfo] =
    for
      begun <- backend.createMultipartUpload(CreateUploadRequest(Always, bucket, key, ObjectOwner, Described,
        tags = tags))
      sent <- part(bucket, key, begun.uploadId, 1, bytes(key))
      listed <- backend.listParts(ListPartsRequest(Always, bucket, key, begun.uploadId))
      info <- completeUpload(bucket, key, begun.uploadId, sent)
      again <- completeUpload(bucket, key, begun.uploadId, sent)
    yield
      assert(begun.tags == tags && listed.upload.tags == tags)
      assert(again == info)
      info

  /** Puts objects in `bucket` until one is later than `time`, by the backend's own clock. */
  private def past(bucket: String, time: Instant): Future[Unit] =
    putBytes(bucket, "clock", bytes("t")).flatMap: info =>
      if info.lastModified.isAfter(time) then Future.unit else past(bucket, time)

  conformance("each kind of write gives its object the tags it was sent, and without any it has none"):
    val writes: Seq[(String, (String, ObjectTags) => Future[ObjectInfo])] = Seq(
      "put" -> (put(_, "new", _)),
      "copy" -> ((bucket, tags) => copy(bucket, "source", "new", Some(tags))),
      "upload" -> (uploaded(_, "new", _)))
    for
      bucket <- newBucket()
      _ <- put(bucket, "source", C)
      _ <- oneAfterAnother(for write <- writes; sent <- Seq(Ab, Largest) yield (write, sent)): (write, sent) =>
        val (name, run) = write
        for
          answered <- run(bucket, sent)
          stored <- head(bucket, "new")
          data <- backend.getObject(GetObjectRequest(Always, bucket, "new"))
          _ = data.body.cancel()
          listed <- backend.listObjects(ListObjectsRequest(Always, bucket))
          _ <- run(bucket, ObjectTags.Empty)
          after <- head(bucket, "new")
        yield
          assert(answered.tags == sent && stored.tags == sent && data.info.tags == sent, name)
          assert(listed.objects.map(o => o.key -> o.tags) == Vector("new" -> sent, "source" -> C), name)
          assert(after.tags == ObjectTags.Empty, name)
      source <- tagsOf(bucket, "source")
    yield assert(source == C)

  conformance("a copy takes over the source's tags unless it is given its own, whatever its metadata, onto itself too"):
    for
      bucket <- newBucket()
      _ <- put(bucket, "put", Ab)
      _ <- uploaded(bucket, "uploaded", Ab)
      _ <- oneAfterAnother(Seq("put", "uploaded")): source =>
        for
          kept <- copy(bucket, source, "copy")
          described <- copy(bucket, source, "copy", metadata = Some(Changed))
          replaced <- copy(bucket, source, "copy", Some(C))
          stored <- tagsOf(bucket, "copy")
          _ <- copy(bucket, source, source, metadata = Some(Changed))
          onto <- tagsOf(bucket, source)
          _ <- copy(bucket, source, source, Some(C), Some(Changed))
          ontoReplaced <- tagsOf(bucket, source)
        yield
          assert((kept.tags, described.tags, replaced.tags, stored) == (Ab, Ab, C, C), source)
          assert((onto, ontoReplaced) == (Ab, C), source)
    yield succeed

  conformance("putObjectTags changes an object's tags alone"):
    for
      bucket <- newBucket()
      _ <- put(bucket, "put")
      _ <- uploaded(bucket, "uploaded", C)
      _ <- oneAfterAnother(Seq("put", "uploaded")): key =>
        for
          before <- head(bucket, key)
          _ <- past(bucket, before.lastModified)
          _ <- oneAfterAnother(Seq(Ab, Ab, Largest, C, ObjectTags.Empty, ObjectTags.Empty)): next =>
            for
              _ <- putTags(bucket, key, next)
              after <- head(bucket, key)
              listed <- backend.listObjects(ListObjectsRequest(Always, bucket, prefix = key))
              text <- content(bucket, key)
            yield
              assert(after == before.copy(tags = next), key)
              assert(listed.objects.map(_.tags) == Vector(next), key)
              assert(text == key)
        yield ()
    yield succeed

  conformance("the tags of a copy and of its source change apart"):
    for
      bucket <- newBucket()
      _ <- uploaded(bucket, "source", Ab)
      _ <- copy(bucket, "source", "copy")
      _ <- putTags(bucket, "copy", C)
      first <- tagsOf(bucket, "source")
      _ <- putTags(bucket, "source", ObjectTags.Empty)
      second <- tagsOf(bucket, "copy")
      _ <- backend.deleteObject(DeleteObjectRequest(Always, bucket, "source"))
      _ <- settle()
      third <- tagsOf(bucket, "copy")
      text <- content(bucket, "copy")
    yield
      assert((first, second, third) == (Ab, C, C))
      assert(text == "source")

  conformance("a copy's selectSource sees the tags that are copied, and its refusal copies nothing"):
    @volatile var seen = Option.empty[ObjectTags]
    for
      bucket <- newBucket()
      _ <- put(bucket, "source", Ab)
      _ <- failure[S3Error.AccessDenied](backend.copyObject(CopyObjectRequest(Always, Always, bucket, "copy",
        CopySource(bucket, "source"), ObjectOwner, selectSource = info =>
          seen = Some(info.tags)
          Left(S3Error.AccessDenied()))))
      _ <- failure[S3Error.NoSuchKey](head(bucket, "copy"))
    yield assert(seen.contains(Ab))

  conformance("putObjectTags is checked before it does anything, and of a missing object or bucket fails"):
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    val calls = AtomicInteger()
    val missing = uniqueBucket()
    for
      bucket <- newBucket()
      owner <- backend.headBucket(HeadBucketRequest(Always, bucket)).map(_.owner)
      _ <- put(bucket, "o", Ab)
      _ <- failure[S3Error.AccessDenied](putTags(bucket, "o", C, refuse))
      _ <- failure[S3Error.AccessDenied](putTags(bucket, "none", C, refuse))
      kept <- tagsOf(bucket, "o")
      _ <- putTags(bucket, "o", C, access =>
        calls.incrementAndGet()
        Either.cond(access.owner == owner, (), S3Error.AccessDenied()))
      changed <- tagsOf(bucket, "o")
      _ <- failure[S3Error.NoSuchKey](putTags(bucket, "none", C))
      _ <- failure[S3Error.NoSuchKey](head(bucket, "none"))
      _ <- failure[S3Error.NoSuchBucket](putTags(missing, "o", C))
    yield
      assert((kept, changed) == (Ab, C))
      assert(calls.get > 0)
