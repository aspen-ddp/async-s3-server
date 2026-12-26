package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.ByteBuffer
import scala.concurrent.Future
import scala.util.{Failure, Success, Try}

/** Permissions: a backend calls each request's check, on the bucket it uses, before it does anything else. The checks
  * are the core's ([[Authorization.authorize]]).
  */
trait AccessConformance extends ConformanceSupport:
  import Permission.{Read, Write}

  /** Replaces the rights of the accounts that do not own `bucket`, as the backend's administration would. */
  protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]): Future[Unit]

  private def check(account: AccountId, action: S3Action, bucket: String, key: String = ""): Authorize =
    Authorization.authorize(account, action, bucket, Option(key).filter(_.nonEmpty))

  /** `bucket` of `owner` holds `k`, `doomed`, `doomed2` and two uploads of `up`: `upload`, with `part`, and `aborted`.
    * `others`, the stranger's own, holds `k` and an upload of `up`, `theirs`.
    */
  private final case class World(owner: AccountId, stranger: AccountId, bucket: String, others: String,
    part: PartInfo, upload: String, aborted: String, theirs: String)

  private def startUpload(bucket: String): Future[String] =
    backend.createMultipartUpload(CreateUploadRequest(Always, bucket, "up", ObjectOwner)).map(_.uploadId)

  private def uploadRequest(authorize: Authorize, bucket: String, uploadId: String, n: Int,
    body: ByteStream, data: Array[Byte]): UploadPartRequest =
    UploadPartRequest(authorize, bucket, "up", uploadId, n, data.length.toLong, body,
      Future.successful(digestsOf(data)))

  private def putRequest(authorize: Authorize, bucket: String, key: String, body: ByteStream, data: Array[Byte],
    precondition: Option[WritePrecondition] = None): PutObjectRequest =
    PutObjectRequest(authorize, bucket, key, data.length.toLong, body, Future.successful(digestsOf(data)), ObjectOwner,
      precondition = precondition)

  private def world(): Future[World] =
    val (bucket, others, data) = (uniqueBucket(), uniqueBucket(), bytes("part"))
    for
      owner <- newAccount()
      stranger <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      _ <- backend.createBucket(CreateBucketRequest(others, stranger))
      _ <- oneAfterAnother(Seq(bucket -> "k", bucket -> "doomed", bucket -> "doomed2", others -> "k")): (b, key) =>
        putBytes(b, key, bytes("data"))
      upload <- startUpload(bucket)
      part <- backend.uploadPart(uploadRequest(Always, bucket, upload, 1, ByteStream(data), data))
      aborted <- startUpload(bucket)
      theirs <- startUpload(others)
    yield World(owner, stranger, bucket, others, part, upload, aborted, theirs)

  /** Everything stored in `bucket`. */
  private def stored(bucket: String): Future[Any] =
    for
      info <- backend.headBucket(HeadBucketRequest(Always, bucket))
      objects <- backend.listObjects(ListObjectsRequest(Always, bucket))
      uploads <- backend.listMultipartUploads(ListUploadsRequest(Always, bucket))
      parts <- oneAfterAnother(uploads.uploads): u =>
        backend.listParts(ListPartsRequest(Always, bucket, u.key, u.uploadId))
    yield (info, objects, uploads, parts)

  private def state(w: World): Future[Any] = stored(w.bucket).zip(stored(w.others))

  /** An operation of the stranger, and whether a read and a write grant on `World.bucket` allow it: either of those
    * marked, or with `both`, only the two together.
    */
  private final case class Op(name: String, read: Boolean, write: Boolean, run: () => Future[Any],
    both: Boolean = false):
    def allows(rights: Set[Permission]): Boolean =
      if both then rights(Read) && rights(Write)
      else (read && rights(Read)) || (write && rights(Write))

  /** An operation that no case here allows. */
  private def forbidden(name: String)(run: => Future[Any]): Op = Op(name, false, false, () => run)

  /** `deleteObjects` of one object, failing with that key's error. */
  private def deleteOne(authorize: ObjectIdentifier => Authorize, bucket: String, id: ObjectIdentifier)
    : Future[DeleteResult] =
    backend.deleteObjects(DeleteObjectsRequest(authorize, bucket, Vector(id))).flatMap: results =>
      results.head._2.fold(Future.failed, Future.successful)

  /** Every operation with a check, in an order in which each still finds what it needs after those before it. */
  private def operations(w: World): Seq[Op] =
    import S3Action as A
    val b = w.bucket
    def on(action: A, key: String = ""): Authorize = check(w.stranger, action, b, key)
    def theirs(action: A, key: String): Authorize = check(w.stranger, action, w.others, key)
    val data = bytes("changed")
    Seq(
      Op("headBucket", true, false, () => backend.headBucket(HeadBucketRequest(on(A.ListBucket), b))),
      Op("listObjects", true, false, () => backend.listObjects(ListObjectsRequest(on(A.ListBucket), b))),
      Op("listMultipartUploads", true, true, () =>
        backend.listMultipartUploads(ListUploadsRequest(on(A.ListBucketMultipartUploads), b))),
      Op("getObject", true, false, () =>
        backend.getObject(GetObjectRequest(on(A.GetObject, "k"), b, "k")).flatMap(bodyOf)),
      Op("getObject of a part", true, false, () => backend.getObject(
        GetObjectRequest(on(A.GetObject, "k"), b, "k", partNumber = Some(1))).flatMap(bodyOf)),
      Op("headObject", true, false, () => backend.headObject(HeadObjectRequest(on(A.GetObject, "k"), b, "k"))),
      Op("putObject", false, true, () =>
        backend.putObject(putRequest(on(A.PutObject, "new"), b, "new", ByteStream(data), data))),
      Op("copyObject into the bucket", false, true, () =>
        backend.copyObject(CopyObjectRequest(on(A.PutObject, "copy"), theirs(A.GetObject, "k"), b, "copy",
          CopySource(w.others, "k"), w.stranger))),
      Op("copyObject from the bucket", true, false, () =>
        backend.copyObject(CopyObjectRequest(theirs(A.PutObject, "copy"), on(A.GetObject, "k"), w.others, "copy",
          CopySource(b, "k"), w.stranger))),
      Op("copyObject within the bucket", true, true, () =>
        backend.copyObject(CopyObjectRequest(on(A.PutObject, "same"), on(A.GetObject, "k"), b, "same",
          CopySource(b, "k"), w.stranger)), both = true),
      Op("deleteObject", false, true, () =>
        backend.deleteObject(DeleteObjectRequest(on(A.DeleteObject, "doomed"), b, "doomed"))),
      Op("deleteObjects", false, true, () =>
        deleteOne(id => on(A.DeleteObject, id.key), b, ObjectIdentifier("doomed2"))),
      Op("createMultipartUpload", false, true, () =>
        backend.createMultipartUpload(CreateUploadRequest(on(A.PutObject, "up"), b, "up", w.stranger))),
      Op("uploadPart", false, true, () =>
        backend.uploadPart(uploadRequest(on(A.PutObject, "up"), b, w.upload, 2, ByteStream(data), data))),
      Op("uploadPartCopy into the bucket", false, true, () =>
        backend.uploadPartCopy(UploadPartCopyRequest(on(A.PutObject, "up"), theirs(A.GetObject, "k"), b, "up",
          w.upload, 3, CopySource(w.others, "k")))),
      Op("uploadPartCopy from the bucket", true, false, () =>
        backend.uploadPartCopy(UploadPartCopyRequest(theirs(A.PutObject, "up"), on(A.GetObject, "k"), w.others, "up",
          w.theirs, 1, CopySource(b, "k")))),
      Op("uploadPartCopy within the bucket", true, true, () =>
        backend.uploadPartCopy(UploadPartCopyRequest(on(A.PutObject, "up"), on(A.GetObject, "k"), b, "up", w.upload, 4,
          CopySource(b, "k"))), both = true),
      Op("listParts", false, true, () =>
        backend.listParts(ListPartsRequest(on(A.ListMultipartUploadParts, "up"), b, "up", w.upload))),
      Op("completeMultipartUpload", false, true, () =>
        backend.completeMultipartUpload(CompleteUploadRequest(on(A.PutObject, "up"), b, "up", w.upload,
          Vector(CompletedPart(1, w.part.etag))))),
      Op("abortMultipartUpload", false, true, () =>
        backend.abortMultipartUpload(AbortUploadRequest(on(A.AbortMultipartUpload, "up"), b, "up", w.aborted))),
      Op("deleteBucket", false, false, () => backend.deleteBucket(DeleteBucketRequest(on(A.DeleteBucket), b))))

  /** Whether `f` succeeds (true) or is refused (false); any other failure is the result's. */
  private def permitted(f: Future[Any]): Future[Boolean] = f.transform:
    case Success(_) => Success(true)
    case Failure(_: S3Error.AccessDenied) => Success(false)
    case Failure(e) => Failure(e)

  /** Whether each operation was permitted; another failure fails the test, naming the operation. */
  private def outcomes(ops: Seq[Op]): Future[Vector[(String, Boolean)]] =
    oneAfterAnother(ops): op =>
      permitted(Future.delegate(op.run())).transform:
        case Success(allowed) => Success(op.name -> allowed)
        case Failure(e) => Try(fail(s"${op.name}: $e", e))

  conformance("a stranger is refused every operation, and changes nothing"):
    for
      w <- world()
      before <- state(w)
      got <- outcomes(operations(w))
      _ <- settle()
      after <- state(w)
    yield
      assert(got == operations(w).map(_.name -> false))
      assert(after == before)

  conformance("a refused putObject and uploadPart cancel the body, unread"):
    val data = bytes("changed")
    val (put, sent) = (RecordingStream(data), RecordingStream(data))
    for
      w <- world()
      _ <- failure[S3Error.AccessDenied](backend.putObject(
        putRequest(check(w.stranger, S3Action.PutObject, w.bucket, "new"), w.bucket, "new", put, data)))
      _ <- failure[S3Error.AccessDenied](backend.uploadPart(uploadRequest(
        check(w.stranger, S3Action.PutObject, w.bucket, "up"), w.bucket, w.upload, 2, sent, data)))
    yield
      assert(put.reads == 0 && put.cancelled)
      assert(sent.reads == 0 && sent.cancelled)

  for rights <- Seq(Set(Read), Set(Write), Set(Read, Write)) do
    conformance(s"a grant of ${rights.mkString(" and ")} allows its operations, and no others"):
      for
        w <- world()
        _ <- setGrants(w.bucket, Map(w.stranger -> rights))
        got <- outcomes(operations(w))
      yield assert(got == operations(w).map(op => op.name -> op.allows(rights)))

  conformance("a revoked grant refuses the next call"):
    def put(w: World) =
      val data = bytes("theirs")
      val authorize = check(w.stranger, S3Action.PutObject, w.bucket, "new")
      backend.putObject(putRequest(authorize, w.bucket, "new", ByteStream(data), data))
    def get(w: World) =
      backend.getObject(GetObjectRequest(check(w.stranger, S3Action.GetObject, w.bucket, "k"), w.bucket, "k"))
        .flatMap(bodyOf)
    for
      w <- world()
      _ <- setGrants(w.bucket, Map(w.stranger -> Set(Read, Write)))
      _ <- put(w)
      _ <- get(w)
      _ <- setGrants(w.bucket, Map.empty)
      _ <- failure[S3Error.AccessDenied](put(w))
      _ <- failure[S3Error.AccessDenied](get(w))
    yield succeed

  conformance("a bucket deleted and recreated by another account refuses the first owner"):
    val name = uniqueBucket()
    for
      first <- newAccount()
      second <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(name, first))
      list = ListObjectsRequest(check(first, S3Action.ListBucket, name), name)
      _ <- backend.listObjects(list)
      _ <- backend.deleteBucket(DeleteBucketRequest(check(first, S3Action.DeleteBucket, name), name))
      _ <- backend.createBucket(CreateBucketRequest(name, second))
      _ <- failure[S3Error.AccessDenied](backend.listObjects(list))
      data = bytes("late")
      _ <- failure[S3Error.AccessDenied](backend.putObject(
        putRequest(check(first, S3Action.PutObject, name, "k"), name, "k", ByteStream(data), data)))
      listed <- backend.listObjects(ListObjectsRequest(Always, name))
    yield assert(listed.objects.isEmpty)

  conformance("a refusal wins over a missing key or upload, and over a false condition"):
    var selected = false
    val select: ObjectInfo => Either[S3Error, Unit] = _ =>
      selected = true
      Left(S3Error.PreconditionFailed("select"))
    def refused(w: World): Seq[Op] =
      import S3Action as A
      val (b, o) = (w.bucket, w.others)
      def on(action: A, key: String): Authorize = check(w.stranger, action, b, key)
      def theirs(action: A, key: String): Authorize = check(w.stranger, action, o, key)
      val data = bytes("changed")
      val no = DeleteCondition(etag = Some("no"))
      def put(key: String, precondition: WritePrecondition) =
        backend.putObject(putRequest(on(A.PutObject, key), b, key, ByteStream(data), data, Some(precondition)))
      def copyInto(from: String) =
        CopyObjectRequest(on(A.PutObject, "k"), theirs(A.GetObject, from), b, "k", CopySource(o, from), w.stranger)
      def copyOut(from: String) =
        CopyObjectRequest(theirs(A.PutObject, "copy"), on(A.GetObject, from), o, "copy", CopySource(b, from),
          w.stranger)
      def partInto(uploadId: String, from: String) = UploadPartCopyRequest(on(A.PutObject, "up"),
        theirs(A.GetObject, from), b, "up", uploadId, 2, CopySource(o, from))
      def partOut(from: String) = UploadPartCopyRequest(theirs(A.PutObject, "up"), on(A.GetObject, from), o, "up",
        w.theirs, 1, CopySource(b, from))
      Seq(
        forbidden("getObject, no key")(backend.getObject(GetObjectRequest(on(A.GetObject, "no"), b, "no"))),
        forbidden("headObject, no key")(backend.headObject(HeadObjectRequest(on(A.GetObject, "no"), b, "no"))),
        forbidden("getObject, select")(backend.getObject(GetObjectRequest(on(A.GetObject, "k"), b, "k",
          info => select(info).map(_ => None)))),
        forbidden("putObject, If-Match of no key")(put("no", WritePrecondition.IfMatch("*"))),
        forbidden("putObject, If-None-Match")(put("k", WritePrecondition.IfNoneMatch)),
        forbidden("deleteObject, no key")(backend.deleteObject(DeleteObjectRequest(on(A.DeleteObject, "no"), b, "no"))),
        forbidden("deleteObjects, no key")(deleteOne(id => on(A.DeleteObject, id.key), b, ObjectIdentifier("no"))),
        forbidden("deleteObject, condition")(
          backend.deleteObject(DeleteObjectRequest(on(A.DeleteObject, "k"), b, "k", condition = Some(no)))),
        forbidden("deleteObjects, condition")(
          deleteOne(id => on(A.DeleteObject, id.key), b, ObjectIdentifier("k", condition = Some(no)))),
        forbidden("copyObject into, no source")(backend.copyObject(copyInto("no"))),
        forbidden("copyObject into, If-None-Match")(
          backend.copyObject(copyInto("k").copy(precondition = Some(WritePrecondition.IfNoneMatch)))),
        forbidden("copyObject from, no source")(backend.copyObject(copyOut("no"))),
        forbidden("copyObject from, select")(backend.copyObject(copyOut("k").copy(selectSource = select))),
        forbidden("uploadPart, no upload")(
          backend.uploadPart(uploadRequest(on(A.PutObject, "up"), b, "none", 2, ByteStream(data), data))),
        forbidden("uploadPartCopy into, no upload")(backend.uploadPartCopy(partInto("none", "k"))),
        forbidden("uploadPartCopy into, no source")(backend.uploadPartCopy(partInto(w.upload, "no"))),
        forbidden("uploadPartCopy from, no source")(backend.uploadPartCopy(partOut("no"))),
        forbidden("uploadPartCopy from, select")(backend.uploadPartCopy(
          partOut("k").copy(select = info => select(info).map(_ => None)))),
        forbidden("listParts, no upload")(
          backend.listParts(ListPartsRequest(on(A.ListMultipartUploadParts, "up"), b, "up", "none"))),
        forbidden("completeMultipartUpload, no upload")(backend.completeMultipartUpload(
          CompleteUploadRequest(on(A.PutObject, "up"), b, "up", "none", Vector(CompletedPart(1, w.part.etag))))),
        forbidden("completeMultipartUpload, If-Match")(backend.completeMultipartUpload(
          CompleteUploadRequest(on(A.PutObject, "up"), b, "up", w.upload, Vector(CompletedPart(1, w.part.etag)),
            Some(WritePrecondition.IfMatch("no"))))),
        forbidden("abortMultipartUpload, no upload")(backend.abortMultipartUpload(
          AbortUploadRequest(on(A.AbortMultipartUpload, "up"), b, "up", "none"))))
    // Within one bucket, by a caller who may write there and so passes the target's check.
    def writer(w: World): Seq[Op] =
      val b = w.bucket
      val target = check(w.stranger, S3Action.PutObject, b, "up")
      def source(key: String) = check(w.stranger, S3Action.GetObject, b, key)
      def copy(from: String) =
        CopyObjectRequest(target, source(from), b, "same", CopySource(b, from), w.stranger)
      def part(from: String) =
        UploadPartCopyRequest(target, source(from), b, "up", w.aborted, 1, CopySource(b, from))
      Seq(
        forbidden("copyObject within, no source")(backend.copyObject(copy("no"))),
        forbidden("copyObject within, select")(backend.copyObject(copy("k").copy(selectSource = select))),
        forbidden("uploadPartCopy within, no source")(backend.uploadPartCopy(part("no"))),
        forbidden("uploadPartCopy within, select")(
          backend.uploadPartCopy(part("k").copy(select = info => select(info).map(_ => None)))))
    def complete(w: World, account: AccountId): Future[ObjectInfo] =
      backend.completeMultipartUpload(CompleteUploadRequest(check(account, S3Action.PutObject, w.bucket, "up"),
        w.bucket, "up", w.upload, Vector(CompletedPart(1, w.part.etag))))
    for
      w <- world()
      got <- outcomes(refused(w))
      _ <- complete(w, w.owner)
      repeated <- outcomes(Seq(forbidden("completeMultipartUpload, repeated")(complete(w, w.stranger))))
      _ <- setGrants(w.bucket, Map(w.stranger -> Set(Write)))
      written <- outcomes(writer(w))
    yield
      assert((got ++ repeated ++ written).filter(_._2).isEmpty)
      assert(!selected)

  conformance("deleteObjects allows one key and refuses another"):
    for
      w <- world()
      results <- backend.deleteObjects(DeleteObjectsRequest(
        id => check(if id.key == "doomed" then w.owner else w.stranger, S3Action.DeleteObject, w.bucket, id.key),
        w.bucket, Vector(ObjectIdentifier("k"), ObjectIdentifier("doomed"))))
      listed <- backend.listObjects(ListObjectsRequest(Always, w.bucket))
    yield
      assert(results.map(_._1.key) == Vector("k", "doomed"))
      assert(results(0)._2.left.exists(_.isInstanceOf[S3Error.AccessDenied]))
      assert(results(1)._2.isRight)
      assert(listed.objects.map(_.key) == Vector("doomed2", "k"))

  conformance("deleteObjects asks for each mention of a key"):
    val refused = ObjectIdentifier("k", condition = Some(DeleteCondition(size = Some(0))))
    for
      w <- world()
      results <- backend.deleteObjects(DeleteObjectsRequest(
        id => check(if id == refused then w.stranger else w.owner, S3Action.DeleteObject, w.bucket, id.key),
        w.bucket, Vector(refused, ObjectIdentifier("k"))))
      listed <- backend.listObjects(ListObjectsRequest(Always, w.bucket))
    yield
      assert(results(0)._2.left.exists(_.isInstanceOf[S3Error.AccessDenied]))
      assert(results(1)._2.isRight)
      assert(!listed.objects.exists(_.key == "k"))

  conformance("a putObject whose bucket another account recreates while its body is read stores nothing there"):
    val (name, data) = (uniqueBucket(), bytes("late"))
    for
      first <- newAccount()
      second <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(name, first))
      recreate = () =>
        backend.deleteBucket(DeleteBucketRequest(check(first, S3Action.DeleteBucket, name), name))
          .flatMap(_ => backend.createBucket(CreateBucketRequest(name, second)))
      body = InterruptedStream(data, recreate)
      error <- failure[S3Error](backend.putObject(
        putRequest(check(first, S3Action.PutObject, name, "k"), name, "k", body, data)))
      _ <- settle()
      bucket <- backend.headBucket(HeadBucketRequest(Always, name))
      listed <- backend.listObjects(ListObjectsRequest(Always, name))
    yield
      assert(error.isInstanceOf[S3Error.AccessDenied] || error.isInstanceOf[S3Error.NoSuchBucket], error)
      assert(bucket.owner == second)
      assert(listed.objects.isEmpty)

  /** A body of `data` whose first read waits for `interrupt`. */
  private final class InterruptedStream(data: Array[Byte], interrupt: () => Future[Any]) extends ByteStream:
    private val inner = ByteStream(data)
    private var interrupted = false
    def read(): Future[Option[ByteBuffer]] =
      if interrupted then inner.read()
      else
        interrupted = true
        interrupt().flatMap(_ => inner.read())
    def cancel(): Unit = inner.cancel()
