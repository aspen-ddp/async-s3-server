package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.{AccountId, Anonymous, Requester}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, ReadAccess, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success, Try}

/** A bucket's Object Ownership setting and its ACL: kept, replaced and deleted with their bucket, and part of the
  * access that every other call is checked on. And the ACL of an object: kept as its write gave it, until PutObjectAcl
  * changes it alone, and part of the info that every read is judged on.
  */
trait AclConformance extends ConformanceSupport:
  import ObjectOwnership.{BucketOwnerEnforced, ObjectWriter}

  private def ownershipOf(bucket: String): Future[Option[ObjectOwnership]] =
    backend.getBucketOwnership(GetBucketOwnershipRequest(Always, bucket))

  private def own(bucket: String, ownership: ObjectOwnership, authorize: Authorize = Always): Future[Unit] =
    backend.putBucketOwnership(PutBucketOwnershipRequest(authorize, bucket, ownership))

  private def disown(bucket: String): Future[Unit] =
    backend.deleteBucketOwnership(DeleteBucketOwnershipRequest(Always, bucket))

  private def putAcl(bucket: String, acl: CannedAcl, authorize: Authorize = Always): Future[Unit] =
    backend.putBucketAcl(PutBucketAclRequest(authorize, bucket, acl))

  private def putBlock(bucket: String, block: PublicAccessBlock): Future[Unit] =
    backend.putPublicAccessBlock(PutPublicAccessBlockRequest(Always, bucket, block))

  /** The ownership and the ACL that a call on `bucket` is checked on. */
  private def judgedOn(bucket: String): Future[(Option[ObjectOwnership], CannedAcl)] =
    @volatile var seen = Option.empty[BucketAccess]
    val look: Authorize = access =>
      seen = Some(access)
      Right(())
    backend.headBucket(HeadBucketRequest(look, bucket)).map(_ => (seen.get.ownership, seen.get.acl))

  /** A fresh bucket with ACLs on and nothing blocked, that holds `k`. */
  private def aclBucket(): Future[String] =
    for
      bucket <- newBucket()
      _ <- putBytes(bucket, "k", bytes("k"))
      _ <- own(bucket, ObjectWriter)
      _ <- backend.deletePublicAccessBlock(DeletePublicAccessBlockRequest(Always, bucket))
    yield bucket

  private def list(who: Requester, bucket: String): Future[Vector[String]] =
    val authorize = Authorization.authorize(who, S3Action.ListBucket, bucket, None)
    backend.listObjects(ListObjectsRequest(authorize, bucket)).map(_.objects.map(_.key))

  private def denied(f: Future[?]): Future[S3Error.AccessDenied] = failure[S3Error.AccessDenied](f)

  conformance("a new bucket has ACLs off and a private ACL, also under the name of one that had them on"):
    val bucket = uniqueBucket()
    def assertNew() =
      for
        ownership <- ownershipOf(bucket)
        judged <- judgedOn(bucket)
      yield
        assert(ownership.contains(BucketOwnerEnforced))
        assert(judged == (Some(BucketOwnerEnforced), CannedAcl.Private))
    for
      owner <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      _ <- assertNew()
      _ <- failure[S3Error.AccessControlListNotSupported](putAcl(bucket, CannedAcl.PublicRead))
      _ <- putAcl(bucket, CannedAcl.Private)
      _ <- own(bucket, ObjectWriter)
      _ <- backend.deletePublicAccessBlock(DeletePublicAccessBlockRequest(Always, bucket))
      _ <- putAcl(bucket, CannedAcl.PublicRead)
      _ <- list(Anonymous, bucket)
      _ <- backend.deleteBucket(DeleteBucketRequest(Always, bucket))
      _ <- backend.createBucket(CreateBucketRequest(bucket, owner))
      _ <- denied(list(Anonymous, bucket))
      result <- assertNew()
    yield result

  conformance("a bucket is created with the ownership asked for"):
    for
      owner <- newAccount()
      made <- oneAfterAnother(ObjectOwnership.values.toSeq): ownership =>
        val bucket = uniqueBucket()
        for
          _ <- backend.createBucket(CreateBucketRequest(bucket, owner, ownership))
          got <- ownershipOf(bucket)
          judged <- judgedOn(bucket)
        yield (got, judged)
    yield assert(made == ObjectOwnership.values.toVector.map(o => (Some(o), (Some(o), CannedAcl.Private))))

  conformance("the ownership and a bucket's ACL are put, replaced and removed, and every call is judged on them"):
    for
      bucket <- aclBucket()
      owned <- oneAfterAnother(ObjectOwnership.values.toSeq): ownership =>
        for
          _ <- own(bucket, ownership)
          got <- ownershipOf(bucket)
          (judged, _) <- judgedOn(bucket)
        yield (got, judged)
      _ <- disown(bucket)
      removed <- ownershipOf(bucket)
      (removedJudged, _) <- judgedOn(bucket)
      _ <- disown(bucket)
      // Without a setting the ACLs are on
      acls <- oneAfterAnother(Seq(CannedAcl.PublicRead, CannedAcl.AuthenticatedRead, CannedAcl.Private)): acl =>
        putAcl(bucket, acl).flatMap(_ => judgedOn(bucket))
    yield
      assert(owned == ObjectOwnership.values.toVector.map(o => (Some(o), Some(o))))
      assert(removed.isEmpty && removedJudged.isEmpty)
      assert(acls == Vector(CannedAcl.PublicRead, CannedAcl.AuthenticatedRead, CannedAcl.Private).map((None, _)))

  conformance("listing by ACL stops at the next request after private, ignoring and turning off"):
    for
      bucket <- aclBucket()
      account <- newAccount()
      _ <- denied(list(Anonymous, bucket))
      _ <- putAcl(bucket, CannedAcl.AuthenticatedRead)
      byAccount <- list(account, bucket)
      _ <- denied(list(Anonymous, bucket))
      _ <- putAcl(bucket, CannedAcl.PublicRead)
      unsigned <- list(Anonymous, bucket)
      _ <- putAcl(bucket, CannedAcl.Private)
      _ <- denied(list(Anonymous, bucket))
      _ <- denied(list(account, bucket))
      _ <- putAcl(bucket, CannedAcl.PublicRead)
      _ <- putBlock(bucket, PublicAccessBlock(ignorePublicAcls = true))
      _ <- denied(list(Anonymous, bucket))
      _ <- denied(list(account, bucket))
      _ <- putBlock(bucket, PublicAccessBlock())
      again <- list(Anonymous, bucket)
      // ACLs are turned off once the ACL is private
      _ <- failure[S3Error.InvalidBucketAclWithObjectOwnership](own(bucket, BucketOwnerEnforced))
      _ <- putAcl(bucket, CannedAcl.Private)
      _ <- own(bucket, BucketOwnerEnforced)
      _ <- denied(list(Anonymous, bucket))
      _ <- failure[S3Error.AccessControlListNotSupported](putAcl(bucket, CannedAcl.PublicRead))
      _ <- denied(list(Anonymous, bucket))
    yield assert((byAccount, unsigned, again) == (Vector("k"), Vector("k"), Vector("k")))

  conformance("BlockPublicAcls refuses a new public ACL and leaves the one there"):
    for
      bucket <- aclBucket()
      _ <- putAcl(bucket, CannedAcl.PublicRead)
      _ <- putBlock(bucket, PublicAccessBlock(blockPublicAcls = true))
      _ <- denied(putAcl(bucket, CannedAcl.AuthenticatedRead))
      _ <- denied(putAcl(bucket, CannedAcl.PublicRead))
      kept <- list(Anonymous, bucket)
      _ <- putAcl(bucket, CannedAcl.Private)
      judged <- judgedOn(bucket)
    yield
      assert(kept == Vector("k"))
      assert(judged == (Some(ObjectWriter), CannedAcl.Private))

  conformance("each call on the ownership or a bucket's ACL is checked before it does anything"):
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    for
      bucket <- aclBucket()
      _ <- putAcl(bucket, CannedAcl.PublicRead)
      _ <- denied(backend.getBucketOwnership(GetBucketOwnershipRequest(refuse, bucket)))
      _ <- denied(own(bucket, ObjectOwnership.BucketOwnerPreferred, refuse))
      _ <- denied(backend.deleteBucketOwnership(DeleteBucketOwnershipRequest(refuse, bucket)))
      _ <- denied(putAcl(bucket, CannedAcl.Private, refuse))
      judged <- judgedOn(bucket)
    yield assert(judged == (Some(ObjectWriter), CannedAcl.PublicRead))

  conformance("the ownership and the ACL of a missing bucket are NoSuchBucket"):
    val bucket = uniqueBucket()
    for
      _ <- failure[S3Error.NoSuchBucket](ownershipOf(bucket))
      _ <- failure[S3Error.NoSuchBucket](own(bucket, ObjectWriter))
      _ <- failure[S3Error.NoSuchBucket](disown(bucket))
      _ <- failure[S3Error.NoSuchBucket](putAcl(bucket, CannedAcl.Private))
    yield succeed

  /** Runs `first`, starting `other` once `first` has been checked on the bucket and before it commits. Answers what
    * each came to, and what `observe` read as soon as `other` was done, without waiting for `first`.
    */
  private def raced[T](other: () => Future[Unit], observe: () => Future[T])(
    first: Authorize => Future[Unit]): Future[(Try[Unit], Try[Unit], T)] =
    val (started, done) = (AtomicBoolean(), Promise[Try[Unit]]())
    def start(): Unit =
      if started.compareAndSet(false, true) then
        // Scheduled, not called here: a backend may call `authorize` while it holds a lock.
        done.completeWith(Future.delegate(other()).transform(Success(_)))
    val authorize: Authorize = _ =>
      start()
      Right(())
    val ran = first(authorize).transform: result =>
      start()
      Success(result)
    for
      (second, seen) <- done.future.flatMap(result => observe().map(result -> _))
      taken <- ran
    yield (taken, second, seen)

  /** Whether `result` may have committed or not. */
  private def uncertain(result: Try[Unit]): Boolean = result match
    case Failure(_: (S3Error.ServiceUnavailable | S3Error.InternalError)) => true
    case _ => false

  /** Races turning ACLs off against a public ACL, either of them the one under way. */
  private def enforcingRace(enforcingFirst: Boolean): Future[Unit] =
    for
      bucket <- aclBucket()
      enforce = (authorize: Authorize) => own(bucket, BucketOwnerEnforced, authorize)
      publish = (authorize: Authorize) => putAcl(bucket, CannedAcl.PublicRead, authorize)
      (first, second) = if enforcingFirst then (enforce, publish) else (publish, enforce)
      (taken, other, seen) <- raced(() => second(Always), () => judgedOn(bucket))(first)
      _ <- settle()
      last <- judgedOn(bucket)
    yield
      val (enforced, published) = if enforcingFirst then (taken, other) else (other, taken)
      val clue = s"enforced: $enforced, published: $published, then $seen; at the end $last"
      assert(!(enforced.isSuccess && published.isSuccess), clue)
      assert(last != (Some(BucketOwnerEnforced), CannedAcl.PublicRead), clue)
      enforced match
        case Success(_) => assert(last == (Some(BucketOwnerEnforced), CannedAcl.Private), clue)
        case Failure(_: S3Error.InvalidBucketAclWithObjectOwnership) =>
          assert(last == (Some(ObjectWriter), CannedAcl.PublicRead), clue)
        case Failure(e) => if !uncertain(enforced) then fail(clue, e)
      published match
        case Success(_) => assert(last == (Some(ObjectWriter), CannedAcl.PublicRead), clue)
        case Failure(_: S3Error.AccessControlListNotSupported) =>
          assert(last == (Some(BucketOwnerEnforced), CannedAcl.Private), clue)
        case Failure(e) => if !uncertain(published) then fail(clue, e)

  conformance("ACLs are never off under a public ACL, however the two changes race"):
    oneAfterAnother(1 to 20)(i => enforcingRace(i % 2 == 0)).map(_ => succeed)

  conformance("a public ACL put while the block is set at once never lands in a bucket that is blocked"):
    val blocking = PublicAccessBlock(blockPublicAcls = true)
    def round(): Future[Unit] =
      for
        bucket <- aclBucket()
        (put, blocked, first) <- raced(() => putBlock(bucket, blocking), () => judgedOn(bucket)):
          putAcl(bucket, CannedAcl.PublicRead, _)
        // Whatever the race answered, the bucket is blocked from here on.
        _ <- blocked.fold(_ => putBlock(bucket, blocking), Future.successful)
        _ <- denied(putAcl(bucket, CannedAcl.AuthenticatedRead))
        _ <- settle()
        (_, last) <- judgedOn(bucket)
      yield
        val clue = s"block: $blocked, then $first; the ACL's put: $put; at the end $last"
        if blocked.isSuccess && first._2 == CannedAcl.Private then assert(last == CannedAcl.Private, clue)
        put match
          case Success(_) => assert(last == CannedAcl.PublicRead, clue)
          case Failure(_: S3Error.AccessDenied) => assert(last == CannedAcl.Private, clue)
          case Failure(e) => if !uncertain(put) then fail(clue, e)
    oneAfterAnother(1 to 20)(_ => round()).map(_ => succeed)

  private val Changed = ObjectMetadata(contentType = Some("text/changed"))
  private val Described = ObjectMetadata(contentType = Some("text/plain"), user = Vector("colour" -> "blue"))

  private def put(bucket: String, key: String, acl: ObjectAcl = ObjectAcl()): Future[ObjectInfo] =
    val data = bytes(key)
    backend.putObject(PutObjectRequest(Always, bucket, key, data.length.toLong, ByteStream(data),
      Future.successful(digestsOf(data)), ObjectOwner, Described, acl = acl))

  private def head(bucket: String, key: String): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(Always, bucket, key))

  private def copy(bucket: String, from: String, to: String, acl: ObjectAcl = ObjectAcl(),
    metadata: Option[ObjectMetadata] = None): Future[ObjectInfo] =
    backend.copyObject(CopyObjectRequest(Always, Always, bucket, to, CopySource(bucket, from), ObjectOwner, metadata,
      acl = acl))

  /** Uploads `key` in one part. */
  private def upload(bucket: String, key: String, acl: ObjectAcl = ObjectAcl()): Future[ObjectInfo] =
    val data = bytes(key)
    for
      begun <- backend.createMultipartUpload(CreateUploadRequest(Always, bucket, key, ObjectOwner, acl = acl))
      part <- backend.uploadPart(UploadPartRequest(Always, bucket, key, begun.uploadId, 1, data.length.toLong,
        ByteStream(data), Future.successful(digestsOf(data))))
      listed <- backend.listParts(ListPartsRequest(Always, bucket, key, begun.uploadId))
      uploads <- backend.listMultipartUploads(ListUploadsRequest(Always, bucket, prefix = key))
      info <- backend.completeMultipartUpload(CompleteUploadRequest(Always, bucket, key, begun.uploadId,
        Vector(CompletedPart(1, part.etag))))
    yield
      assert(begun.acl == acl && listed.upload.acl == acl && uploads.uploads.map(_.acl) == Vector(acl))
      info

  private def putObjectAcl(bucket: String, key: String, acl: CannedAcl, authorize: Authorize = Always): Future[Unit] =
    backend.putObjectAcl(PutObjectAclRequest(authorize, bucket, key, acl)).map(_ => ())

  /** One read of `key` by `who`, checked as the core does: on the bucket's access, and where that leaves it to the
    * object's ACL, on the info.
    */
  private final class Reading(who: Requester, key: String):
    @volatile private var passed = Option.empty[BucketAccess]

    val authorize: Authorize = access =>
      passed = Some(access)
      Either.cond(Authorization.reading(who, access, key) != ReadAccess.Refused, (), S3Error.AccessDenied())

    def judge(info: ObjectInfo): Either[S3Error, Unit] =
      val allowed = passed.exists: access =>
        Authorization.reading(who, access, key) == ReadAccess.Allowed ||
          Authorization.objectAclAllows(who, access, info.acl)
      Either.cond(allowed, (), S3Error.AccessDenied())

  private def read(who: Requester, bucket: String, key: String): Future[String] =
    val reading = Reading(who, key)
    backend.getObject(GetObjectRequest(reading.authorize, bucket, key, reading.judge(_).map(_ => None)))
      .flatMap(bodyOf).map(String(_, UTF_8))

  /** Whether an unsigned request, and one of an account without a grant, may read `key`. */
  private def readers(bucket: String, key: String): Future[(Boolean, Boolean)] =
    def may(who: Requester): Future[Boolean] = read(who, bucket, key).map(_ => true).recover:
      case _: S3Error.AccessDenied => false
    for
      account <- newAccount()
      unsigned <- may(Anonymous)
      signed <- may(account)
    yield (unsigned, signed)

  private val Acls = for canned <- CannedAcl.values.toSeq; full <- Seq(false, true) yield ObjectAcl(canned, full)

  conformance("each kind of write gives its object the ACL it asks for, and without one takes over none"):
    val writes: Seq[(String, (String, ObjectAcl) => Future[ObjectInfo])] = Seq(
      "put" -> (put(_, "new", _)),
      "copy" -> (copy(_, "source", "new", _)),
      "upload" -> (upload(_, "new", _)))
    for
      bucket <- aclBucket()
      _ <- put(bucket, "source", ObjectAcl(CannedAcl.PublicRead, true))
      made <- oneAfterAnother(for write <- writes; acl <- Acls yield (write, acl)): (write, acl) =>
        val (name, run) = write
        for
          answered <- run(bucket, acl)
          stored <- head(bucket, "new")
          data <- backend.getObject(GetObjectRequest(Always, bucket, "new"))
          _ = data.body.cancel()
          listed <- backend.listObjects(ListObjectsRequest(Always, bucket, prefix = "new"))
          _ <- run(bucket, ObjectAcl())
          after <- head(bucket, "new")
        yield
          assert(answered.acl == acl && stored.acl == acl && data.info.acl == acl, name)
          assert(listed.objects.map(_.acl) == Vector(acl), name)
          assert(after.acl == ObjectAcl(), name)
      source <- head(bucket, "source")
    yield
      assert(made.size == writes.size * Acls.size)
      assert(source.acl == ObjectAcl(CannedAcl.PublicRead, true))

  conformance("a copy onto itself does not keep the object's ACL"):
    for
      bucket <- aclBucket()
      _ <- put(bucket, "o", ObjectAcl(CannedAcl.PublicRead, true))
      _ <- copy(bucket, "o", "o", metadata = Some(Changed))
      reset <- head(bucket, "o")
      _ <- copy(bucket, "o", "o", ObjectAcl(CannedAcl.AuthenticatedRead), Some(Described))
      set <- head(bucket, "o")
    yield assert((reset.acl, set.acl) == (ObjectAcl(), ObjectAcl(CannedAcl.AuthenticatedRead)))

  conformance("putObjectAcl changes an object's canned ACL alone, and not that of its copies"):
    val writes: Seq[(String, (String, ObjectAcl) => Future[ObjectInfo])] =
      Seq("put" -> (put(_, "put", _)), "uploaded" -> (upload(_, "uploaded", _)))
    for
      bucket <- aclBucket()
      _ <- oneAfterAnother(for write <- writes; full <- Seq(false, true) yield (write, full)): (write, full) =>
        val (key, run) = write
        for
          _ <- run(bucket, ObjectAcl(bucketOwnerFullControl = full))
          before <- head(bucket, key)
          _ <- copy(bucket, key, "copy", ObjectAcl(CannedAcl.AuthenticatedRead))
          _ <- oneAfterAnother(CannedAcl.values.toSeq ++ CannedAcl.values.reverse): acl =>
            for
              _ <- putObjectAcl(bucket, key, acl)
              after <- head(bucket, key)
              text <- content(bucket, key)
              copied <- head(bucket, "copy")
            yield
              assert(after == before.copy(acl = ObjectAcl(acl, full)), key)
              assert(text == key)
              assert(copied.acl == ObjectAcl(CannedAcl.AuthenticatedRead), key)
        yield ()
    yield succeed

  conformance("reading by an object's ACL stops at the next request after private, ignoring and turning off"):
    for
      bucket <- aclBucket()
      _ <- put(bucket, "o", ObjectAcl(CannedAcl.PublicRead))
      _ <- put(bucket, "p")
      public <- readers(bucket, "o")
      neighbour <- readers(bucket, "p")
      _ <- putObjectAcl(bucket, "o", CannedAcl.AuthenticatedRead)
      accounts <- readers(bucket, "o")
      _ <- putObjectAcl(bucket, "o", CannedAcl.Private)
      closed <- readers(bucket, "o")
      _ <- putObjectAcl(bucket, "o", CannedAcl.PublicRead)
      _ <- putBlock(bucket, PublicAccessBlock(ignorePublicAcls = true))
      ignored <- readers(bucket, "o")
      _ <- putBlock(bucket, PublicAccessBlock(blockPublicAcls = true))
      blocked <- readers(bucket, "o")
      _ <- own(bucket, BucketOwnerEnforced)
      off <- readers(bucket, "o")
      _ <- own(bucket, ObjectWriter)
      on <- readers(bucket, "o")
      // Closed while ACLs were off, it is not public once they are on
      _ <- own(bucket, BucketOwnerEnforced)
      _ <- putObjectAcl(bucket, "o", CannedAcl.Private)
      _ <- own(bucket, ObjectWriter)
      closedWhileOff <- readers(bucket, "o")
    yield
      assert((public, accounts) == ((true, true), (false, true)))
      assert(Seq(neighbour, closed, ignored, off, closedWhileOff).forall(_ == (false, false)))
      assert((blocked, on) == ((true, true), (true, true)))

  conformance("another account copies a public object, whole and in part, and no private one"):
    for
      bucket <- aclBucket()
      reader <- newAccount()
      target = uniqueBucket()
      _ <- backend.createBucket(CreateBucketRequest(target, reader))
      _ <- put(bucket, "open", ObjectAcl(CannedAcl.PublicRead))
      _ <- put(bucket, "closed")
      begun <- backend.createMultipartUpload(CreateUploadRequest(Always, target, "parts", reader))
      whole = (key: String) =>
        val reading = Reading(reader, key)
        backend.copyObject(CopyObjectRequest(Always, reading.authorize, target, "whole", CopySource(bucket, key),
          reader, selectSource = reading.judge))
      part = (key: String) =>
        val reading = Reading(reader, key)
        backend.uploadPartCopy(UploadPartCopyRequest(Always, reading.authorize, target, "parts", begun.uploadId, 1,
          CopySource(bucket, key), reading.judge(_).map(_ => Some(ByteRange(1, 2)))))
      _ <- denied(whole("closed"))
      _ <- denied(part("closed"))
      _ <- failure[S3Error.NoSuchKey](head(target, "whole"))
      copied <- whole("open")
      text <- content(target, "whole")
      partCopied <- part("open")
      _ <- backend.completeMultipartUpload(CompleteUploadRequest(Always, target, "parts", begun.uploadId,
        Vector(CompletedPart(1, partCopied.etag))))
      partText <- content(target, "parts")
    yield
      assert(copied.acl == ObjectAcl())
      assert((text, partText) == ("open", "pe"))

  conformance("putObjectAcl is checked before it does anything, and of a missing object or bucket fails"):
    val refuse: Authorize = _ => Left(S3Error.AccessDenied())
    val missing = uniqueBucket()
    for
      bucket <- aclBucket()
      _ <- put(bucket, "o", ObjectAcl(CannedAcl.PublicRead))
      _ <- denied(putObjectAcl(bucket, "o", CannedAcl.Private, refuse))
      _ <- denied(putObjectAcl(bucket, "none", CannedAcl.Private, refuse))
      kept <- head(bucket, "o")
      // The check judges the ACL too, on the bucket as it is
      _ <- putBlock(bucket, PublicAccessBlock(blockPublicAcls = true))
      _ <- denied(putObjectAcl(bucket, "o", CannedAcl.AuthenticatedRead,
        Authorization.takesAcl(_, CannedAcl.AuthenticatedRead)))
      still <- head(bucket, "o")
      _ <- failure[S3Error.NoSuchKey](putObjectAcl(bucket, "none", CannedAcl.Private))
      _ <- failure[S3Error.NoSuchKey](head(bucket, "none"))
      _ <- failure[S3Error.NoSuchBucket](putObjectAcl(missing, "o", CannedAcl.Private))
    yield assert((kept.acl, still.acl) == (ObjectAcl(CannedAcl.PublicRead), ObjectAcl(CannedAcl.PublicRead)))
