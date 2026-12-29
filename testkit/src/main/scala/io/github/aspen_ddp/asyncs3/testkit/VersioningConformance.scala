package io.github.aspen_ddp.asyncs3.testkit

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.time.temporal.ChronoUnit
import org.scalatest.Assertion
import scala.concurrent.Future

/** The versions of objects: their ids, delete markers, and reads, writes and deletes by id. A backend that keeps none
  * has `keepsVersions` false, which cancels these tests and runs, instead, those that it refuses a `versionId`. An id
  * is judged by no more than that it is 32 lowercase hex digits, or `null`.
  */
trait VersioningConformance extends CopyConformance:

  /** An id that is one, and that no version has */
  private val NoVersion = "0" * 32

  private val NotIds = Seq("", "x", "A" * 32, "0" * 31, "0" * 33, "Null")

  private def versioned(name: String)(body: => Future[Assertion]): Unit =
    conformance(name):
      assume(keepsVersions, "The backend keeps no versions")
      body

  /** A test of a backend that keeps no versions */
  private def unversioned(name: String)(body: => Future[Assertion]): Unit =
    conformance(name):
      assume(!keepsVersions, "The backend keeps versions")
      body

  private def version(bucket: String, state: BucketVersioning): Future[Unit] =
    backend.putBucketVersioning(PutBucketVersioningRequest(Always, bucket, state))

  private def enabledBucket(): Future[String] =
    newBucket().flatMap(b => version(b, BucketVersioning.Enabled).map(_ => b))

  private def put(bucket: String, key: String, text: String): Future[ObjectInfo] = putBytes(bucket, key, bytes(text))

  /** The id of a PUT of `text` */
  private def putId(bucket: String, key: String, text: String): Future[String] =
    put(bucket, key, text).map(_.versionId.getOrElse(fail("a PUT answered no version id")))

  private def head(bucket: String, key: String, id: Option[String] = None): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(Always, bucket, key, id))

  private def get(bucket: String, key: String, id: Option[String] = None): Future[ObjectData] =
    backend.getObject(GetObjectRequest(Always, bucket, key, versionId = id))

  /** The text of the current object, or of the version `id` names */
  private def text(bucket: String, key: String, id: Option[String] = None): Future[String] =
    get(bucket, key, id).flatMap(bodyOf).map(String(_, UTF_8))

  private def delete(bucket: String, key: String, id: Option[String] = None,
    condition: Option[DeleteCondition] = None): Future[DeleteResult] =
    backend.deleteObject(DeleteObjectRequest(Always, bucket, key, id, condition))

  /** The id of the delete marker that a DELETE makes */
  private def deleteMarker(bucket: String, key: String): Future[String] =
    delete(bucket, key).map:
      case DeleteResult(Some(id), true) => id
      case other => fail(s"no delete marker: $other")

  private def remove(bucket: String, key: String, id: String): Future[DeleteResult] = delete(bucket, key, Some(id))

  private def gone(bucket: String, key: String, id: String): Future[S3Error.NoSuchVersion] =
    failure[S3Error.NoSuchVersion](head(bucket, key, Some(id)))

  /** The id of the marker that `key`'s GET and HEAD name */
  private def marker(bucket: String, key: String): Future[Option[String]] =
    for
      got <- failure[S3Error.NoSuchKey](get(bucket, key))
      headed <- failure[S3Error.NoSuchKey](head(bucket, key))
    yield
      assert(got.marker == headed.marker)
      got.marker

  private def isId(id: String): Boolean = id == VersionIds.Null || id.matches("[0-9a-f]{32}")

  private def deleteBucket(bucket: String): Future[Unit] = backend.deleteBucket(DeleteBucketRequest(Always, bucket))

  private def putTags(bucket: String, key: String, value: String, id: Option[String] = None): Future[Option[String]] =
    backend.putObjectTags(PutObjectTagsRequest(Always, bucket, key, ObjectTags.stored(Seq("v" -> value)), id))

  private def putAcl(bucket: String, key: String, acl: CannedAcl, id: Option[String] = None): Future[Option[String]] =
    backend.putObjectAcl(PutObjectAclRequest(Always, bucket, key, acl, id))

  private def parts(bucket: String, key: String, id: Option[String] = None): Future[ListObjectPartsResult] =
    backend.listObjectParts(ListObjectPartsRequest(Always, bucket, key, versionId = id))

  private def copy(from: (String, String), id: Option[String], to: (String, String),
    precondition: Option[WritePrecondition] = None): Future[ObjectInfo] =
    backend.copyObject(CopyObjectRequest(Always, Always, to._1, to._2, CopySource(from._1, from._2, id), ObjectOwner,
      precondition = precondition))

  /** A multipart object of the one part `text`, completed at `key` */
  private def completed(bucket: String, key: String, text: String,
    precondition: Option[WritePrecondition] = None): Future[ObjectInfo] =
    for
      u <- upload(bucket, key)
      sent <- part(bucket, key, u.uploadId, 1, bytes(text))
      request = completing(bucket, key, u.uploadId, sent).copy(precondition = precondition)
      done <- backend.completeMultipartUpload(request)
    yield done

  private def mentions(bucket: String, ids: ObjectIdentifier*): Future[Vector[Either[S3Error, DeleteResult]]] =
    backend.deleteObjects(DeleteObjectsRequest(_ => Always, bucket, ids.toVector)).map: results =>
      assert(results.map(_._1) == ids.toVector)
      results.map(_._2)

  versioned("a bucket whose versioning was never set shows no version ids, and its objects are the null version"):
    for
      b <- newBucket()
      made <- put(b, "k", "one")
      headed <- head(b, "k", Some(VersionIds.Null))
      read <- text(b, "k", Some(VersionIds.Null))
      tagged <- putTags(b, "k", "1")
      acl <- putAcl(b, "k", CannedAcl.Private, Some(VersionIds.Null))
      plain <- delete(b, "other")
      removed <- remove(b, "k", VersionIds.Null)
      _ <- failure[S3Error.NoSuchKey](head(b, "k"))
      _ <- put(b, "k", "two")
      deleted <- delete(b, "k")
      missing <- marker(b, "k")
      _ <- deleteBucket(b)
    yield
      assert(made.versionId.isEmpty && headed.versionId.isEmpty && read == "one")
      assert(tagged.isEmpty && acl.isEmpty && missing.isEmpty)
      assert(Seq(plain, removed, deleted).forall(_ == DeleteResult()))

  versioned("three PUTs when Enabled are three versions; DELETE puts a marker over them, and removing brings back"):
    for
      b <- enabledBucket()
      ids <- oneAfterAnother(Seq("one", "two", "three"))(putId(b, "k", _))
      texts <- oneAfterAnother(ids)(id => text(b, "k", Some(id)))
      infos <- oneAfterAnother(ids)(id => head(b, "k", Some(id)))
      current <- head(b, "k")
      deleted <- deleteMarker(b, "k")
      named <- marker(b, "k")
      byId <- failure[S3Error.DeleteMarkerRead](head(b, "k", Some(deleted)))
      read <- failure[S3Error.DeleteMarkerRead](get(b, "k", Some(deleted)))
      unmarked <- remove(b, "k", deleted)
      third <- text(b, "k")
      removed <- remove(b, "k", ids(2))
      second <- head(b, "k")
      _ <- gone(b, "k", ids(2))
      _ <- gone(b, "k", deleted)
    yield
      assert((ids :+ deleted).distinct.size == 4 && (ids :+ deleted).forall(isId) && !ids.contains(VersionIds.Null))
      assert(texts == Vector("one", "two", "three") && infos.map(_.versionId) == ids.map(Some(_)))
      assert(current.versionId.contains(ids(2)))
      assert(named.contains(deleted) && byId.versionId == deleted && read.versionId == deleted)
      assert(unmarked == DeleteResult(Some(deleted), true) && third == "three")
      assert(removed == DeleteResult(Some(ids(2)), false) && second.versionId.contains(ids(1)))

  versioned("an object of before versioning is null, stays when overwritten, and is deleted by null"):
    for
      b <- newBucket()
      _ <- put(b, "k", "old")
      _ <- version(b, BucketVersioning.Enabled)
      before <- head(b, "k")
      newer <- putId(b, "k", "new")
      old <- text(b, "k", Some(VersionIds.Null))
      removed <- remove(b, "k", VersionIds.Null)
      _ <- gone(b, "k", VersionIds.Null)
      current <- text(b, "k")
    yield
      assert(before.versionId.contains(VersionIds.Null) && newer != VersionIds.Null && old == "old")
      assert(removed == DeleteResult(Some(VersionIds.Null), false) && current == "new")

  versioned("when Suspended a PUT and a DELETE replace the null version, and keep those with an id"):
    for
      b <- enabledBucket()
      first <- putId(b, "k", "one")
      _ <- version(b, BucketVersioning.Suspended)
      second <- putId(b, "k", "two")
      kept <- text(b, "k", Some(first))
      third <- putId(b, "k", "three")
      replaced <- text(b, "k", Some(VersionIds.Null))
      deleted <- delete(b, "k")
      named <- marker(b, "k")
      _ <- failure[S3Error.DeleteMarkerRead](head(b, "k", Some(VersionIds.Null)))
      still <- text(b, "k", Some(first))
      fourth <- putId(b, "k", "four")
      _ <- version(b, BucketVersioning.Enabled)
      fifth <- putId(b, "k", "five")
      null4 <- text(b, "k", Some(VersionIds.Null))
      _ <- remove(b, "k", fifth)
      _ <- remove(b, "k", VersionIds.Null)
      back <- head(b, "k")
    yield
      assert(Seq(second, third, fourth).forall(_ == VersionIds.Null))
      assert(kept == "one" && replaced == "three" && still == "one" && null4 == "four")
      assert(deleted == DeleteResult(Some(VersionIds.Null), true) && named.contains(VersionIds.Null))
      // The one marker and the objects it replaced are gone: only the first version is left
      assert(back.versionId.contains(first))

  versioned("a null version under others is replaced by a write when Suspended"):
    for
      b <- newBucket()
      _ <- put(b, "k", "old")
      _ <- version(b, BucketVersioning.Enabled)
      first <- putId(b, "k", "one")
      _ <- version(b, BucketVersioning.Suspended)
      _ <- put(b, "k", "two")
      now <- text(b, "k", Some(VersionIds.Null))
      _ <- remove(b, "k", VersionIds.Null)
      back <- head(b, "k")
      _ <- remove(b, "k", first)
      _ <- failure[S3Error.NoSuchKey](head(b, "k"))
      _ <- deleteBucket(b)
    yield assert(now == "two" && back.versionId.contains(first))

  versioned("a Complete when Enabled keeps the version it replaces"):
    for
      b <- enabledBucket()
      first <- putId(b, "k", "one")
      done <- completed(b, "k", "two")
      old <- text(b, "k", Some(first))
      current <- head(b, "k")
      read <- text(b, "k")
    yield
      assert(done.versionId.exists(id => isId(id) && id != VersionIds.Null && id != first))
      assert(current.versionId == done.versionId && old == "one" && read == "two")

  versioned("a Complete when Suspended keeps a version with an id, and replaces the null version"):
    for
      b <- enabledBucket()
      first <- putId(b, "k", "one")
      _ <- version(b, BucketVersioning.Suspended)
      overId <- completed(b, "k", "two")
      kept <- text(b, "k", Some(first))
      overNull <- completed(b, "k", "three")
      replaced <- text(b, "k", Some(VersionIds.Null))
      _ <- remove(b, "k", VersionIds.Null)
      back <- head(b, "k")
      _ <- gone(b, "k", VersionIds.Null)
    yield
      assert(Seq(overId, overNull).forall(_.versionId.contains(VersionIds.Null)))
      assert(kept == "one" && replaced == "three" && back.versionId.contains(first))

  versioned("a copy when Suspended keeps a version with an id, and replaces the null version"):
    for
      b <- enabledBucket()
      first <- putId(b, "k", "one")
      _ <- version(b, BucketVersioning.Suspended)
      _ <- put(b, "source", "two")
      _ <- put(b, "other", "three")
      overId <- copy((b, "source"), None, (b, "k"))
      kept <- text(b, "k", Some(first))
      overNull <- copy((b, "other"), None, (b, "k"))
      replaced <- text(b, "k", Some(VersionIds.Null))
      _ <- remove(b, "k", VersionIds.Null)
      back <- head(b, "k")
      _ <- gone(b, "k", VersionIds.Null)
    yield
      assert(Seq(overId, overNull).forall(_.versionId.contains(VersionIds.Null)))
      assert(kept == "one" && replaced == "three" && back.versionId.contains(first))

  versioned("a DELETE when Suspended over a version with an id removes the archived null version"):
    for
      b <- newBucket()
      _ <- put(b, "k", "old")
      _ <- version(b, BucketVersioning.Enabled)
      first <- putId(b, "k", "one")
      _ <- version(b, BucketVersioning.Suspended)
      deleted <- delete(b, "k")
      named <- marker(b, "k")
      _ <- failure[S3Error.DeleteMarkerRead](head(b, "k", Some(VersionIds.Null)))
      kept <- text(b, "k", Some(first))
      _ <- remove(b, "k", VersionIds.Null)
      back <- head(b, "k")
      _ <- gone(b, "k", VersionIds.Null)
    yield
      assert(deleted == DeleteResult(Some(VersionIds.Null), true) && named.contains(VersionIds.Null))
      assert(kept == "one" && back.versionId.contains(first))

  versioned("a delete marker read by its id has one time, not before that of the PUT it followed"):
    for
      b <- enabledBucket()
      made <- put(b, "k", "one")
      deleted <- deleteMarker(b, "k")
      headed <- failure[S3Error.DeleteMarkerRead](head(b, "k", Some(deleted)))
      got <- failure[S3Error.DeleteMarkerRead](get(b, "k", Some(deleted)))
    yield assert(headed.lastModified == got.lastModified && !headed.lastModified.isBefore(made.lastModified))

  versioned("a DELETE of a missing key makes a marker, two make two; with a condition it makes none"):
    val conditions = Vector(DeleteCondition(etag = Some("*")), DeleteCondition(etag = Some(NoVersion)),
      DeleteCondition(lastModified = Some(Instant.EPOCH)), DeleteCondition(size = Some(99)))
    for
      b <- enabledBucket()
      unmade <- oneAfterAnother(conditions)(c => delete(b, "k", condition = Some(c)))
      mentioned <- mentions(b, conditions.map(c => ObjectIdentifier("k", condition = Some(c)))*)
      none <- marker(b, "k")
      first <- deleteMarker(b, "k")
      second <- deleteMarker(b, "k")
      named <- marker(b, "k")
      _ <- remove(b, "k", second)
      left <- marker(b, "k")
      _ <- remove(b, "k", first)
      _ <- deleteBucket(b)
    yield
      assert(unmade.forall(_ == DeleteResult()) && mentioned.forall(_ == Right(DeleteResult())) && none.isEmpty)
      assert(first != second && named.contains(second) && left.contains(first))

  for state <- Seq(BucketVersioning.Enabled, BucketVersioning.Suspended) do
    versioned(s"a conditional DELETE over a current delete marker fails and adds no marker when $state"):
      for
        b <- enabledBucket()
        made <- put(b, "k", "one")
        // With an id of its own, so that a marker written when Suspended would be one more
        deleted <- deleteMarker(b, "k")
        _ <- version(b, state)
        before <- versionsPage(b)
        // All but `*` hold for the object under the marker
        conditions = Vector(DeleteCondition(etag = Some("*")), DeleteCondition(etag = Some(made.etag)),
          DeleteCondition(lastModified = Some(made.lastModified)), DeleteCondition(size = Some(made.size)))
        single <- oneAfterAnother(conditions): c =>
          failure[S3Error.PreconditionFailed](delete(b, "k", condition = Some(c)))
        mentioned <- mentions(b, conditions.map(c => ObjectIdentifier("k", condition = Some(c)))*)
        after <- versionsPage(b)
        current <- marker(b, "k")
      yield
        assert(single.size == 4)
        assert(mentioned.size == 4)
        assert(mentioned.forall { case Left(_: S3Error.PreconditionFailed) => true; case _ => false }, mentioned)
        assert(before.versions.map(brief) == after.versions.map(brief))
        assert(current.contains(deleted))

  versioned("IfNoneMatch passes over a marker, and IfMatch over one is NoSuchKey"):
    for
      b <- enabledBucket()
      _ <- put(b, "k", "one")
      _ <- put(b, "source", "copied")
      deleted <- deleteMarker(b, "k")
      _ <- failure[S3Error.NoSuchKey](conditional(b, "k", bytes("no"), WritePrecondition.IfMatch("*")))
      _ <- failure[S3Error.NoSuchKey](copy((b, "source"), None, (b, "k"), Some(WritePrecondition.IfMatch("*"))))
      named <- marker(b, "k")
      made <- conditional(b, "k", bytes("two"), WritePrecondition.IfNoneMatch)
      _ <- failure[S3Error.PreconditionFailed](conditional(b, "k", bytes("no"), WritePrecondition.IfNoneMatch))
      current <- text(b, "k")
      _ <- deleteMarker(b, "k")
      copied <- copy((b, "source"), None, (b, "k"), Some(WritePrecondition.IfNoneMatch))
      afterCopy <- text(b, "k")
      _ <- deleteMarker(b, "k")
      done <- completed(b, "k", "three", Some(WritePrecondition.IfNoneMatch))
      afterComplete <- text(b, "k")
    yield
      assert(named.contains(deleted) && made.versionId.exists(_ != deleted) && current == "two")
      assert(copied.versionId.exists(isId) && afterCopy == "copied")
      assert(done.versionId.exists(isId) && afterComplete == "three")

  private def versionsPage(bucket: String, maxKeys: Int = 1000, prefix: String = "", delimiter: Option[String] = None,
    afterKey: Option[String] = None, afterVersionId: Option[String] = None): Future[ListObjectVersionsResult] =
    backend.listObjectVersions(
      ListObjectVersionsRequest(Always, bucket, prefix, delimiter, afterKey, afterVersionId, maxKeys))

  /** Every page of `maxKeys` of the versions, following each page's markers */
  private def versionPages(bucket: String, maxKeys: Int, delimiter: Option[String] = None)
    : Future[Vector[ListObjectVersionsResult]] =
    def from(key: Option[String], id: Option[String], done: Vector[ListObjectVersionsResult])
      : Future[Vector[ListObjectVersionsResult]] =
      assert(done.size < 100, "the listing does not end")
      versionsPage(bucket, maxKeys, delimiter = delimiter, afterKey = key, afterVersionId = id).flatMap: page =>
        val size = page.versions.size + page.commonPrefixes.size
        assert(size <= maxKeys)
        if !page.truncated then
          assert(page.nextAfterKey.isEmpty && page.nextAfterVersionId.isEmpty)
          Future.successful(done :+ page)
        else
          assert(size > 0 && page.nextAfterKey.isDefined)
          from(page.nextAfterKey, page.nextAfterVersionId, done :+ page)
    from(None, None, Vector.empty)

  /** The key, id, whether it is the latest, and whether it is a marker */
  private def brief(listed: ListedVersion): (String, String, Boolean, Boolean) = listed match
    case ListedVersion.Object(info, latest) =>
      (info.key, info.versionId.getOrElse(fail("a listed version has no id")), latest, false)
    case ListedVersion.Marker(key, id, _, _, latest) => (key, id, latest, true)

  versioned("versions are listed by key and then newest first, and pages of any size give each once"):
    val Seq(first, second) = Seq(ObjectOwner, AccountId.hashOf("SECOND-WRITER"))
    for
      b <- enabledBucket()
      made <- oneAfterAnother(Seq("c", "a", "b").zipWithIndex): (k, i) =>
        def sized(length: Int, owner: AccountId) =
          putBytes(b, k, bytes(k * length), owner = owner, checksum = Some(ChecksumAlgorithm.CRC32))
        for
          one <- sized(1 + i, first)
          marked <- deleteMarker(b, k)
          two <- sized(11 + i, second)
        yield k -> ((one, marked, two))
      whole <- versionsPage(b)
      objects = whole.versions.collect { case ListedVersion.Object(info, _) => info }
      heads <- oneAfterAnother(objects)(o => head(b, o.key, o.versionId))
      paged <- oneAfterAnother(Seq(1, 2, 4))(versionPages(b, _))
      // A key marker alone passes over every version of its key, the archived ones too
      afterA <- versionsPage(b, afterKey = Some("a"))
      afterB <- versionsPage(b, afterKey = Some("b"))
    yield
      val expected = made.sortBy(_._1).flatMap: (k, of) =>
        val (one, marked, two) = of
        Vector((k, two.versionId.get, true, false), (k, marked, false, true), (k, one.versionId.get, false, false))
      assert(whole.versions.map(brief) == expected && !whole.truncated && whole.commonPrefixes.isEmpty)
      for pages <- paged do assert(pages.flatMap(_.versions) == whole.versions)
      assert(paged.map(_.size) == Vector(9, 5, 3))
      assert(objects.map(_.etag).distinct.size == 6 && objects.map(_.size).distinct.size == 6)
      def told(o: ObjectInfo) = (o.key, o.versionId, o.etag, o.size, o.lastModified, o.checksum, o.owner)
      assert(objects.map(told) == heads.map(told))
      assert(objects.map(_.owner) == Vector.fill(3)(Vector(second, first)).flatten)
      assert(afterA.versions == whole.versions.drop(3) && afterB.versions == whole.versions.drop(6))

  versioned("a key whose current version is a delete marker is listed, the marker the latest"):
    for
      b <- enabledBucket()
      a <- putId(b, "a", "one")
      overOlder <- deleteMarker(b, "a")
      only <- deleteMarker(b, "b")
      c <- putId(b, "c", "one")
      _ <- version(b, BucketVersioning.Suspended)
      _ <- delete(b, "c")
      whole <- versionsPage(b)
      paged <- versionPages(b, 1)
    yield
      assert(whole.versions.map(brief) == Vector(("a", overOlder, true, true), ("a", a, false, false),
        ("b", only, true, true), ("c", VersionIds.Null, true, true), ("c", c, false, false)))
      assert(paged.flatMap(_.versions) == whole.versions && paged.size == 5)

  versioned("a listed delete marker is the bucket owner's and has its own time, a version its writer's"):
    val name = uniqueBucket()
    for
      owner <- newAccount()
      _ <- backend.createBucket(CreateBucketRequest(name, owner))
      _ <- version(name, BucketVersioning.Enabled)
      _ <- put(name, "a", "one")
      _ <- deleteMarker(name, "a")
      _ <- deleteMarker(name, "b")
      listed <- versionsPage(name)
      markers = listed.versions.collect { case m: ListedVersion.Marker => m }
      read <- oneAfterAnother(markers)(m =>
        failure[S3Error.DeleteMarkerRead](head(name, m.key, Some(m.versionId))))
    yield
      assert(markers.map(_.key) == Vector("a", "b") && markers.forall(_.owner == owner))
      assert(markers.map(_.lastModified) == read.map(_.lastModified))
      val writers = listed.versions.collect { case ListedVersion.Object(info, _) => info.owner }
      assert(writers == Vector(ObjectOwner) && owner != ObjectOwner)

  versioned("keys that begin alike list in the order of their UTF-8 bytes, each with its own versions"):
    val keys = Vector("a", "a\u0000", "a\u0000b", "\u00e9")
    for
      b <- enabledBucket()
      // Written from the last key to the first, then again
      olders <- oneAfterAnother(keys.reverse)(k => putId(b, k, "one").map(k -> _))
      newers <- oneAfterAnother(keys.reverse)(k => putId(b, k, "two").map(k -> _))
      whole <- versionsPage(b)
      paged <- versionPages(b, 1)
    yield
      val (older, newer) = (olders.toMap, newers.toMap)
      assert(whole.versions.map(brief) ==
        keys.flatMap(k => Vector((k, newer(k), true, false), (k, older(k), false, false))))
      assert(paged.flatMap(_.versions) == whole.versions && paged.size == 8)

  versioned("a page ending on a null version or marker goes on after it, and after all of them if it is gone"):
    for
      b <- newBucket()
      _ <- put(b, "k", "old")
      _ <- version(b, BucketVersioning.Enabled)
      first <- putId(b, "k", "one")
      _ <- version(b, BucketVersioning.Suspended)
      _ <- delete(b, "k")
      _ <- version(b, BucketVersioning.Enabled)
      last <- putId(b, "k", "two")
      _ <- put(b, "l", "other")
      page <- versionsPage(b, maxKeys = 2)
      next <- versionsPage(b, afterKey = page.nextAfterKey, afterVersionId = page.nextAfterVersionId)
      _ <- remove(b, "k", VersionIds.Null)
      again <- versionsPage(b, afterKey = Some("k"), afterVersionId = Some(VersionIds.Null))
    yield
      assert(page.versions.map(brief) == Vector(("k", last, true, false), ("k", VersionIds.Null, false, true)))
      assert(page.nextAfterKey.contains("k") && page.nextAfterVersionId.contains(VersionIds.Null))
      assert(next.versions.map(brief).take(1) == Vector(("k", first, false, false)))
      assert(next.versions.map(brief(_)._1) == Vector("k", "l"))
      assert(again.versions.map(brief(_)._1) == Vector("k", "k", "l") && brief(again.versions.head)._2 == last)

  versioned("a version-id-marker whose version is gone goes on at the next older one"):
    for
      b <- enabledBucket()
      ids <- oneAfterAnother(Seq("one", "two", "three"))(putId(b, "k", _))
      marked <- deleteMarker(b, "k")
      newest <- putId(b, "k", "four")
      _ <- put(b, "l", "other")
      _ <- remove(b, "k", ids(2))
      afterObject <- versionsPage(b, afterKey = Some("k"), afterVersionId = Some(ids(2)))
      _ <- remove(b, "k", marked)
      afterMarker <- versionsPage(b, afterKey = Some("k"), afterVersionId = Some(marked))
    yield
      // Both times the listing goes on under the marker's place, not from the newest version again
      for listed <- Seq(afterObject, afterMarker) do
        assert(listed.versions.map(brief(_)._1) == Vector("k", "k", "l"))
        assert(listed.versions.map(brief(_)._2).take(2) == Vector(ids(1), ids(0)))
        assert(listed.versions.map(brief(_)._2).forall(_ != newest))
        assert(listed.versions.map(brief(_)._3) == Vector(false, false, true))
      succeed

  versioned("a listing of versions groups and skips by prefix and delimiter, a group of many versions once"):
    for
      b <- enabledBucket()
      _ <- oneAfterAnother(Seq("a", "d/1", "d/1", "d/2", "e", "e", "f/1"))(put(b, _, "one"))
      _ <- deleteMarker(b, "f/1")
      whole <- versionsPage(b, delimiter = Some("/"))
      paged <- versionPages(b, 1, delimiter = Some("/"))
      under <- versionsPage(b, prefix = "d/")
      skipped <- versionsPage(b, delimiter = Some("/"), afterKey = Some("d/"))
    yield
      assert(whole.versions.map(brief(_)._1) == Vector("a", "e", "e") && whole.commonPrefixes == Vector("d/", "f/"))
      assert(paged.flatMap(_.versions) == whole.versions)
      assert(paged.flatMap(_.commonPrefixes) == whole.commonPrefixes)
      assert(paged.size == 5 && paged(1).nextAfterKey.contains("d/") && paged(1).nextAfterVersionId.isEmpty)
      assert(under.versions.map(brief(_)._1) == Vector("d/1", "d/1", "d/2") && under.commonPrefixes.isEmpty)
      assert(skipped.versions.map(brief(_)._1) == Vector("e", "e") && skipped.commonPrefixes == Vector("f/"))

  versioned("a version-id marker lists the group of its key again, which a key marker alone skips"):
    for
      b <- enabledBucket()
      _ <- put(b, "d/1", "one")
      newer <- putId(b, "d/1", "two")
      _ <- put(b, "e", "one")
      within <- versionsPage(b, delimiter = Some("/"), afterKey = Some("d/1"), afterVersionId = Some(newer))
      past <- versionsPage(b, delimiter = Some("/"), afterKey = Some("d/1"))
    yield
      assert(within.commonPrefixes == Vector("d/") && within.versions.map(brief(_)._1) == Vector("e"))
      assert(past.commonPrefixes.isEmpty && past.versions.map(brief(_)._1) == Vector("e"))

  versioned("a bucket whose versioning was never set lists its objects as null versions, each the latest"):
    for
      b <- newBucket()
      _ <- put(b, "b", "old")
      _ <- put(b, "b", "new")
      _ <- put(b, "a", "one")
      listed <- versionsPage(b)
    yield
      assert(listed.versions.map(brief) == Vector("a", "b").map((_, VersionIds.Null, true, false)))
      assert(!listed.truncated)

  versioned("a listing of versions takes no version-id-marker that is no id"):
    for
      b <- newBucket()
      _ <- oneAfterAnother(NotIds)(id => failure[S3Error.InvalidArgument](
        versionsPage(b, afterKey = Some("k"), afterVersionId = Some(id))))
      none <- versionsPage(b, maxKeys = 0)
    yield assert(none.versions.isEmpty && !none.truncated && none.nextAfterKey.isEmpty)

  versioned("a DeleteCondition on a named version is judged on that version, and a missing version is success"):
    for
      b <- enabledBucket()
      old <- put(b, "k", "one")
      newer <- put(b, "k", "three")
      _ <- failure[S3Error.PreconditionFailed](
        delete(b, "k", old.versionId, Some(DeleteCondition(etag = Some(newer.etag)))))
      _ <- head(b, "k", old.versionId)
      removed <- delete(b, "k", old.versionId, Some(DeleteCondition(etag = Some(old.etag), size = Some(3))))
      missing <- delete(b, "k", old.versionId, Some(DeleteCondition(size = Some(99))))
      // A marker has no object to judge a condition on
      deleted <- deleteMarker(b, "k")
      unmarked <- delete(b, "k", Some(deleted), Some(DeleteCondition(size = Some(99))))
      current <- head(b, "k")
    yield
      assert(removed == DeleteResult(old.versionId, false) && missing == DeleteResult())
      assert(unmarked == DeleteResult(Some(deleted), true) && current.versionId == newer.versionId)

  versioned("a missing version is NoSuchVersion, and what is no id is InvalidArgument"):
    def calls(b: String, id: String): Seq[() => Future[?]] = Seq(
      () => head(b, "k", Some(id)), () => get(b, "k", Some(id)), () => putTags(b, "k", "1", Some(id)),
      () => putAcl(b, "k", CannedAcl.Private, Some(id)), () => parts(b, "k", Some(id)),
      () => copy((b, "k"), Some(id), (b, "copy")))
    for
      b <- enabledBucket()
      _ <- put(b, "k", "one")
      _ <- oneAfterAnother(calls(b, NoVersion))(f => failure[S3Error.NoSuchVersion](f()))
      _ <- oneAfterAnother(NotIds)(id =>
        oneAfterAnother(calls(b, id) :+ (() => remove(b, "k", id)))(f => failure[S3Error.InvalidArgument](f())))
      removed <- remove(b, "k", NoVersion)
      each <- mentions(b, ObjectIdentifier("k", Some("x")), ObjectIdentifier("k", Some(NoVersion)))
      _ <- failure[S3Error.NoSuchKey](head(b, "copy"))
      current <- text(b, "k")
    yield
      assert(removed == DeleteResult() && current == "one")
      each match
        case Vector(Left(_: S3Error.InvalidArgument), Right(second)) => assert(second == DeleteResult())
        case other => fail(s"unexpected results: $other")

  versioned("a listing passes over keys whose current version is a marker, and shows no version ids"):
    for
      b <- enabledBucket()
      _ <- oneAfterAnother(Seq("a", "b", "c", "d/e"))(put(b, _, "one"))
      _ <- put(b, "c", "two")
      _ <- deleteMarker(b, "b")
      _ <- deleteMarker(b, "d/e")
      listed <- backend.listObjects(ListObjectsRequest(Always, b, delimiter = Some("/")))
      one <- backend.listObjects(ListObjectsRequest(Always, b, maxKeys = 2))
    yield
      assert(listed.objects.map(_.key) == Vector("a", "c") && listed.commonPrefixes.isEmpty && !listed.truncated)
      assert(one.objects.map(_.key) == Vector("a", "c") && !one.truncated)
      assert(listed.objects.forall(_.versionId.isEmpty) && listed.objects.map(_.size) == Vector(3L, 3L))

  versioned("tags and ACL of an old version change it alone, and those of a marker are not there"):
    for
      b <- enabledBucket()
      old <- putId(b, "k", "one")
      newer <- putId(b, "k", "two")
      tagged <- putTags(b, "k", "old", Some(old))
      acl <- putAcl(b, "k", CannedAcl.PublicRead, Some(old))
      current <- putTags(b, "k", "new")
      first <- head(b, "k", Some(old))
      second <- head(b, "k")
      deleted <- deleteMarker(b, "k")
      _ <- failure[S3Error.DeleteMarkerRead](putTags(b, "k", "no", Some(deleted)))
      _ <- failure[S3Error.DeleteMarkerRead](putAcl(b, "k", CannedAcl.Private, Some(deleted)))
      _ <- failure[S3Error.NoSuchKey](putTags(b, "k", "no"))
      _ <- failure[S3Error.NoSuchKey](putAcl(b, "k", CannedAcl.Private))
    yield
      assert(tagged.contains(old) && acl.contains(old) && current.contains(newer))
      assert(first.tags == ObjectTags.stored(Seq("v" -> "old")) && first.acl.canned == CannedAcl.PublicRead)
      assert(second.tags == ObjectTags.stored(Seq("v" -> "new")) && second.acl.canned == CannedAcl.Private)
      assert(second.versionId.contains(newer))

  versioned("an old multipart version has its parts, and so has a copy of it"):
    val first = mib(5, 1)
    val last = bytes("end")
    for
      b <- enabledBucket()
      u <- upload(b, "k")
      sent <- oneAfterAnother(Seq(first, last).zipWithIndex)((p, i) => part(b, "k", u.uploadId, i + 1, p))
      done <- completeUpload(b, "k", u.uploadId, sent*)
      again <- completeUpload(b, "k", u.uploadId, sent*)
      _ <- put(b, "k", "newer")
      listed <- parts(b, "k", done.versionId)
      second <- backend.getObject(GetObjectRequest(Always, b, "k", versionId = done.versionId, partNumber = Some(2)))
      read <- bodyOf(second)
      made <- copy((b, "k"), done.versionId, (b, "copy"))
      copied <- parts(b, "copy")
      _ <- deleteMarker(b, "k")
      _ <- failure[S3Error.NoSuchKey](parts(b, "k"))
      still <- parts(b, "k", done.versionId)
    yield
      assert(done.versionId.exists(isId) && again.versionId == done.versionId)
      assert(listed.info.versionId == done.versionId && listed.parts.map(_.size) == Vector(first.length, last.length))
      assert(second.info.versionId == done.versionId && read.sameElements(last))
      assert(made.versionId.exists(id => isId(id) && !done.versionId.contains(id)) && made.etag == done.etag)
      assert(copied.parts == listed.parts && still.parts == listed.parts)

  versioned("a copy takes the version named, is a version itself, and restores an object onto itself"):
    for
      b <- enabledBucket()
      other <- newBucket()
      old <- putId(b, "k", "one")
      newer <- putId(b, "k", "two")
      elsewhere <- copy((b, "k"), Some(old), (other, "c"))
      restored <- copy((b, "k"), Some(old), (b, "k"))
      current <- text(b, "k")
      kept <- oneAfterAnother(Seq(old, newer))(id => text(b, "k", Some(id)))
      copied <- text(other, "c")
      deleted <- deleteMarker(b, "k")
      _ <- failure[S3Error.DeleteMarkerRead](copy((b, "k"), Some(deleted), (b, "c")))
      _ <- failure[S3Error.NoSuchKey](copy((b, "k"), None, (b, "c")))
      _ <- failure[S3Error.NoSuchKey](head(b, "c"))
    yield
      assert(elsewhere.versionId.isEmpty && copied == "one")
      assert(restored.versionId.exists(id => isId(id) && id != old && id != newer))
      assert(current == "one" && kept == Vector("one", "two"))

  versioned("a part is copied of the version named"):
    for
      b <- enabledBucket()
      old <- putId(b, "k", "one")
      _ <- put(b, "k", "another")
      u <- upload(b, "c")
      copied <- backend.uploadPartCopy(UploadPartCopyRequest(Always, Always, b, "c", u.uploadId, 1,
        CopySource(b, "k", Some(old))))
      _ <- completeUpload(b, "c", u.uploadId, copied)
      read <- text(b, "c")
    yield assert(read == "one")

  versioned("deleteObjects removes all versions of a key in one call"):
    for
      b <- enabledBucket()
      ids <- oneAfterAnother(Seq("one", "two"))(putId(b, "k", _))
      deleted <- deleteMarker(b, "k")
      all = ids :+ deleted
      results <- mentions(b, all.map(id => ObjectIdentifier("k", Some(id)))*)
      _ <- oneAfterAnother(all)(gone(b, "k", _))
      none <- marker(b, "k")
      _ <- deleteBucket(b)
    yield
      assert(none.isEmpty)
      assert(results == all.map(id => Right(DeleteResult(Some(id), id == deleted))))

  versioned("deleteObjects of a version and a missing one, and of one version twice"):
    for
      b <- enabledBucket()
      first <- putId(b, "k", "one")
      second <- putId(b, "k", "two")
      third <- putId(b, "k", "three")
      results <- mentions(b, ObjectIdentifier("k", Some(first)), ObjectIdentifier("k", Some(NoVersion)),
        ObjectIdentifier("k", Some(second)), ObjectIdentifier("k", Some(second)))
      _ <- gone(b, "k", first)
      _ <- gone(b, "k", second)
      current <- head(b, "k")
    yield
      assert(current.versionId.contains(third))
      assert(results == Vector(Some(first), None, Some(second), None).map(id => Right(DeleteResult(id))))

  versioned("deleteObjects of a plain key and one of its versions, in both orders"):
    for
      b <- enabledBucket()
      a1 <- putId(b, "a", "one")
      a2 <- putId(b, "a", "two")
      c1 <- putId(b, "c", "one")
      c2 <- putId(b, "c", "two")
      results <- mentions(b, ObjectIdentifier("a"), ObjectIdentifier("a", Some(a2)),
        ObjectIdentifier("c", Some(c2)), ObjectIdentifier("c"))
      markers <- oneAfterAnother(Seq("a", "c"))(marker(b, _))
      kept <- oneAfterAnother(Seq("a" -> a1, "c" -> c1))((k, id) => text(b, k, Some(id)))
      _ <- gone(b, "a", a2)
      _ <- gone(b, "c", c2)
    yield
      assert(kept == Vector("one", "one"))
      results match
        case Vector(Right(DeleteResult(made1, true)), Right(removed1), Right(removed2),
              Right(DeleteResult(made2, true))) =>
          assert(removed1 == DeleteResult(Some(a2)) && removed2 == DeleteResult(Some(c2)))
          assert(markers == Vector(made1, made2))
        case other => fail(s"unexpected results: $other")

  versioned("deleteObjects judges a condition on the version it names"):
    for
      b <- enabledBucket()
      old <- put(b, "k", "one")
      newer <- put(b, "k", "three")
      unmet <- mentions(b,
        ObjectIdentifier("k", old.versionId, Some(DeleteCondition(etag = Some(newer.etag)))))
      _ <- head(b, "k", old.versionId)
      met <- mentions(b,
        ObjectIdentifier("k", old.versionId, Some(DeleteCondition(etag = Some(old.etag), size = Some(3)))))
      _ <- failure[S3Error.NoSuchVersion](head(b, "k", old.versionId))
      current <- head(b, "k")
    yield
      unmet match
        case Vector(Left(_: S3Error.PreconditionFailed)) => ()
        case other => fail(s"unexpected results: $other")
      assert(met == Vector(Right(DeleteResult(old.versionId))) && current.versionId == newer.versionId)

  versioned("deleteObjects of plain keys and ids when Suspended"):
    for
      b <- newBucket()
      _ <- put(b, "a", "old")
      _ <- version(b, BucketVersioning.Enabled)
      a <- putId(b, "a", "one")
      c1 <- putId(b, "c", "one")
      c2 <- putId(b, "c", "two")
      _ <- version(b, BucketVersioning.Suspended)
      results <- mentions(b, ObjectIdentifier("a"), ObjectIdentifier("c", Some(c1)), ObjectIdentifier("d"))
      markers <- oneAfterAnother(Seq("a", "d"))(marker(b, _))
      _ <- failure[S3Error.DeleteMarkerRead](head(b, "a", Some(VersionIds.Null)))
      kept <- text(b, "a", Some(a))
      _ <- gone(b, "c", c1)
      current <- head(b, "c")
    yield
      val made = Right(DeleteResult(Some(VersionIds.Null), true))
      assert(results == Vector(made, Right(DeleteResult(Some(c1))), made))
      assert(markers.forall(_.contains(VersionIds.Null)) && kept == "one" && current.versionId.contains(c2))

  versioned("a bucket with only a marker, or only old versions under one, is not empty"):
    for
      b <- enabledBucket()
      only <- deleteMarker(b, "k")
      _ <- failure[S3Error.BucketNotEmpty](deleteBucket(b))
      _ <- remove(b, "k", only)
      old <- putId(b, "k", "one")
      over <- deleteMarker(b, "k")
      _ <- failure[S3Error.BucketNotEmpty](deleteBucket(b))
      _ <- remove(b, "k", over)
      _ <- failure[S3Error.BucketNotEmpty](deleteBucket(b))
      _ <- remove(b, "k", old)
      _ <- deleteBucket(b)
      _ <- failure[S3Error.NoSuchBucket](head(b, "k"))
    yield succeed

  versioned("a lifecycle run destroys no version that has an id"):
    val expire = LifecycleRule("r", enabled = true, LifecycleFilter(), Some(LifecycleExpiration.Days(1)))
    for
      b <- enabledBucket()
      ids <- oneAfterAnother(Seq("one", "two"))(putId(b, "k", _))
      _ <- backend.putBucketLifecycle(PutBucketLifecycleRequest(Always, b, LifecycleConfiguration(Vector(expire))))
      _ <- runLifecycle(b, Instant.now().plus(30, ChronoUnit.DAYS)).getOrElse(cancel("The backend does no run"))
      _ <- settle()
      texts <- oneAfterAnother(ids)(id => text(b, "k", Some(id)))
    yield assert(texts == Vector("one", "two"))

  versioned("5 PUTs and 5 removals of one key at once: every id acknowledged and not removed is readable"):
    for
      b <- enabledBucket()
      old <- oneAfterAnother(1 to 5)(i => putId(b, "k", s"old $i"))
      texts = (1 to 5).map(i => s"new $i")
      puts = texts.map(putId(b, "k", _))
      removals = old.map(remove(b, "k", _))
      ids <- Future.sequence(puts)
      _ <- Future.sequence(removals)
      read <- oneAfterAnother(ids)(id => text(b, "k", Some(id)))
      current <- head(b, "k")
      _ <- oneAfterAnother(old)(gone(b, "k", _))
    yield
      assert(ids.distinct.size == 5 && read == texts.toVector)
      assert(current.versionId.exists(ids.contains))

  unversioned("a versionId is NotImplemented, and leaves the object"):
    def calls(b: String, id: String, uploadId: String): Seq[() => Future[?]] = Seq(
      () => get(b, "k", Some(id)), () => head(b, "k", Some(id)), () => delete(b, "k", Some(id)),
      () => putTags(b, "k", "no", Some(id)), () => putAcl(b, "k", CannedAcl.PublicRead, Some(id)),
      () => parts(b, "k", Some(id)), () => copy((b, "k"), Some(id), (b, "copy")),
      () => backend.uploadPartCopy(UploadPartCopyRequest(Always, Always, b, "copy", uploadId, 1,
        CopySource(b, "k", Some(id)))))
    for
      b <- newBucket()
      _ <- put(b, "k", "one")
      u <- upload(b, "copy")
      _ <- oneAfterAnother(Seq("v", VersionIds.Null))(id =>
        oneAfterAnother(calls(b, id, u.uploadId))(f => failure[S3Error.NotImplemented](f())))
      _ <- failure[S3Error.NoSuchKey](head(b, "copy"))
      copied <- backend.listParts(ListPartsRequest(Always, b, "copy", u.uploadId))
      current <- head(b, "k")
      read <- text(b, "k")
    yield
      assert(copied.parts.isEmpty && read == "one")
      assert(current.tags == ObjectTags.Empty && current.acl.canned == CannedAcl.Private)

  unversioned("deleteObjects with a versionId is NotImplemented and deletes nothing"):
    for
      b <- newBucket()
      _ <- put(b, "a", "one")
      _ <- oneAfterAnother(Seq("v1", VersionIds.Null))(id => failure[S3Error.NotImplemented](
        mentions(b, ObjectIdentifier("a"), ObjectIdentifier("a", Some(id)))))
      current <- text(b, "a")
    yield assert(current == "one")
