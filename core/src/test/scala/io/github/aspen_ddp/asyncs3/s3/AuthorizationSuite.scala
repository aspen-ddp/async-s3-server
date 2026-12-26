package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, Permission}
import org.scalatest.funsuite.AnyFunSuite

class AuthorizationSuite extends AnyFunSuite:
  import S3Action.*

  private val Owner = AccountId.hashOf("owner")
  private val Reader = AccountId.hashOf("reader")
  private val Writer = AccountId.hashOf("writer")
  private val Both = AccountId.hashOf("both")
  private val Stranger = AccountId.hashOf("stranger")

  private val Access = BucketAccess(Owner, Map(
    Reader -> Set(Permission.Read),
    Writer -> Set(Permission.Write),
    Both -> Set(Permission.Read, Permission.Write)))

  /** Each action's name, and whether it is allowed to an account with read, with write, and with both. */
  private val Table: Seq[(S3Action, String, Boolean, Boolean, Boolean)] = Seq(
    (GetObject, "s3:GetObject", true, false, true),
    (GetObjectTagging, "s3:GetObjectTagging", true, false, true),
    (ListBucket, "s3:ListBucket", true, false, true),
    (ListBucketMultipartUploads, "s3:ListBucketMultipartUploads", true, true, true),
    (ListMultipartUploadParts, "s3:ListMultipartUploadParts", false, true, true),
    (PutObject, "s3:PutObject", false, true, true),
    (AbortMultipartUpload, "s3:AbortMultipartUpload", false, true, true),
    (DeleteObject, "s3:DeleteObject", false, true, true),
    (GetBucketLocation, "s3:GetBucketLocation", true, true, true),
    (GetBucketVersioning, "s3:GetBucketVersioning", true, true, true),
    (DeleteBucket, "s3:DeleteBucket", false, false, false),
    (GetBucketAcl, "s3:GetBucketAcl", false, false, false),
    (PutBucketAcl, "s3:PutBucketAcl", false, false, false),
    (GetObjectAcl, "s3:GetObjectAcl", false, false, false),
    (PutObjectAcl, "s3:PutObjectAcl", false, false, false),
    (GetBucketCORS, "s3:GetBucketCORS", false, false, false),
    (PutBucketCORS, "s3:PutBucketCORS", false, false, false),
    (CreateBucket, "s3:CreateBucket", true, true, true),
    (ListAllMyBuckets, "s3:ListAllMyBuckets", true, true, true))

  /** The actions that need no rights in a bucket. */
  private val EveryAccount = Set(CreateBucket, ListAllMyBuckets)

  test("the table names every action once"):
    assert(Table.map(_._1).toSet == S3Action.values.toSet && Table.size == S3Action.values.length)
    for (action, name, _, _, _) <- Table do assert(action.name == name)

  test("the owner may do everything, whatever the grants"):
    for action <- S3Action.values do
      assert(Authorization.allows(Owner, action, Access), action)
      assert(Authorization.allows(Owner, action, BucketAccess(Owner)), action)
      assert(Authorization.allows(Owner, action, BucketAccess(Owner, Map(Owner -> Set.empty))), action)

  test("a stranger may do nothing in the bucket, nor may an account whose grant is empty"):
    val emptied = BucketAccess(Owner, Map(Stranger -> Set.empty))
    for action <- S3Action.values; access <- Seq(Access, emptied) do
      assert(Authorization.allows(Stranger, action, access) == EveryAccount(action), action)

  test("each grant allows its actions of the table, and no others"):
    for (action, _, read, write, both) <- Table do
      assert(Authorization.allows(Reader, action, Access) == read, action)
      assert(Authorization.allows(Writer, action, Access) == write, action)
      assert(Authorization.allows(Both, action, Access) == both, action)

  private def authorize(account: AccountId, expectedOwners: Seq[String] = Nil): Either[S3Error, Unit] =
    Authorization.authorize(account, GetObject, "bucket", Some("key"), expectedOwners)(Access)

  test("authorize refuses with AccessDenied what is not allowed"):
    assert(authorize(Owner) == Right(()) && authorize(Reader) == Right(()))
    assert(authorize(Stranger) == Left(S3Error.AccessDenied()))
    assert(authorize(Writer) == Left(S3Error.AccessDenied()))

  test("an expected owner other than the bucket's refuses even the owner; the right one gives no rights"):
    val id = Owner.toString
    assert(authorize(Owner, Seq(id)) == Right(()) && authorize(Reader, Seq(id)) == Right(()))
    assert(authorize(Stranger, Seq(id)) == Left(S3Error.AccessDenied()))
    for wrong <- Seq(Stranger.toString, "", "123456789012", id.toUpperCase, id.dropRight(1), id + "0") do
      assert(authorize(Owner, Seq(wrong)) == Left(S3Error.AccessDenied()), wrong)
