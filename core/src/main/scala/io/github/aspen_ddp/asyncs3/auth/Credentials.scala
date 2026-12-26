package io.github.aspen_ddp.asyncs3.auth

import scala.concurrent.Future

/** An access key, its secret, and the account the key belongs to. */
final case class Credentials(accessKeyId: String, secretAccessKey: String, account: AccountId)

/** Finds the secret and account for an access key id. Phase 1: any known key has full access to every bucket. */
trait CredentialProvider:
  def lookup(accessKeyId: String): Future[Option[Credentials]]

object CredentialProvider:
  /** A fixed, in-memory set of credentials. */
  def static(credentials: Credentials*): CredentialProvider =
    val byId = credentials.map(c => c.accessKeyId -> c).toMap
    (accessKeyId: String) => Future.successful(byId.get(accessKeyId))
