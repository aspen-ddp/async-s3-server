package io.github.aspen_ddp.asyncs3.auth

import scala.concurrent.Future

final case class Credentials(accessKeyId: String, secretAccessKey: String)

/** Finds the secret for an access key id. Phase 1: any known key has full access to every bucket. */
trait CredentialProvider:
  def lookup(accessKeyId: String): Future[Option[Credentials]]

object CredentialProvider:
  /** A fixed, in-memory set of credentials. */
  def static(credentials: Credentials*): CredentialProvider =
    val byId = credentials.map(c => c.accessKeyId -> c).toMap
    (accessKeyId: String) => Future.successful(byId.get(accessKeyId))
