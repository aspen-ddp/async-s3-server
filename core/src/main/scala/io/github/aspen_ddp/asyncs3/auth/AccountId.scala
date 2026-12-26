package io.github.aspen_ddp.asyncs3.auth

import java.nio.charset.StandardCharsets.UTF_8
import java.security.{MessageDigest, SecureRandom}
import java.util.HexFormat

/** Who owns buckets, objects and uploads: 32 bytes, as text 64 lowercase hex digits (the form of S3's canonical user
  * ids). Equal by value; `toString` is the text.
  */
final class AccountId private (private val text: String):

  /** A copy of the 32 bytes. */
  def bytes: Array[Byte] = HexFormat.of().parseHex(text)

  override def equals(other: Any): Boolean = other match
    case that: AccountId => text == that.text
    case _ => false

  override def hashCode: Int = text.hashCode

  override def toString: String = text

object AccountId:
  private val Length = 32

  private lazy val secureRandom = SecureRandom()

  /** The id `text` writes, if it is 64 of `0-9a-f`. */
  def parse(text: String): Option[AccountId] =
    Option.when(text.length == 2 * Length && text.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))(
      new AccountId(text))

  /** Throws `IllegalArgumentException` unless there are 32 bytes. */
  def apply(bytes: Array[Byte]): AccountId =
    require(bytes.length == Length, s"an account id is $Length bytes, not ${bytes.length}")
    new AccountId(HexFormat.of().formatHex(bytes))

  /** The SHA-256 of the UTF-8 of `text`. */
  def hashOf(text: String): AccountId = AccountId(MessageDigest.getInstance("SHA-256").digest(text.getBytes(UTF_8)))

  def random(): AccountId =
    val bytes = new Array[Byte](Length)
    secureRandom.nextBytes(bytes)
    AccountId(bytes)
