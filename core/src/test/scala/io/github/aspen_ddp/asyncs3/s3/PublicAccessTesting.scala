package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.asyncs3.http.{ByteStream, Headers, HttpResponse}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.xml.TestXml
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** What the suites of a bucket's policy and of its public access block share. */
trait PublicAccessTesting extends AnyFunSuite with HandlerTesting:

  protected type Answer = (HttpResponse, Array[Byte])

  protected def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  /** `Creds` owns `bucket`, new and so blocked; `Other` may read and write it. */
  protected class World:
    val backend = InMemoryBackend(clock)
    await(backend.createBucket(CreateBucketRequest("bucket", Creds.account)))
    await(backend.setGrants("bucket", Map(Other.account -> Set(Permission.Read, Permission.Write))))

    /** What requests are sent to. */
    protected def served: StorageBackend = backend
    private lazy val handler = S3Handler(S3Config(), provider, served, clock)

    def stream(method: String, query: String, body: ByteStream, length: Option[Long], path: String = "/bucket",
      headers: Seq[(String, String)] = Nil, creds: Credentials = Creds): Answer =
      send(handler, signed(method, path, query, body = body, creds = creds,
        headers = Headers((headers ++ length.map(n => "Content-Length" -> n.toString))*)))

    def request(method: String, query: String, body: String = "", path: String = "/bucket",
      headers: Seq[(String, String)] = Nil, creds: Credentials = Creds): Answer =
      val bytes = body.getBytes(UTF_8)
      stream(method, query, ByteStream(bytes), Some(bytes.length.toLong), path, headers, creds)

    def policy: Option[String] = await(backend.getBucketPolicy(GetBucketPolicyRequest(Authorize.Always, "bucket")))

    def block: Option[PublicAccessBlock] =
      await(backend.getPublicAccessBlock(GetPublicAccessBlockRequest(Authorize.Always, "bucket")))

    def setBlock(block: PublicAccessBlock): Unit =
      await(backend.putPublicAccessBlock(PutPublicAccessBlockRequest(Authorize.Always, "bucket", block)))

  protected def assertError(answer: Answer, status: Int, code: String, clue: String = ""): Unit =
    assert(answer._1.status == status, clue)
    assert(TestXml.child(TestXml.parse(answer._2), "Code").contains(code), clue)

  protected def message(answer: Answer): String = TestXml.child(TestXml.parse(answer._2), "Message").get

  protected def assertEmpty(answer: Answer, status: Int): Unit =
    assert(answer._1.status == status, String(answer._2, UTF_8))
    assert(answer._2.isEmpty)

  /** Headers that `body` does not match. */
  protected val WrongMd5: Seq[(String, String)] =
    Seq("Content-MD5" -> Base64.getEncoder.encodeToString(MessageDigest.getInstance("MD5").digest(Array[Byte](1))))

  protected val WrongOwner: Seq[(String, String)] = Seq("x-amz-expected-bucket-owner" -> Other.account.toString)
  protected val RightOwner: Seq[(String, String)] = Seq("x-amz-expected-bucket-owner" -> Creds.account.toString)
