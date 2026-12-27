package io.github.aspen_ddp.asyncs3.netty

import io.github.aspen_ddp.asyncs3.auth.{AccountId, CredentialProvider, Credentials}
import io.github.aspen_ddp.asyncs3.s3.{BaseDomains, S3Config, S3Handler}
import io.github.aspen_ddp.asyncs3.storage.InMemoryBackend
import java.io.PrintStream
import java.time.Instant
import java.util.concurrent.CountDownLatch
import scala.annotation.tailrec
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*

/** The standalone server's settings: where to listen, the region it signs for, the accepted keys, the domains below
  * which a hostname names a bucket (`S3Config.baseDomains`) and how long a day of a lifecycle rule lasts in its runs.
  */
final case class StandaloneConfig(
  host: String = "127.0.0.1",
  port: Int = 9000,
  region: String = "us-east-1",
  credentials: Seq[Credentials],
  baseDomains: Seq[String] = Nil,
  lifecycleDay: FiniteDuration = 1.day)

/** An S3 server over [[InMemoryBackend]], for tests and smoke scripts: the data lives in memory and is lost on exit.
  *
  * {{{
  * StandaloneServer [--host H] [--port N] [--region R] [--base-domain D ...] [--lifecycle-day SECONDS]
  *                  --key ACCESS:SECRET [--key ACCESS:SECRET ...]
  * }}}
  *
  * Once listening it prints `listening on <host>:<port>` (the bound port, so `--port 0` picks a free one) and serves
  * until the JVM exits. Each key has an account of its own, whose id is the SHA-256 of the access key id
  * ([[AccountId.hashOf]]). Secrets given with `--key` are visible in the process list. With `--base-domain
  * s3.example.com`, a request to the host `bkt.s3.example.com` is for the bucket `bkt`.
  *
  * Buckets' lifecycle rules are run 96 times in each of their days, but at most once a second. `--lifecycle-day`, for
  * tests, shortens the day the runs go by; the `x-amz-expiration` header still counts days of 24 hours.
  */
object StandaloneServer:

  val Usage: String =
    "usage: StandaloneServer [--host H] [--port N] [--region R] [--base-domain D ...] [--lifecycle-day SECONDS] " +
      "--key ACCESS:SECRET [--key ACCESS:SECRET ...]"

  private val Flags = Set("--host", "--port", "--region", "--base-domain", "--lifecycle-day", "--key")

  private val RunsPerDay = 96

  /** The settings `args` give, or what is wrong with them. Each access key id may be given once. */
  def parseArgs(args: Seq[String]): Either[String, StandaloneConfig] =
    @tailrec
    def loop(rest: List[String], config: StandaloneConfig): Either[String, StandaloneConfig] =
      rest match
        case Nil =>
          if config.credentials.isEmpty then Left("at least one --key ACCESS:SECRET is required") else Right(config)
        case flag :: Nil if Flags.contains(flag) => Left(s"$flag needs a value")
        case "--host" :: host :: tail => loop(tail, config.copy(host = host))
        case "--region" :: region :: tail => loop(tail, config.copy(region = region))
        case "--base-domain" :: domain :: tail =>
          BaseDomains.validate(domain) match
            case Right(valid) => loop(tail, config.copy(baseDomains = config.baseDomains :+ valid))
            case Left(error) => Left(s"--base-domain: $error")
        case "--lifecycle-day" :: seconds :: tail =>
          seconds.toIntOption.filter(_ >= 1) match
            case Some(s) => loop(tail, config.copy(lifecycleDay = s.seconds))
            case None => Left(s"--lifecycle-day needs a whole number of seconds of at least 1, not '$seconds'")
        case "--port" :: port :: tail =>
          port.toIntOption match
            case Some(p) if p >= 0 && p <= 65535 => loop(tail, config.copy(port = p))
            case Some(_) => Left(s"--port $port is out of range 0..65535")
            case None => Left(s"--port needs a number, not '$port'")
        case "--key" :: key :: tail =>
          key.indexOf(':') match
            case -1 => Left(s"--key $key is not ACCESS:SECRET")
            case 0 => Left("--key has an empty access key id")
            case i =>
              val id = key.take(i)
              if config.credentials.exists(_.accessKeyId == id) then Left(s"access key id $id is given twice")
              else
                val added = Credentials(id, key.drop(i + 1), AccountId.hashOf(id))
                loop(tail, config.copy(credentials = config.credentials :+ added))
        case other :: _ => Left(s"unknown argument $other")
    loop(args.toList, StandaloneConfig(credentials = Nil))

  /** Parses `args` and starts serving; on success prints the `listening on` line to `out`. */
  def launch(args: Seq[String], out: PrintStream)(using ExecutionContext): Either[String, NettyServer] =
    parseArgs(args).map: config =>
      val s3 = S3Config(config.region, baseDomains = config.baseDomains)
      val backend = InMemoryBackend()
      val handler = S3Handler(s3, CredentialProvider.static(config.credentials*), backend)
      val server = NettyServer.start(handler, NettyServerConfig(host = config.host, port = config.port))
      server.repeat((config.lifecycleDay / RunsPerDay).max(1.second)):
        backend.runLifecycle(Instant.now(), config.lifecycleDay)
      out.println(s"listening on ${config.host}:${server.port}")
      out.flush()
      server

  def main(args: Array[String]): Unit =
    given ExecutionContext = ExecutionContext.global
    launch(args.toSeq, System.out) match
      case Left(error) =>
        System.err.println(error)
        System.err.println(Usage)
        sys.exit(2)
      case Right(server) =>
        val stopped = CountDownLatch(1)
        Runtime.getRuntime.addShutdownHook(Thread(() => server.close()))
        stopped.await() // serve until the JVM exits
