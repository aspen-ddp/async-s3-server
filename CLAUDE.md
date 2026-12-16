# async-s3-server

A Scala 3 library implementing the S3 protocol, so that S3 clients (SDKs, rclone, restic, backup tools, data lake
engines) can use any storage. It is independent of the storage backend and of the HTTP server that carries its traffic.
`amoeba-s3` implements the storage interface on Aspen and ships the runnable server; other Scala projects can use the
library to put S3 in front of their own storage. Design spec: `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md`.
A local Ceph clone at `../ceph` is a reference for S3 behaviour.

## Modules

| Module  | Package                             | Purpose                                                            |
|---------|-------------------------------------|--------------------------------------------------------------------|
| `core`  | `io.github.aspen_ddp.asyncs3.http`  | Server-agnostic HTTP types and S3 protocol logic                   |
| `netty` | `io.github.aspen_ddp.asyncs3.netty` | Netty adapter serving `core` handlers; depends on `core`           |

`core` must stay free of HTTP-server dependencies; anything that touches Netty belongs in `netty`.

## Global constraints

- Organization `io.github.aspen-ddp`, version `0.1-SNAPSHOT`, Scala `3.7.3`, `scalacOptions ++= Seq("-feature", "-deprecation")`
- Asynchrony uses Scala `Future`s with `given ExecutionContext`; no Java interface is required
- `core` has no library dependencies besides ScalaTest (test scope) and none on any HTTP server
- Every API that runs callbacks takes a `given ExecutionContext`
- No adapter ever buffers a whole body in memory; bodies flow as `ByteStream`s
- Scala 3 quiet syntax: indentation-based, `if/then/else` indented, `test("..."):` style in ScalaTest

## Build and test

```
sbt test          # all modules
sbt core/test     # core only
sbt netty/test    # netty only
```
