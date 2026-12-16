# L0-L1: Project Skeleton, HTTP Abstraction and Netty Adapter Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Create the `async-s3-server` build and its server-agnostic HTTP abstraction (pull-based bodies), and serve it over Netty with backpressure in both directions.

**Architecture:** `core` defines `ByteStream` (`read(): Future[Option[ByteBuffer]]`), `Headers`, `HttpRequest`, `HttpResponse` and `HttpHandler`, with no server dependency. `netty` runs an `HttpHandler` on a Netty 4.2 server with auto-read off: the socket is read only when the handler pulls the request body, and the response body is pulled only as fast as the socket drains. No S3 logic yet; tests use small echo/count handlers.

**Tech Stack:** Scala 3.7.3, sbt 1.11.6, ScalaTest 3.2.18, Netty 4.2.19.Final (`netty-codec-http`, the version Aspen uses), JDK 25.

**Spec:** `../amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md` (chunks L0 and L1)

## Global Constraints

- Organization `io.github.aspen-ddp`, version `0.1-SNAPSHOT`, Scala `3.7.3`, `scalacOptions ++= Seq("-feature", "-deprecation")`
- Packages: `io.github.aspen_ddp.asyncs3.http` (core), `io.github.aspen_ddp.asyncs3.netty` (netty)
- `core` has no library dependencies besides ScalaTest (test). Only `netty` depends on Netty
- Concurrency is `scala.concurrent.Future`; every API that runs callbacks takes a `given ExecutionContext`
- No body is ever buffered whole by the adapter
- Scala 3 quiet syntax; indented if/then/else, no one-line `if a then b` unless clearer
- Deviation from the spec's module list: `testkit` is created in L5, when it first has content (YAGNI)

## Review Focus

1. Client disconnects mid-upload while the handler awaits `read()`: the read must fail with `StreamAborted`, not hang (Task 4)
2. Handler responds without consuming the request body (an S3 auth or 404 error before the PUT body is read): the response must still be sent, then the connection closed, without reading the rest of the body (Task 4)
3. Handler's Future fails, or the response body stream fails mid-response: 500 if nothing was sent yet, otherwise the connection is closed, and the server keeps serving other connections (Task 4)
4. `Expect: 100-continue` (sent by AWS SDKs on PUT): the client must get `100 Continue` and the upload must proceed (Task 4)
5. HEAD responses carry the handler's `Content-Length` header but no body, and the connection remains usable for the next request (Task 3)

---

### Task 1: Build skeleton and core HTTP types

**Files:**
- Create: `build.sbt`, `project/build.properties`, `.gitignore`, `README.md`, `CLAUDE.md`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/http/ByteStream.scala`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/http/Headers.scala`
- Create: `core/src/main/scala/io/github/aspen_ddp/asyncs3/http/Http.scala` (`HttpRequest`, `HttpResponse`, `HttpHandler`)
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/http/ByteStreamSuite.scala`, `HeadersSuite.scala`

**Interfaces:**
- Produces:
  - `trait ByteStream { def read(): Future[Option[ByteBuffer]]; def cancel(): Unit }`. Contract (in scaladoc): at most one `read()` outstanding (a second fails with `IllegalStateException`); `None` means end; the returned buffer belongs to the caller; after `cancel()` every read fails with `StreamAborted`; `cancel()` is idempotent
  - `final class StreamAborted(msg: String, cause: Throwable = null) extends Exception(msg, cause)`
  - `final class BodyTooLarge(limit: Long) extends Exception`
  - `object ByteStream { val empty: ByteStream; def apply(chunks: Array[Byte]*): ByteStream; def readAll(s: ByteStream, limit: Long)(using ExecutionContext): Future[Array[Byte]] }`. `readAll` fails with `BodyTooLarge` (and cancels the stream) once more than `limit` bytes arrive
  - `final case class Headers(entries: Vector[(String, String)])` with `get(name): Option[String]` (first match, case-insensitive), `getAll(name): Vector[String]`, `add(name, value): Headers`, `set(name, value): Headers` (replaces all case-insensitively), `contains(name): Boolean`; `object Headers { val empty: Headers; def apply(pairs: (String, String)*): Headers }`
  - `final case class HttpRequest(method: String, rawPath: String, rawQuery: String, headers: Headers, body: ByteStream)`. `rawPath`/`rawQuery` are exactly as on the wire (SigV4 needs them undecoded); `rawQuery` is `""` when absent
  - `final case class HttpResponse(status: Int, headers: Headers = Headers.empty, body: ByteStream = ByteStream.empty, contentLength: Option[Long] = Some(0))`. `contentLength = None` means chunked transfer encoding
  - `trait HttpHandler { def handle(request: HttpRequest): Future[HttpResponse] }`

- [ ] **Step 1: Create the build.** Root project aggregates `core` and `netty`, does not publish. `core`: no deps but ScalaTest test. `netty` (`dependsOn(core)`): `"io.netty" % "netty-codec-http" % "4.2.19.Final"`. Both: common settings above, `Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5")`. `project/build.properties`: `sbt.version=1.11.6`. `.gitignore`: copy `../amoebafs/.gitignore`. `CLAUDE.md`: project overview (one paragraph from the spec's Intent), module table, the Global Constraints above, build/test commands, and the rule that `core` stays free of server dependencies. `README.md`: two-paragraph description

- [ ] **Step 2: Write failing tests**

```scala
// HeadersSuite
test("get is case-insensitive and returns the first value"):
  val h = Headers("Content-Type" -> "a", "content-type" -> "b")
  assert(h.get("CONTENT-TYPE") == Some("a"))
  assert(h.getAll("content-type") == Vector("a", "b"))
test("set replaces every case variant"):
  assert(Headers("X-A" -> "1", "x-a" -> "2").set("x-A", "3").entries == Vector("x-A" -> "3"))

// ByteStreamSuite (await with a 5 s timeout)
test("apply yields chunks in order, then None"):  // ByteStream("ab".getBytes, "c".getBytes): reads "ab", "c", None, None
test("readAll concatenates"):                        // == "abc"
test("readAll fails with BodyTooLarge past the limit"):  // ByteStream(Array.fill(10)(1)), limit 9 -> BodyTooLarge
test("read after cancel fails with StreamAborted"):
test("empty returns None immediately"):
```

- [ ] **Step 3: Run** `sbt core/test`. Expected: compilation failure (types not defined)
- [ ] **Step 4: Implement** the types above in the listed files. `ByteStream.apply` wraps each array with `ByteBuffer.wrap`
- [ ] **Step 5: Run** `sbt core/test`. Expected: all pass
- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "Add build skeleton and core HTTP types"
```

---

### Task 2: Netty server with a pull-based request body

**Files:**
- Create: `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/NettyServer.scala` (`NettyServer`, `NettyServerConfig`)
- Create: `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/ConnectionHandler.scala` (one per channel; drives request -> handler -> response)
- Create: `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/RequestBody.scala` (`ByteStream` over the channel)
- Test: `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/NettyServerSuite.scala`, plus `TestClient.scala` (raw-socket helpers: send bytes, read one HTTP response)

**Interfaces:**
- Consumes: Task 1's `HttpHandler`, `HttpRequest`, `HttpResponse`, `ByteStream`, `Headers`, `StreamAborted`
- Produces:
  - `final case class NettyServerConfig(host: String = "127.0.0.1", port: Int = 0, maxInitialLineBytes: Int = 8192, maxHeaderBytes: Int = 16384, ioThreads: Int = 0)` (`0` = Netty default)
  - `final class NettyServer` with `def port: Int` (the bound port) and `def close(): Unit` (closes listener and event loops; tests use it, the server itself is crash-only)
  - `object NettyServer { def start(handler: HttpHandler, config: NettyServerConfig = NettyServerConfig())(using ExecutionContext): NettyServer }` (binds synchronously)

Design decisions the implementer cannot infer:
- `ChannelOption.AUTO_READ` false on child channels. The pipeline is `HttpServerCodec(maxInitialLineBytes, maxHeaderBytes, 8192)`, then `ConnectionHandler`. **No `HttpObjectAggregator`**
- One request at a time per connection: after the response completes, `ctx.read()` for the next request. Pipelined requests wait
- `RequestBody` copies each `HttpContent` into a heap `ByteBuffer` and releases the `ByteBuf` at once (no leaked refcounts). Content that arrives before a `read()` is queued (one `ctx.read()` can decode several pieces); `ctx.read()` is called only when the queue is empty and a `read()` is pending. `LastHttpContent` marks the end
- All channel state is touched on the channel's event loop; `Promise`s are completed there, and handler code runs on the given `ExecutionContext`

- [ ] **Step 1: Write failing tests**

```scala
test("passes method, raw path, raw query and headers through undecoded"):
  // handler echoes s"${method} ${rawPath} ${rawQuery} ${headers.get("x-test")}" as the body
  // raw socket sends "GET /bkt/a%2Fb%20c?list-type=2&prefix=x%2F HTTP/1.1\r\nHost: h\r\nX-Test: v\r\n\r\n"
  // body == "GET /bkt/a%2Fb%20c list-type=2&prefix=x%2F Some(v)"
test("streams a 1 GiB request body to the handler"):
  // handler reads to the end counting bytes and CRC32, replies "<count> <crc>"
  // client streams 1 GiB of a deterministic pattern with Content-Length (generated, never held whole)
  // reply matches the client's own count and CRC32
test("request body applies backpressure"):
  // handler awaits a latch before its first read()
  // a client thread writes a 256 MiB body in 64 KiB writes, counting bytes written
  // after 2 s, bytes written < 64 MiB (socket buffers plus at most one Netty read)
  // release the latch: handler reads all 256 MiB; client gets 200
test("serves sequential requests on one connection"):
  // two requests on one socket, both get 200 with their own bodies
```

- [ ] **Step 2: Run** `sbt netty/test`. Expected: compilation failure
- [ ] **Step 3: Implement** `NettyServer.start`, `ConnectionHandler` and `RequestBody` per the decisions above. Responses in this task may be written simply (full body pulled and written piecewise with `Content-Length`); Task 3 makes response writing backpressured
- [ ] **Step 4: Run** `sbt netty/test`. Expected: all pass, three runs in a row (timing-based test must not flake)
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add Netty server with pull-based request bodies"
```

---

### Task 3: Backpressured response bodies, chunked encoding and HEAD

**Files:**
- Create: `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/ResponseWriter.scala`
- Modify: `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/ConnectionHandler.scala`
- Test: `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/NettyResponseSuite.scala`

**Interfaces:**
- Consumes: Task 2's `NettyServer`, `ConnectionHandler`, `TestClient`
- Produces: `ResponseWriter.write(ctx: ChannelHandlerContext, request: HttpRequest, response: HttpResponse)(using ExecutionContext): Future[Unit]`, completing when the last byte is flushed or failing when the body or channel fails

Rules:
- `contentLength = Some(n)`: set `Content-Length: n` (unless the handler set it); fewer or more bytes than `n` from the body is an error (connection closed). `None`: `Transfer-Encoding: chunked`
- Pull loop: `body.read()`, write the buffer as `DefaultHttpContent`, wait for the write future **and** for `channel.isWritable` (via `channelWritabilityChanged`) before the next `read()`. End with `LastHttpContent`
- HEAD: write status and headers only, keep the handler's `Content-Length` header as given, `cancel()` the body, never read it
- Channel closes while writing: `cancel()` the response body

- [ ] **Step 1: Write failing tests**

```scala
test("streams a 1 GiB response with Content-Length"):  // client reads and checks count and CRC32
test("unknown length uses chunked encoding"):            // contentLength None; header Transfer-Encoding: chunked; body intact
test("response body applies backpressure"):
  // body generates up to 512 MiB, counting bytes handed out; client reads nothing for 2 s
  // bytes handed out < 64 MiB; then client reads all and the count matches
test("HEAD keeps Content-Length and sends no body; connection stays usable"):
  // handler sets header Content-Length: 12345, contentLength Some(0); then a GET on the same socket succeeds
test("client disconnect during download cancels the response body"):
  // client reads 1 MiB then closes; the body's cancel() is called within 5 s
```

- [ ] **Step 2: Run** `sbt netty/test`. Expected: the new tests fail
- [ ] **Step 3: Implement** `ResponseWriter` per the rules and use it from `ConnectionHandler`
- [ ] **Step 4: Run** `sbt netty/test`. Expected: all pass, three runs in a row
- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Stream Netty responses with backpressure, chunked encoding and HEAD"
```

---

### Task 4: Failure paths and Expect: 100-continue

**Files:**
- Modify: `ConnectionHandler.scala`, `RequestBody.scala`, `NettyServer.scala` (pipeline)
- Test: `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/NettyFailureSuite.scala`

**Interfaces:**
- Consumes: Tasks 2-3
- Produces: no new API; the behaviors below, documented in `NettyServer`'s scaladoc and `CLAUDE.md`

Rules:
- Client disconnect (`channelInactive` or an exception) fails a pending `read()` with `StreamAborted`, and every later read too
- Response sent before the request body was fully read: add `Connection: close`, write the response, then close the channel. Do not drain the body
- Handler Future fails, or throws: `500` with an empty body if no response bytes were sent, otherwise close the channel. Log it to `System.err` for now (logging is chosen in a later chunk)
- `Expect: 100-continue`: add Netty's `HttpServerExpectContinueHandler` to the pipeline. (A later chunk can defer the `100` until auth succeeds; not now)
- Initial line or headers over the configured limits: the codec marks the request as failed; reply `431` (headers) or `414` (line) with `Connection: close`
- `Connection: close` from the client or HTTP/1.0 without keep-alive: close after the response

- [ ] **Step 1: Write failing tests**

```scala
test("client disconnect mid-upload fails the pending read with StreamAborted"):
  // client sends headers with Content-Length 10 MiB, 1 MiB of body, then closes
  // the handler's read() future fails with StreamAborted within 5 s
test("early response without reading the body closes the connection"):
  // handler replies 403 at once; client sends headers (Content-Length 100 MiB) and 1 MiB
  // client receives 403 with Connection: close, then EOF; the server read far less than 100 MiB
test("handler failure gives 500 and the server keeps serving"):
  // handler fails its Future for path /fail; GET /fail -> 500; GET /ok on a new connection -> 200
test("Expect: 100-continue gets 100 then the final response"):
  // client sends headers with Expect: 100-continue, waits for "HTTP/1.1 100", sends body, gets 200
test("oversized headers get 431"):  // a 20 KiB header against maxHeaderBytes 16384
test("response body failure mid-stream closes the connection"):
  // body yields 1 MiB then fails; client sees fewer bytes than Content-Length, then EOF
```

- [ ] **Step 2: Run** `sbt netty/test`. Expected: the new tests fail
- [ ] **Step 3: Implement** the rules
- [ ] **Step 4: Run** `sbt test` (both modules). Expected: all pass, three runs in a row
- [ ] **Step 5: Update `CLAUDE.md`** with the adapter's behaviors (one line each, from the Rules lists of Tasks 2-4)
- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "Handle disconnects, early responses, handler failures and Expect: 100-continue"
```
