# L11 External Validation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Real S3 clients (`ceph/s3-tests`, AWS CLI, boto3, rclone, restic) run against a standalone in-memory server.
`ceph/s3-tests` results are recorded as a Phase 1 pass list and a pass rate, and any later run checks itself against
that list.

**Architecture:**
- **Server.** A `StandaloneServer` main in the `netty` module wires `InMemoryBackend` + `S3Handler` + `NettyServer`
  from command-line flags, and prints one `listening on host:port` line.
- **Launcher.** A shared bash library builds the classpath once, starts the server on an ephemeral port, waits for
  that line, and kills the JVM on exit.
- **Scripts on top of the launcher:**
  - A smoke script per client.
  - An s3-tests runner. It builds a `uv` venv, writes the s3-tests config, loads a small pytest plugin that replaces
    s3-tests' versioned-listing cleanup, and hands the JUnit XML to a stdlib-only Python report that compares it
    with the pass list.

**Tech Stack:** Scala 3.7.3 and Netty (existing), bash, Python 3 stdlib (report), `uv` (venvs, AWS CLI via `uvx`),
pytest (s3-tests' own requirements plus `pytest-timeout`).

**Spec:** `/home/rakis/devel/amoeba-s3/docs/superpowers/specs/2026-12-16-s3-server-design.md` (chunk L11, and the
Validation section).

## Global Constraints

- L11 (verbatim from the spec): "A script that starts the standalone in-memory server and runs `ceph/s3-tests` from
  `../ceph/src/test/rgw/s3-tests`, with a list of the tests expected to pass for Phase 1 and the pass rate. Smoke
  scripts for AWS CLI, boto3, rclone and restic"
- The spec leaves the configuration format for the standalone server to us. Ruling: command-line flags only, no
  config file.
- The spec says "The exact Phase 1 subset of `ceph/s3-tests`" is ours to choose. Ruling:
  - Run all of `s3tests/functional/test_s3.py` and `s3tests/functional/test_headers.py`.
  - The pass list is every test that passed in two consecutive runs.
  - IAM, STS, SNS, s3select and s3control are outside Phase 1 and are not run.
- Phase 2/3 features (versioning, CopyObject, ...) remain non-goals. Ruling: s3-tests' cleanup calls
  `list_object_versions` (`GET /bucket?versions`, NotImplemented here) before and after every test. We don't
  implement it. Instead a pytest plugin of ours replaces s3-tests' `list_versions` helper with a ListObjectsV2
  listing.
  - Without the plugin, every test after the first would error in setup.
  - It changes only cleanup, never a test body.
  - Cost if wrong: if someone wants ListObjectVersions on unversioned buckets, that is a separate core change later.
- `sbt test` stays hermetic: no task adds a network-, Python- or external-tool-dependent test to sbt.
- Scripts never modify the ceph checkout. pytest runs with `-p no:cacheprovider` and `PYTHONDONTWRITEBYTECODE=1`.
- Scripts are `bash` with `set -euo pipefail`. They are run from the repository root or by absolute path: each
  resolves the repo root from its own location.
- Python we write runs with `python3 -I`. It uses no third-party imports except in the boto3 smoke and the s3-tests
  plugin, which run inside their own venvs.
- Commits go straight to `main`. The full `sbt test` must pass before each commit. Messages end with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. A script that fails midway (bad credentials, a client error) leaves no `StandaloneServer` JVM running. The
   EXIT trap kills it. Task 2 checks this with `pgrep` after a planted failure.
2. A server that cannot start (bad flag, port in use) makes the launcher fail within seconds and print the JVM's
   stderr. It does not wait out the 60 s readiness limit. Task 2 checks this with `--port notanumber`.
3. A pass-listed test that fails, errors, is skipped, or is missing from the JUnit file entirely (renamed,
   deselected) counts as a regression. Task 4's report tests cover each case.
4. A test whose body passes but whose teardown errors counts as not passed. pytest records the teardown error on the
   same `testcase`, or on a second one with the same name, and any non-pass entry wins. Task 4's report tests cover
   this.
5. Running s3-tests leaves the ceph checkout clean (no `.pytest_cache`, no `__pycache__`). Task 4 checks this with
   `git -C ../ceph status --porcelain src/test/rgw/s3-tests`.

---

## File Structure

| File | Responsibility |
|---|---|
| `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/StandaloneServer.scala` | Flag parsing, wiring, `main` |
| `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/StandaloneServerSuite.scala` | Its tests |
| `scripts/lib/standalone.sh` | `standalone_classpath`, `standalone_start` (sets `S3_PORT`, EXIT trap), smoke credentials |
| `scripts/smoke/aws-cli.sh` | AWS CLI smoke |
| `scripts/smoke/boto3.sh` + `scripts/smoke/smoke_boto3.py` | boto3 smoke |
| `scripts/smoke/rclone.sh` | rclone smoke |
| `scripts/smoke/restic.sh` | restic smoke |
| `scripts/s3-tests/run.sh` | venv, config, server, pytest, report |
| `scripts/s3-tests/cleanup_shim.py` | pytest plugin replacing s3-tests' `list_versions` |
| `scripts/s3-tests/report.py` | JUnit vs pass list: rate, regressions, newly passing; `--update` |
| `scripts/s3-tests/test_report.py` | unittest tests for `report.py` |
| `scripts/s3-tests/phase1-pass-list.txt` | Sorted node ids expected to pass |
| `README.md`, `CLAUDE.md`, `Backlog.txt` | Docs, pass rate, triaged Phase 1 failures |

---

### Task 1: `StandaloneServer`

**Files:**
- Create: `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/StandaloneServer.scala`
- Test: `netty/src/test/scala/io/github/aspen_ddp/asyncs3/netty/StandaloneServerSuite.scala`

**Interfaces:**
- Consumes: `InMemoryBackend()`, `S3Handler(S3Config(region), CredentialProvider.static(creds*), backend)`,
  `NettyServer.start(handler, NettyServerConfig(host = ..., port = ...))`, `Credentials(accessKeyId, secretAccessKey)`.
  The test uses `TestSigner.sign` and `TestClient` exactly as `NettyS3Suite` does.
- Produces:
  - `final case class StandaloneConfig(host: String = "127.0.0.1", port: Int = 9000, region: String = "us-east-1", credentials: Seq[Credentials])`.
  - `object StandaloneServer` with:
    - `def parseArgs(args: Seq[String]): Either[String, StandaloneConfig]`
    - `def launch(args: Seq[String], out: java.io.PrintStream)(using ExecutionContext): Either[String, NettyServer]`
    - `def main(args: Array[String]): Unit`
  - Command line:
    - `--host H`, `--port N` (0..65535), `--region R`, and `--key ACCESS:SECRET`, which repeats.
    - At least one `--key` is required.
    - The key is split at the first `:`.
    - `launch` prints exactly `listening on <host>:<boundPort>` to `out` and flushes it.
    - `main`:
      - On a parse error, prints `<error>` and a usage line to stderr and exits 2.
      - Otherwise uses the global EC, registers a shutdown hook that closes the server, and blocks the main thread
        until the JVM exits.

- [ ] **Step 1: Write the failing tests**

  - `parseArgs(Seq("--key", "a:b"))` returns `Right(StandaloneConfig("127.0.0.1", 9000, "us-east-1", Seq(Credentials("a", "b"))))`.
  - All flags and two keys parse, in order. One key is `testid:h7Gh/xu+BL=Q:x`, which must give the secret `h7Gh/xu+BL=Q:x`.
  - Each of these returns a `Left` whose message names the problem:
    - no `--key`;
    - `--key nocolon`;
    - `--key :secret` (empty access key);
    - `--port 70000`;
    - `--port x`;
    - `--port` given as the last argument with no value;
    - `--bogus`.
  - `launch(Seq("--port", "0", "--key", "AK:SK"), out)` writes exactly one line matching
    `listening on 127.0.0.1:(\d+)`, and the port in it equals `server.port`.
    - Over that port, these requests signed with `AK`/`SK` succeed:
      - `PUT /b` → 200;
      - `PUT /b/k` with body `hello` → 200;
      - `GET /b/k` → 200 with body `hello`.
    - A `GET /b/k` signed with an unknown key `XX`/`SK` → 403 with `<Code>InvalidAccessKeyId</Code>`.
    - Close the server in `finally`.
  - `launch(Seq("--bogus"), out)` is a `Left` and writes nothing to `out`.

- [ ] **Step 2: Run to verify it fails**
  Run: `sbt "netty/testOnly *StandaloneServerSuite"`
  Expected: compile failure, because `StandaloneServer` is not found.

- [ ] **Step 3: Implement `StandaloneServer.scala`** with the interface above. Scaladoc says:
  - It is for tests and smoke scripts: the data lives in memory and is lost on exit.
  - Secrets given with `--key` are visible in the process list.

- [ ] **Step 4: Run to verify it passes**
  Run: `sbt "netty/testOnly *StandaloneServerSuite"`, then `sbt test`.
  Expected: all pass, no warnings.

- [ ] **Step 5: Commit**: `Standalone in-memory server main for external clients`.

---

### Task 2: Launcher library, AWS CLI and boto3 smoke scripts

**Files:**
- Create: `scripts/lib/standalone.sh`, `scripts/smoke/aws-cli.sh`, `scripts/smoke/boto3.sh`, `scripts/smoke/smoke_boto3.py`

**Interfaces:**
- Consumes: Task 1's command line and its `listening on` line.
- Produces (sourced by Tasks 3 and 4):
  - `REPO_ROOT`, set from the library's own location.
  - `SMOKE_ACCESS_KEY=smoke-access-key` and `SMOKE_SECRET_KEY=smoke/secret+key=`. The `/`, `+` and `=` exercise
    signing.
  - `standalone_classpath`:
    - Echoes the runtime classpath, cached in `target/standalone.classpath`.
    - Rebuilds the cache with `sbt -batch -error "export netty/Runtime/fullClasspath"` (last output line) when any
      `*.scala` or `build.sbt` is newer than the cache.
    - Runs `sbt -batch netty/compile` first, so the classes exist.
  - `standalone_start [extra flags...]`:
    - Launches `java -cp "$cp" io.github.aspen_ddp.asyncs3.netty.StandaloneServer --port 0 "$@"` in the background,
      with stdout and stderr to `target/standalone-<pid>.log`.
    - Polls the log every 0.2 s for `listening on 127.0.0.1:PORT`, then exports `S3_PORT` and
      `S3_ENDPOINT=http://127.0.0.1:$S3_PORT`.
    - If the JVM exits first, prints the log to stderr and returns 1.
    - If 60 s pass without the line, does the same.
    - Installs `trap standalone_stop EXIT`, which kills the JVM and waits for it.
- Smoke scripts print `PASS <client>` on success and exit 0. Any failure exits non-zero, via `set -e` or an explicit
  check.

- [ ] **Step 1: Write `scripts/smoke/aws-cli.sh` first, then run it before the library exists**
  - Uses `aws` from PATH, else `uvx --from awscli aws`.
  - Environment:
    - `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` set to the smoke keys;
    - `AWS_DEFAULT_REGION=us-east-1`;
    - `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` pointing at empty files in a `mktemp -d` dir, removed on
      exit;
    - `--endpoint-url "$S3_ENDPOINT"` on every call.
  - Steps:
    1. `s3 mb s3://smoke-aws`.
    2. `s3 cp` a 1 KiB file and a 20 MiB random file. 20 MiB exceeds the 8 MiB multipart threshold.
    3. `s3 ls s3://smoke-aws/` lists both.
    4. `s3 cp` both back; `cmp` each against its original.
    5. `s3api head-object` on the 20 MiB key reports `ContentLength` 20971520.
    6. `s3 rm --recursive`, then `s3 rb`.

  Expected: fails with `standalone.sh: No such file or directory`.

- [ ] **Step 2: Implement `scripts/lib/standalone.sh`**; run `scripts/smoke/aws-cli.sh`.
  Expected: `PASS aws-cli`.

- [ ] **Step 3: Planted failure (Review Focus 1)**
  Temporarily start the server with `--key smoke-access-key:wrong`, then run `aws-cli.sh`.
  Expected: non-zero exit with a `SignatureDoesNotMatch` message, and `pgrep -f StandaloneServer` prints nothing.
  Revert.

- [ ] **Step 4: Fail-fast start (Review Focus 2)**
  Run: `bash -c 'source scripts/lib/standalone.sh; time standalone_start --port notanumber'`
  Expected: returns 1 in under 10 s, and prints the usage error.

- [ ] **Step 5: Write `smoke_boto3.py` and `boto3.sh`**
  - `boto3.sh` runs `uv run --no-project --with boto3 python -I scripts/smoke/smoke_boto3.py`, passing the endpoint
    and keys through the environment.
  - The Python, on bucket `smoke-boto3`:
    1. `put_object` of a small object; `get_object` with `Range='bytes=1-3'` returns the expected 3 bytes.
    2. `upload_file` of 20 MiB with `TransferConfig(multipart_threshold=8 MiB, multipart_chunksize=8 MiB)`.
       `head_object`'s ETag ends with `-3`.
    3. `download_file` of it; its sha256 equals the source's.
    4. Put 25 keys `p/NN`. Paginated `list_objects_v2` with `MaxKeys=10` yields 3 pages and 25 keys, in order.
    5. `delete_objects` on all keys returns no `Errors`; `delete_bucket`.
    6. Print `PASS boto3`.

  Run: `scripts/smoke/boto3.sh`. Expected: `PASS boto3`. Then plant the wrong key as in Step 3.
  Expected: non-zero exit and no JVM left. Revert.

- [ ] **Step 6:** `sbt test` green. Commit: `Standalone launcher and AWS CLI and boto3 smoke scripts`.

---

### Task 3: rclone and restic smoke scripts

**Files:**
- Create: `scripts/smoke/rclone.sh`, `scripts/smoke/restic.sh`

**Interfaces:**
- Consumes: Task 2's `standalone.sh`.
- Produces: the same `PASS <client>` contract. Both scripts start with the same check: if the tool is not on PATH,
  print `SKIP <client>: <tool> not installed` and exit 77. They never download a binary.

- [ ] **Step 1: Check for the tools**
  Run: `command -v rclone restic`.
  If either is missing, ask your human partner to install it (e.g. `! sudo apt install rclone restic`) before Step 3,
  and record the answer in the ledger. A tool that stays missing makes its verification step a recorded SKIP, not a
  PASS.

- [ ] **Step 2: Write `rclone.sh`**
  - Configures the remote only through the environment:
    - `RCLONE_CONFIG_SMOKE_TYPE=s3`, `..._PROVIDER=Other`, `..._ENDPOINT`, `..._ACCESS_KEY_ID`,
      `..._SECRET_ACCESS_KEY`, `..._REGION=us-east-1`;
    - `RCLONE_CONFIG=/dev/null`.
  - Steps:
    1. Make a source dir: 3 small files, a nested `sub/` file, and a 12 MiB file.
    2. `rclone mkdir smoke:smoke-rclone`.
    3. `rclone copy src smoke:smoke-rclone --s3-upload-cutoff 5M --s3-chunk-size 5M`. This forces multipart.
    4. `rclone check src smoke:smoke-rclone` → 0 differences.
    5. `rclone copy` back to a new dir, then `diff -r`.
    6. `rclone purge smoke:smoke-rclone`.
    7. `rclone lsd smoke:` no longer lists the bucket.

- [ ] **Step 3: Run `scripts/smoke/rclone.sh`**
  Expected: `PASS rclone`, or `SKIP rclone: rclone not installed` with exit 77.

- [ ] **Step 4: Write `restic.sh`**
  - Environment: `RESTIC_REPOSITORY=s3:$S3_ENDPOINT/smoke-restic`, `RESTIC_PASSWORD=smoke`, and `AWS_*` set to the
    smoke keys.
  - Steps:
    1. `restic init`.
    2. `restic backup src`. `src` holds the same tree as the rclone smoke.
    3. `restic snapshots --json` holds one snapshot.
    4. `restic check --read-data`.
    5. `restic restore latest --target out`, then `diff -r`.

- [ ] **Step 5: Run `scripts/smoke/restic.sh`**
  Expected: `PASS restic`, or a SKIP with exit 77. For each tool present, plant a wrong key as in Task 2 Step 3.
  Expected: non-zero exit and no JVM left. Revert.

- [ ] **Step 6:** `sbt test` green. Commit: `rclone and restic smoke scripts`.

---

### Task 4: s3-tests runner and report

**Files:**
- Create: `scripts/s3-tests/report.py`, `scripts/s3-tests/test_report.py`, `scripts/s3-tests/cleanup_shim.py`,
  `scripts/s3-tests/run.sh`, `scripts/s3-tests/phase1-pass-list.txt` (empty for now)

**Interfaces:**
- Consumes: Task 2's `standalone.sh`.
- Produces the following `report.py` functions:

  | Function | Returns |
  |---|---|
  | `node_id(classname: str, name: str) -> str` | `"s3tests.functional.test_s3"`, `"test_x[a]"` → `"s3tests/functional/test_s3.py::test_x[a]"` |
  | `parse_junit(path: str) -> dict[str, bool]` | node id → passed. A `testcase` passes if it has no `failure`, `error` or `skipped` child. A node id seen several times passes only if every entry passed |
  | `compare(results: dict[str, bool], pass_list: set[str]) -> Report` | `@dataclass Report(passed: int, total: int, regressions: list[str], newly_passing: list[str])`, both lists sorted. A regression is a pass-listed id that is not passed or not present |
  | `format_report(r: Report) -> str` | The output below |
  | `main(argv: list[str]) -> int` | Takes `--junit PATH`, `--pass-list PATH`, `[--update]`. Returns 1 if there are regressions, else 0. `--update` rewrites the pass list as the sorted passed ids, then reports against it |

  `format_report` output:
  - `s3-tests: <passed> passed of <total> (<pct>%)`, where `pct` has one decimal and `0.0` when `total` is 0;
  - `regressions: <n>`, followed by one indented id per line;
  - `newly passing: <m>`, followed by one indented id per line, then the line
    `run with --update to add them to the pass list` when `m > 0`.

- Command line: `run.sh [pytest args...]`.
  - Environment:
    - `S3TESTS_DIR`, default `$REPO_ROOT/../ceph/src/test/rgw/s3-tests`;
    - `S3TESTS_PASS_LIST`, default `scripts/s3-tests/phase1-pass-list.txt`.
  - Writes `target/s3-tests/junit.xml`, `target/s3-tests/pytest.log` and `target/s3-tests/s3tests.conf`.
  - Its exit status is `report.py`'s, not pytest's: failing tests are expected.
  - Extra arguments go to pytest, e.g. `-k bucket_list` for a quick run.

- [ ] **Step 1: Write `test_report.py`** (unittest, stdlib only). Its tests build small JUnit files in a temp dir:
  - `node_id`, plain and parametrized.
  - A passing testcase, and one each with `<failure>`, `<error>` and `<skipped>`: one passed of four.
  - The same name twice, once passed and once with `<error>` (a teardown error): not passed (Review Focus 4).
  - A pass-listed id that fails, and a pass-listed id absent from the JUnit file: both are regressions (Review
    Focus 3). Exit status 1.
  - A passed id not in the pass list is newly passing. Exit status 0. The output contains the `--update` hint.
  - `--update` writes the sorted passed ids, one per line with a trailing newline. A second `main` against it reports
    0 regressions and 0 newly passing.
  - `format_report(Report(0, 0, [], []))` begins `s3-tests: 0 passed of 0 (0.0%)`.

- [ ] **Step 2: Run to verify it fails**
  Run: `python3 -I -m unittest discover -s scripts/s3-tests -p 'test_*.py'`
  Expected: an ImportError for `report`.

- [ ] **Step 3: Implement `report.py`** using `xml.etree.ElementTree` and `argparse`. Rerun.
  Expected: all OK.

- [ ] **Step 4: Write `cleanup_shim.py`**, a pytest plugin.
  - In `pytest_collection_finish` it takes `sys.modules['s3tests.functional']`. Not in `pytest_configure`: `s3tests`
    becomes importable only once collection has put the rootdir on `sys.path`. It replaces that module's attribute
    `list_versions` with
    `list_versions(client, bucket, batch_size)`.
  - The replacement pages `list_objects_v2(Bucket=..., MaxKeys=batch_size, ContinuationToken=...)` and yields
    `[{'Key': k} for each Contents]`.
  - It also aborts every upload in `list_multipart_uploads` once, before the first batch.
  - Module docstring:
    - why the plugin exists (ListObjectVersions is outside Phase 1; s3-tests cleans up with it);
    - that it touches cleanup only.

- [ ] **Step 5: Write `run.sh`**
  1. Fail with a clear message if `$S3TESTS_DIR/s3tests/functional/test_s3.py` is missing or `uv` is absent.
  2. Venv `target/s3-tests-venv`:
     - create it with `uv venv --python 3.12`, then
       `uv pip install --python target/s3-tests-venv/bin/python -r "$S3TESTS_DIR/requirements.txt" pytest-timeout`;
     - recreate it only when the sha256 of `requirements.txt` differs from `target/s3-tests-venv/.requirements.sha256`.
  3. Start the server with three keys, from the sample config's main, alt and tenant users:
     - `0555b35654ad1656d804:h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q==`
     - `NOPQRSTUVWXYZABCDEFG:nopqrstuvwxyzabcdefghijklmnabcdefghijklm`
     - `HIJKLMNOPQRSTUVWXYZA:opqrstuvwxyzabcdefghijklmnopqrstuvwxyzab`
  4. Write `s3tests.conf` from `s3tests.conf.SAMPLE`'s sections, with these changes:
     - `host = 127.0.0.1`, `port = $S3_PORT`, `is_secure = False`;
     - `bucket prefix = s3tests-{random}-`;
     - in `[s3 main]`, `[s3 alt]` and `[s3 tenant]`, set `user_id` and `display_name` to that section's
       `access_key`, because our owner identity is the access key id;
     - `api_name = us-east-1`;
     - `[iam]`, `[iam root]` and `[iam alt root]` keep their sample values (unused; `configure()` requires them).
  5. Run pytest:
     ```
     cd "$S3TESTS_DIR" && PYTHONDONTWRITEBYTECODE=1 S3TEST_CONF=... PYTHONPATH="$REPO_ROOT/scripts/s3-tests" \
       "$REPO_ROOT/target/s3-tests-venv/bin/pytest" -p no:cacheprovider -p cleanup_shim --timeout=120 -q -rN \
       --junitxml="$REPO_ROOT/target/s3-tests/junit.xml" \
       s3tests/functional/test_s3.py s3tests/functional/test_headers.py "$@" > pytest.log 2>&1 || true
     ```
  6. Exit with `python3 -I scripts/s3-tests/report.py --junit ... --pass-list "$S3TESTS_PASS_LIST"`.

- [ ] **Step 6: Smoke the runner**
  Run: `scripts/s3-tests/run.sh -k 'test_bucket_list_empty or test_bucket_create_naming_bad_short_one'`
  Expected:
  - `s3-tests: N passed of 2`;
  - both ids under `newly passing` if they pass;
  - `regressions: 0`;
  - exit 0.

  If the log shows setup errors that mention `list_object_versions`, the shim isn't loaded; fix it.

- [ ] **Step 7: Check the ceph checkout (Review Focus 5)**
  Run: `git -C ../ceph status --porcelain src/test/rgw/s3-tests`
  Expected: empty.

- [ ] **Step 8:** `sbt test` green. Commit: `s3-tests runner: venv, config, cleanup shim, pass-list report`.

---

### Task 5: Phase 1 pass list, pass rate, triage, docs

**Files:**
- Modify: `scripts/s3-tests/phase1-pass-list.txt`, `README.md`, `CLAUDE.md`, `Backlog.txt`

- [ ] **Step 1: Record the pass list**
  Run `scripts/s3-tests/run.sh` (the full run), then `report.py --update` against its JUnit. Run it again.
  Expected: the second run reports `regressions: 0`.

  A pass-listed test that fails on the second run is flaky:
  - remove it from the list;
  - name it in the ledger;
  - add it to `Backlog.txt` under "Follow-ups from L11".

- [ ] **Step 2: Triage the failures**
  Read `junit.xml` and group every failing test by cause: the S3 error code and message, or the assertion.
  - **Out of scope:** a cause that is a feature outside Phase 1 (a NotImplemented subresource or header,
    versioning, ACLs, policies, ...). Count it in its group.
  - **Phase 1 bug:** a cause in a Phase 1 operation (buckets, objects, ranges, conditionals, listing,
    DeleteObjects, multipart, SigV4, aws-chunked). Add one `Backlog.txt` line per cause under
    "Follow-ups from L11 (2026-12-17)", naming one or two example tests.

  Do not fix them in L11.

- [ ] **Step 3: Write the docs**
  - **`README.md`**, new section "Running against real clients":
    - starting the standalone server (`sbt "netty/runMain io.github.aspen_ddp.asyncs3.netty.StandaloneServer --key AK:SK"`);
    - the four smoke scripts and the 77 skip code;
    - `scripts/s3-tests/run.sh`: what it needs (`uv`, the ceph checkout), the pass list, and how to update it;
    - the current pass rate as `P of N (R%)` with the date.
  - **`CLAUDE.md`**:
    - add `StandaloneServer` to the netty row;
    - add the script commands to "Build and test", e.g. `scripts/smoke/aws-cli.sh` and `scripts/s3-tests/run.sh`;
    - add one bullet each on the cleanup shim and on the owner = access key mapping in the generated config.

- [ ] **Step 4: Final check**
  Run `scripts/s3-tests/run.sh` once more → `regressions: 0`. Then the four smoke scripts → PASS or recorded SKIP.
  Then `sbt test` green.

  Commit: `s3-tests Phase 1 pass list (<P> of <N>), triaged failures, client validation docs`.
