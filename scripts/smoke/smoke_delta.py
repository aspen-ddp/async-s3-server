"""Delta Lake smoke test, for delta.sh: DIR and a subcommand, each in a process of its own: `create`, `append WRITER`
(eight at once), `verify`, `maintain`, `final`. The writers leave in DIR what they had acknowledged. Reads S3_ENDPOINT
and the AWS_ variables."""
import collections
import json
import os
import sys
import time

import boto3
import pyarrow as pa
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError

BUCKET = "smoke-delta"
TABLE = f"s3://{BUCKET}/events"
# Commits are protected by If-None-Match alone: no locking provider, and no unsafe rename
OPTIONS = {"AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT"], "AWS_ALLOW_HTTP": "true", "aws_conditional_put": "etag"}
SCHEMA = pa.schema([("writer", pa.int64()), ("n", pa.int64()), ("payload", pa.string())])
WRITERS, COMMITS, ROWS = 8, 5, 100

work = sys.argv[1]
s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])


def check(actual, expected, what):
    if actual != expected:
        sys.exit(f"FAIL delta: {what}: {actual!r}, expected {expected!r}")


def rows(version=None):
    """The (writer, n) of every row, in order."""
    # Not by the default engine, pyarrow's: with it the process may hang as it ends (1.7.0, on a local disk too)
    found = DeltaTable(TABLE, version=version, storage_options=OPTIONS).to_pyarrow_table(engine="datafusion")
    check(found.schema.names, SCHEMA.names, "columns")
    check([p for w, n, p in zip(*(found[c].to_pylist() for c in SCHEMA.names)) if p != f"payload {w} {n}"], [],
          "payloads that are not their row's")
    return sorted(zip(found["writer"].to_pylist(), found["n"].to_pylist()))


def keys(prefix):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    return [found["Key"] for page in pages for found in page.get("Contents", [])]


def create():
    write_deltalake(TABLE, SCHEMA.empty_table(), storage_options=OPTIONS)
    check(rows(), [], "rows of the new table")
    try:
        s3.put_object(Bucket=BUCKET, Key="events/_delta_log/00000000000000000000.json", Body=b"{}", IfNoneMatch="*")
    except ClientError as e:
        check(e.response["ResponseMetadata"]["HTTPStatusCode"], 412, "status of a second commit of version 0")
    else:
        sys.exit("FAIL delta: a second commit of version 0 was accepted")


def append(writer):
    # All start together, or the first might be done before the last is up
    open(f"{work}/ready-{writer}", "w").close()
    deadline = time.monotonic() + 120
    while not all(os.path.exists(f"{work}/ready-{w}") for w in range(WRITERS)):
        check(time.monotonic() < deadline, True, "all writers started within 120 s")
        time.sleep(0.01)
    acknowledged, conflicts = [], 0
    for commit in range(COMMITS):
        ns = range(commit * ROWS, (commit + 1) * ROWS)
        table = pa.table({"writer": [writer] * ROWS, "n": ns, "payload": [f"payload {writer} {n}" for n in ns]},
                         schema=SCHEMA)
        while True:
            try:
                write_deltalake(TABLE, table, mode="append", storage_options=OPTIONS)
                break
            except CommitFailedError as e:  # it lost too many races, and says that nothing was committed
                conflicts += 1
                check(conflicts <= 50, True, f"writer {writer} gets its commits through, last: {e}")
        acknowledged += [(writer, n) for n in ns]
    with open(f"{work}/acknowledged-{writer}", "w") as f:
        json.dump(acknowledged, f)
    print(f"writer {writer}: {COMMITS} commits, {conflicts} given up as conflicts and made again")


def verify():
    acknowledged = []
    for writer in range(WRITERS):
        with open(f"{work}/acknowledged-{writer}") as f:
            acknowledged += map(tuple, json.load(f))
    check(len(acknowledged), WRITERS * COMMITS * ROWS, "rows acknowledged")
    found = collections.Counter(rows())
    check([row for row in acknowledged if found[row] != 1][:5], [], "acknowledged rows not there exactly once")
    check(sum(found.values()), len(acknowledged), "rows in all")
    log = [os.path.basename(key) for key in keys("events/_delta_log/") if key.endswith(".json")]
    check(log, [f"{version:020}.json" for version in range(WRITERS * COMMITS + 1)], "commits in the log")
    # Or the writers took turns, and nothing was tested
    history = DeltaTable(TABLE, storage_options=OPTIONS).history()
    retries = sum(int(entry.get("operationMetrics", {}).get("num_retries", 0)) for entry in history)
    check(retries > 0, True, "commits that lost a race for their version, and took a later one")


def maintain():
    table = DeltaTable(TABLE, storage_options=OPTIONS)
    check(table.version(), WRITERS * COMMITS, "version before the delete")
    table.delete("writer = 0")
    table.optimize.compact()
    check(len(rows(version=WRITERS * COMMITS)), WRITERS * COMMITS * ROWS, "rows of the version before the delete")
    vacuumed = table.vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)
    check(len(vacuumed) >= WRITERS * COMMITS, True, f"files vacuumed, {len(vacuumed)}: enough")
    left = {key.removeprefix("events/") for key in keys("events/")}
    check(sorted(left & set(vacuumed)), [], "vacuumed files still in S3")


def final():
    check(rows(), [(w, n) for w in range(1, WRITERS) for n in range(COMMITS * ROWS)], "rows at the end")


command, *arguments = sys.argv[2:]
{"create": create, "append": append, "verify": verify, "maintain": maintain, "final": final}[command](
    *map(int, arguments))
