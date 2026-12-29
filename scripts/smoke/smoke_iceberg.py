"""Iceberg smoke test, for iceberg.sh: DIR and one of `write`, `read` and `drop`, each in a process of its own. DIR
holds the SQLite catalog. Reads S3_ENDPOINT and the AWS_ variables."""
import os
import sys

import boto3
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.types import DoubleType

BUCKET = "smoke-iceberg"
FIRST, DELETED, LATER = 1000, 100, 500  # rows appended first, deleted, and appended with a score

work, command = sys.argv[1:]
catalog = SqlCatalog("smoke", **{
    "uri": f"sqlite:///{work}/catalog.db", "warehouse": f"s3://{BUCKET}/wh", "s3.endpoint": os.environ["S3_ENDPOINT"],
    "s3.region": "us-east-1", "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
    "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"]})


def check(actual, expected, what):
    if actual != expected:
        sys.exit(f"FAIL iceberg: {what}: {actual!r}, expected {expected!r}")


def expected_now():
    return ([(i, f"name {i}", None) for i in range(DELETED, FIRST)]
            + [(i, f"name {i}", i / 2) for i in range(FIRST, FIRST + LATER)])


def rows(scan):
    found = scan.to_arrow()
    return sorted(zip(*(found[name].to_pylist() for name in found.schema.names)))


def write():
    catalog.create_namespace("smoke")
    schema = pa.schema([("id", pa.int64()), ("name", pa.string())])
    table = catalog.create_table("smoke.events", schema=schema)
    table.append(pa.table({"id": range(FIRST), "name": [f"name {i}" for i in range(FIRST)]}, schema=schema))
    with open(f"{work}/first-snapshot", "w") as f:
        f.write(str(table.current_snapshot().snapshot_id))
    table.delete(f"id < {DELETED}")
    with table.update_schema() as update:
        update.add_column("score", DoubleType())
    ids = range(FIRST, FIRST + LATER)
    table.append(pa.table({"id": ids, "name": [f"name {i}" for i in ids], "score": [i / 2 for i in ids]},
                          schema=schema.append(pa.field("score", pa.float64()))))


def first_snapshot():
    with open(f"{work}/first-snapshot") as f:
        return int(f.read())


def read():
    table = catalog.load_table("smoke.events")
    check(rows(table.scan()), expected_now(), "rows now")
    check(rows(table.scan(row_filter="score >= 700")), [row for row in expected_now() if (row[2] or 0) >= 700],
          "rows of a high score")
    check(rows(table.scan(snapshot_id=first_snapshot())), [(i, f"name {i}") for i in range(FIRST)],
          "rows of the first snapshot")


def drop():
    table = catalog.load_table("smoke.events")
    table.maintenance.expire_snapshots().by_id(first_snapshot()).commit()
    table = catalog.load_table("smoke.events")
    check(first_snapshot() in [s.snapshot_id for s in table.snapshots()], False, "the expired snapshot is still listed")
    check(rows(table.scan()), expected_now(), "rows after a snapshot expired")
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])

    def keys():
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET)
        return {f"s3://{BUCKET}/{found['Key']}" for page in pages for found in page.get("Contents", [])}

    # What the last metadata names. Files of the expired snapshot alone are no longer the table's to remove
    named = {table.metadata_location, table.current_snapshot().manifest_list,
             *table.inspect.files()["file_path"].to_pylist()}
    check(sorted(named - keys()), [], "files of the table that S3 does not have")
    catalog.purge_table("smoke.events")
    check(sorted(named & keys()), [], "files left by purge_table")
    try:
        catalog.load_table("smoke.events")
    except NoSuchTableError:
        return
    sys.exit("FAIL iceberg: the dropped table still loads")


{"write": write, "read": read, "drop": drop}[command]()
