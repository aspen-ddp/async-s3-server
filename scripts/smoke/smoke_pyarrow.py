"""PyArrow smoke test, for pyarrow.sh: `write`, `read` and `files`, each in a process of its own. Reads S3_ENDPOINT and
the AWS_ variables."""
import hashlib
import os
import random
import sys

import boto3
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from pyarrow import fs

BUCKET = "smoke-pyarrow"
ROWS = 200_000
REGIONS = ["north", "a b", "x=y", "50%/z", "Zürich"]
SCHEMA = pa.schema([("id", pa.int64()), ("region", pa.string()), ("amount", pa.int64())])
PARTITIONING = ds.partitioning(pa.schema([("region", pa.string())]), flavor="hive")
BLOB = random.Random(1).randbytes(24 * 1024 * 1024)

s3 = fs.S3FileSystem(scheme="http", endpoint_override=os.environ["S3_ENDPOINT"].removeprefix("http://"),
                     region="us-east-1")


def check(actual, expected, what):
    if actual != expected:
        sys.exit(f"FAIL pyarrow: {what}: {actual!r}, expected {expected!r}")


def amount(i):
    return i * 7 % 1000


def write():
    table = pa.table({"id": range(ROWS), "region": [REGIONS[i % len(REGIONS)] for i in range(ROWS)],
                      "amount": [amount(i) for i in range(ROWS)]}, schema=SCHEMA)
    ds.write_dataset(table, f"{BUCKET}/sales", format="parquet", partitioning=PARTITIONING, filesystem=s3)
    pq.write_table(SCHEMA.empty_table(), f"{BUCKET}/empty.parquet", filesystem=s3)
    with s3.open_output_stream(f"{BUCKET}/blob") as out:
        for start in range(0, len(BLOB), 1_000_000):
            out.write(BLOB[start:start + 1_000_000])
    etag = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"]).head_object(Bucket=BUCKET, Key="blob")["ETag"]
    check(int(etag.strip('"').partition("-")[2] or 0) >= 2, True, f"blob, ETag {etag}, uploaded in several parts")


def read():
    sales = ds.dataset(f"{BUCKET}/sales", format="parquet", partitioning=PARTITIONING, filesystem=s3)
    for n, region in enumerate(REGIONS):
        found = sales.to_table(columns=["amount"], filter=ds.field("region") == region)
        expected = [amount(i) for i in range(n, ROWS, len(REGIONS))]
        check((found.num_rows, pc.sum(found["amount"]).as_py()), (len(expected), sum(expected)), f"region {region}")
    found = sales.to_table(columns=["id", "region"], filter=ds.field("id") < 100).sort_by("id")
    check(list(zip(found["id"].to_pylist(), found["region"].to_pylist())),
          [(i, REGIONS[i % len(REGIONS)]) for i in range(100)], "rows of the first ids")
    check(sales.count_rows(), ROWS, "rows in all")

    empty = pq.read_table(f"{BUCKET}/empty.parquet", filesystem=s3)
    check((empty.num_rows, empty.schema), (0, SCHEMA), "the table without rows")

    with s3.open_input_stream(f"{BUCKET}/blob") as stream:
        check(hashlib.sha256(stream.read()).hexdigest(), hashlib.sha256(BLOB).hexdigest(), "SHA-256 of blob")
    with s3.open_input_file(f"{BUCKET}/blob") as file:
        check(file.size(), len(BLOB), "size of blob")
        check(file.read_at(1000, 10_000_000), BLOB[10_000_000:10_001_000], "1000 bytes of blob at an offset")


def kind(path):
    return s3.get_file_info(f"{BUCKET}/{path}").type


def files():
    s3.create_dir(f"{BUCKET}/empty")
    check(kind("empty"), fs.FileType.Directory, "a new directory")
    s3.move(f"{BUCKET}/blob", f"{BUCKET}/moved/blob")
    check(kind("blob"), fs.FileType.NotFound, "the source of a move")
    with s3.open_input_stream(f"{BUCKET}/moved/blob") as stream:
        check(stream.read() == BLOB, True, "the target of a move has the bytes")
    s3.delete_file(f"{BUCKET}/moved/blob")
    check(kind("moved/blob"), fs.FileType.NotFound, "a deleted file")
    listed = {i.path.removeprefix(f"{BUCKET}/sales/").split("/")[0]
              for i in s3.get_file_info(fs.FileSelector(f"{BUCKET}/sales", recursive=True))}
    check(len(listed), len(REGIONS), f"directories of the dataset, {sorted(listed)}: how many")
    s3.delete_dir(f"{BUCKET}/sales")
    check(kind("sales"), fs.FileType.NotFound, "a deleted directory")


{"write": write, "read": read, "files": files}[sys.argv[1]]()
