"""DuckDB smoke test, for duckdb.sh: `write DIR`, then `read DIR` in a process of its own. DIR is DuckDB's home, for its
extensions. Reads S3_ENDPOINT and the AWS_ variables."""
import hashlib
import os
import sys

import boto3
import duckdb

BUCKET = "s3://smoke-duckdb"
ROWS = 200_000
REGIONS = ["north", "a b", "x=y", "50%/z", "Zürich"]
BIG_ROWS = 800_000  # of 32 hex digits, which do not compress: about 26 MB


def check(actual, expected, what):
    if actual != expected:
        sys.exit(f"FAIL duckdb: {what}: {actual!r}, expected {expected!r}")


def amount(i):
    return i * 7 % 1000


def connect(home):
    os.makedirs(home, exist_ok=True)
    db = duckdb.connect(config={"home_directory": home, "extension_directory": f"{home}/extensions"})
    try:
        db.execute("INSTALL httpfs")
    except duckdb.Error as e:
        sys.exit(f"FAIL duckdb: cannot fetch DuckDB's httpfs extension: {e}")
    db.execute("LOAD httpfs")
    db.execute(f"""CREATE SECRET (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
        SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', REGION 'us-east-1', URL_STYLE 'path', USE_SSL false,
        ENDPOINT '{os.environ["S3_ENDPOINT"].removeprefix("http://")}')""")
    return db


def write(db):
    db.execute(f"""COPY (SELECT i AS id, ?[i % {len(REGIONS)} + 1] AS region, i * 7 % 1000 AS amount
        FROM range({ROWS}) t(i)) TO '{BUCKET}/sales' (FORMAT parquet, PARTITION_BY (region))""", [REGIONS])
    db.execute(f"""COPY (SELECT i AS id, 'none' AS region, i AS amount FROM range(10) t(i) WHERE i < 0)
        TO '{BUCKET}/empty.parquet' (FORMAT parquet)""")
    db.execute("SET s3_uploader_max_filesize = '50GB'")  # parts of about 5 MB; by default they are of 80
    db.execute(f"""COPY (SELECT i AS id, md5(i::VARCHAR) AS digest FROM range({BIG_ROWS}) t(i))
        TO '{BUCKET}/big.parquet' (FORMAT parquet)""")
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])
    head = s3.head_object(Bucket="smoke-duckdb", Key="big.parquet")
    check(head["ContentLength"] > 20 * 1024 * 1024, True, f"big.parquet has {head['ContentLength']} bytes, enough")
    parts = head["ETag"].strip('"').partition("-")[2]
    check(int(parts or 0) >= 2, True, f"big.parquet, ETag {head['ETag']}, uploaded in several parts")


def read(db):
    sales = f"read_parquet('{BUCKET}/sales/**/*.parquet', hive_partitioning = true)"
    ids = {region: range(n, ROWS, len(REGIONS)) for n, region in enumerate(REGIONS)}
    grouped = db.sql(f"SELECT region, count(*), sum(amount)::BIGINT FROM {sales} GROUP BY region")
    check(sorted(grouped.fetchall()),
          sorted((region, len(r), sum(map(amount, r))) for region, r in ids.items()), "count and sum of each region")
    check(db.sql(f"SELECT count(*), count(DISTINCT id), sum(amount)::BIGINT FROM {sales}").fetchall(),
          [(ROWS, ROWS, sum(map(amount, range(ROWS))))], "count and sum of all")
    check(db.sql(f"SELECT id, amount FROM {sales} WHERE region = 'x=y' AND id < 1000 ORDER BY id").fetchall(),
          [(i, amount(i)) for i in ids["x=y"] if i < 1000], "rows of one region and few ids")

    empty = db.sql(f"SELECT * FROM read_parquet('{BUCKET}/empty.parquet')")
    check((empty.columns, empty.fetchall()), (["id", "region", "amount"], []), "the file without rows")

    digests = [hashlib.md5(str(i).encode()).hexdigest() for i in range(BIG_ROWS)]
    big = f"read_parquet('{BUCKET}/big.parquet')"
    check(db.sql(f"SELECT count(*), max(digest), count(*) FILTER (digest < '8') FROM {big}").fetchall(),
          [(BIG_ROWS, max(digests), sum(d < "8" for d in digests))], "an aggregate of one column of big.parquet")
    check(db.sql(f"SELECT digest FROM {big} WHERE id = 654321").fetchall(),
          [(digests[654321],)], "one row of big.parquet")


{"write": write, "read": read}[sys.argv[1]](connect(sys.argv[2]))
