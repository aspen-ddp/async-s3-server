"""Spark smoke test, for spark.sh: DIR and one of `write-classic`, `write-magic`, `read` and `overwrite`, each a session
of its own. DIR is for Spark's local files. Reads S3_ENDPOINT, SMOKE_IVY_DIR and the AWS_ variables."""
import json
import os
import sys

import boto3
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql import functions as f

ROWS, TASKS, OVERWRITTEN = 100_000, 8, 10
DAYS = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]
PACKAGE = "org.apache.spark:spark-hadoop-cloud_2.13:4.3.0"
# The connectors of other clouds, which it brings too
EXCLUDED = ["hadoop-azure", "hadoop-azure-datalake", "hadoop-cloud-storage", "hadoop-huaweicloud", "hadoop-gcp"]
# Maven Central alone: Spark looks in ~/.m2 first, and fails on an artifact that has only its pom there
IVY_SETTINGS = """<ivysettings>
  <settings defaultResolver="central"/>
  <resolvers><ibiblio name="central" m2compatible="true" root="https://repo1.maven.org/maven2/"/></resolvers>
</ivysettings>
"""
COMMITTERS = {
    "classic": {
        "spark.hadoop.fs.s3a.committer.name": "file",
        "spark.hadoop.fs.s3a.committer.magic.enabled": "false",
        "spark.sql.sources.commitProtocolClass":
            "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol",
        "spark.sql.parquet.output.committer.class": "org.apache.parquet.hadoop.ParquetOutputCommitter"},
    "magic": {
        "spark.hadoop.fs.s3a.committer.name": "magic",
        "spark.hadoop.fs.s3a.committer.magic.enabled": "true",
        "spark.sql.sources.commitProtocolClass": "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol",
        "spark.sql.parquet.output.committer.class":
            "org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter"}}

work, command = sys.argv[1:]


def check(actual, expected, what):
    if actual != expected:
        sys.exit(f"FAIL spark: {what}: {actual!r}, expected {expected!r}")


def session(committer):
    with open(f"{work}/ivysettings.xml", "w") as out:
        out.write(IVY_SETTINGS)
    settings = {
        "spark.jars.packages": PACKAGE,
        "spark.jars.excludes": ",".join(f"org.apache.hadoop:{name}" for name in EXCLUDED),
        "spark.jars.ivySettings": f"{work}/ivysettings.xml",
        "spark.driver.memory": "2g",
        "spark.ui.enabled": "false",
        "spark.local.dir": f"{work}/local",
        "spark.sql.warehouse.dir": f"{work}/warehouse",
        "spark.hadoop.hadoop.tmp.dir": f"{work}/hadoop",  # s3a keeps there what it is about to upload
        "spark.hadoop.fs.s3a.endpoint": os.environ["S3_ENDPOINT"],
        "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.access.key": os.environ["AWS_ACCESS_KEY_ID"],
        "spark.hadoop.fs.s3a.secret.key": os.environ["AWS_SECRET_ACCESS_KEY"],
        **COMMITTERS[committer]}
    if os.environ.get("SMOKE_IVY_DIR"):
        settings["spark.jars.ivy"] = os.environ["SMOKE_IVY_DIR"]
    builder = SparkSession.builder.master("local[4]").appName("smoke")
    for name, value in settings.items():
        builder = builder.config(name, value)
    try:
        return builder.getOrCreate()
    except PySparkException as e:
        sys.exit(f"FAIL spark: cannot fetch Spark's s3a jars, or start Spark (its output is above): {e}")


def write(committer):
    path = f"s3a://smoke-spark/{committer}"
    rows = session(committer).range(0, ROWS, 1, TASKS).select(
        "id", (f.col("id") * 7 % 1000).alias("amount"),
        f.concat(f.lit("2026-01-0"), (f.col("id") % len(DAYS) + 1).cast("string")).alias("day"))
    rows.write.partitionBy("day").parquet(path)
    # The classic committer leaves an empty marker, those of S3A a report
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])
    marker = s3.get_object(Bucket="smoke-spark", Key=f"{committer}/_SUCCESS")["Body"].read()
    check(json.loads(marker)["committer"] if marker else "classic", committer, "the committer that wrote")


def days(spark, committer):
    """Count and sum of each day."""
    found = spark.read.parquet(f"s3a://smoke-spark/{committer}").groupBy("day").agg(f.count("id"), f.sum("amount"))
    return {str(day): (count, total) for day, count, total in found.collect()}


def written():
    ids = {day: range(n, ROWS, len(DAYS)) for n, day in enumerate(DAYS)}
    return {day: (len(r), sum(i * 7 % 1000 for i in r)) for day, r in ids.items()}


def read():
    spark = session("classic")
    for committer in COMMITTERS:
        check(days(spark, committer), written(), f"count and sum of each day, {committer} committer")


def overwrite():
    spark = session("classic") # the S3A committers are not known to support a dynamic overwrite
    spark.range(OVERWRITTEN).select("id", f.lit(1).cast("long").alias("amount"), f.lit(DAYS[1]).alias("day")) \
        .write.mode("overwrite").option("partitionOverwriteMode", "dynamic").partitionBy("day") \
        .parquet("s3a://smoke-spark/classic")
    check(days(spark, "classic"), {**written(), DAYS[1]: (OVERWRITTEN, OVERWRITTEN)},
          "each day after one was overwritten")


{"write-classic": lambda: write("classic"), "write-magic": lambda: write("magic"), "read": read,
 "overwrite": overwrite}[command]()
