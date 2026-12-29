#!/usr/bin/env bash
# Spark smoke test, over Hadoop's s3a connector, against the standalone in-memory server: a partitioned Parquet dataset
# written with the classic committer, which renames (CopyObject and deletes), and with the S3A "magic" one, whose commit
# completes multipart uploads; both read back in a new session, and one partition overwritten. Exits 77 if uv or a
# Java 21 or 17 is not installed (SPARK_JAVA_HOME, or /usr/lib/jvm). The first run fetches about 700 MB of jars into
# Ivy's cache (SMOKE_IVY_DIR, or Spark's default, in the home directory).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
clients_need spark uv
if [[ -n "${SPARK_JAVA_HOME:-}" ]]; then JAVA_HOME=$SPARK_JAVA_HOME
else
  JAVA_HOME=""
  for candidate in /usr/lib/jvm/java-21-* /usr/lib/jvm/java-17-*; do
    if [[ -x "$candidate/bin/java" ]]; then JAVA_HOME=$candidate; break; fi
  done
fi
[[ -n "$JAVA_HOME" && -x "$JAVA_HOME/bin/java" ]] || { echo "SKIP spark: no Java 21 or 17 (SPARK_JAVA_HOME)"; exit 77; }

standalone_mktemp work
clients_start
export JAVA_HOME SPARK_LOCAL_IP=127.0.0.1
clients_bucket smoke-spark
show_log() {
  if (( status != 0 )) && [[ -f "$work/spark.log" ]]; then
    echo "spark.sh: the end of Spark's log:" >&2
    tail -n 40 "$work/spark.log" >&2
  fi
}
standalone_on_exit show_log
spark() {
  clients_python "pyspark==4.3.0 boto3" "$REPO_ROOT/scripts/smoke/smoke_spark.py" "$work" "$1" >> "$work/spark.log" 2>&1
}
spark write-classic
spark write-magic
spark read
spark overwrite
keys=$(clients_keys smoke-spark) # apart, or a failed listing would pass for nothing left
left=$(grep -E '_temporary|__magic' <<<"$keys" || true)
[[ -z "$left" ]] || { echo "FAIL spark: temporary objects left: $left" >&2; exit 1; }
clients_pass spark
