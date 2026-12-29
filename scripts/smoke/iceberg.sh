#!/usr/bin/env bash
# Iceberg smoke test (PyIceberg, with an SQLite catalog on disk) against the standalone in-memory server: append, delete,
# a new column, an old snapshot read by another process, a snapshot expired, the table dropped with its files. One
# writer: the catalog, not S3, would settle a race. Exits 77 if uv is not installed.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
clients_need iceberg uv

standalone_mktemp work
clients_start
clients_bucket smoke-iceberg
iceberg() {
  clients_python "pyiceberg[sql-sqlite,pyarrow]==0.12.0 pyarrow==27.0.0 boto3" \
    "$REPO_ROOT/scripts/smoke/smoke_iceberg.py" "$work" "$1"
}
iceberg write
iceberg read
iceberg drop
clients_pass iceberg
