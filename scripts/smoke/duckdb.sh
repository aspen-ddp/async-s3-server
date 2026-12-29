#!/usr/bin/env bash
# DuckDB smoke test against the standalone in-memory server: a partitioned Parquet dataset and a file uploaded in
# several parts written with COPY, then read back by another process with globs, filters and single columns (range
# reads). Exits 77 if uv is not installed. DuckDB downloads its httpfs extension in every run.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
clients_need duckdb uv

standalone_mktemp work
clients_start
clients_bucket smoke-duckdb
duckdb() { clients_python "duckdb==2.0.1 boto3" "$REPO_ROOT/scripts/smoke/smoke_duckdb.py" "$1" "$work/duckdb"; }
duckdb write
duckdb read
clients_pass duckdb
