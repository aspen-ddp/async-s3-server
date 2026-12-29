#!/usr/bin/env bash
# PyArrow smoke test against the standalone in-memory server, through its own S3 filesystem: a partitioned dataset and a
# file uploaded in several parts, read back by another process with filters and at an offset; directories made, files
# moved, both deleted. Exits 77 if uv is not installed.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
clients_need pyarrow uv

standalone_mktemp work
clients_start
clients_bucket smoke-pyarrow
pyarrow() { clients_python "pyarrow==27.0.0 boto3" "$REPO_ROOT/scripts/smoke/smoke_pyarrow.py" "$1"; }
pyarrow write
pyarrow read
pyarrow files
left=$(clients_keys smoke-pyarrow sales)
[[ -z "$left" ]] || { echo "FAIL pyarrow: left by delete_dir: $left" >&2; exit 1; }
clients_pass pyarrow
