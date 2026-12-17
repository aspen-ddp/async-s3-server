#!/usr/bin/env bash
# rclone smoke test against the standalone in-memory server: copy a tree (one file large enough for multipart) up,
# check it, copy it back, purge. Exits 77 if rclone is not installed.
set -euo pipefail
command -v rclone >/dev/null || { echo "SKIP rclone: rclone not installed"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

export RCLONE_CONFIG=/dev/null
export RCLONE_CONFIG_SMOKE_TYPE=s3 RCLONE_CONFIG_SMOKE_PROVIDER=Other RCLONE_CONFIG_SMOKE_ENDPOINT="$S3_ENDPOINT"
export RCLONE_CONFIG_SMOKE_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" RCLONE_CONFIG_SMOKE_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY"
export RCLONE_CONFIG_SMOKE_REGION=us-east-1

mkdir -p "$work/src/sub"
for n in 1 2 3; do head -c $((n * 1000)) /dev/urandom > "$work/src/file$n"; done
head -c 4096 /dev/urandom > "$work/src/sub/nested"
head -c $((12 * 1024 * 1024)) /dev/urandom > "$work/src/large"

rclone mkdir smoke:smoke-rclone
rclone copy "$work/src" smoke:smoke-rclone --s3-upload-cutoff 5M --s3-chunk-size 5M
rclone check "$work/src" smoke:smoke-rclone
rclone copy smoke:smoke-rclone "$work/back"
diff -r "$work/src" "$work/back"
rclone purge smoke:smoke-rclone
if rclone lsd smoke: | grep -q smoke-rclone; then echo "bucket smoke-rclone still listed after purge" >&2; exit 1; fi

echo "PASS rclone"
