#!/usr/bin/env bash
# MinIO Client (mc) smoke test against the standalone in-memory server: make a bucket, mirror a tree (one file large
# enough for multipart) up, list, stat, read back, remove. Exits 77 if mc is not installed.
set -euo pipefail
command -v mc >/dev/null || { echo "SKIP mc: mc not installed"; exit 77; }
mc --version 2>/dev/null | grep -q "^mc version RELEASE" || { echo "SKIP mc: 'mc' is not the MinIO Client"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

export MC_CONFIG_DIR="$work/mc-config"
export MC_HOST_smoke="${S3_ENDPOINT/:\/\//://$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY@}"

mkdir -p "$work/src/sub"
for n in 1 2 3; do head -c $((n * 1000)) /dev/urandom > "$work/src/file$n"; done
head -c 4096 /dev/urandom > "$work/src/sub/nested"
head -c $((70 * 1024 * 1024)) /dev/urandom > "$work/src/large"

mc --quiet mb smoke/smoke-mc
mc --quiet mirror "$work/src" smoke/smoke-mc
listed=$(mc ls --recursive smoke/smoke-mc | wc -l)
[ "$listed" -eq 5 ] || { echo "listed $listed objects, expected 5" >&2; exit 1; }
mc stat smoke/smoke-mc/large | grep -Eq 'ETag *: *[0-9a-f]{32}-[0-9]+' || { echo "large was not a multipart upload" >&2; exit 1; }
mc stat smoke/smoke-mc/sub/nested | grep -q "4.0 KiB" || { echo "stat did not report 4.0 KiB" >&2; exit 1; }
mc --quiet mirror smoke/smoke-mc "$work/back"
diff -r "$work/src" "$work/back"
mc cat smoke/smoke-mc/file2 | cmp - "$work/src/file2"
mc --quiet rm --recursive --force smoke/smoke-mc
mc --quiet rb smoke/smoke-mc
if mc ls smoke | grep -q smoke-mc; then echo "bucket smoke-mc still listed after rb" >&2; exit 1; fi

echo "PASS mc"
