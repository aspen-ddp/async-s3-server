#!/usr/bin/env bash
# restic smoke test against the standalone in-memory server: init a repository, back up a tree, check every pack,
# restore and compare. Exits 77 if restic is not installed.
set -euo pipefail
command -v restic >/dev/null || { echo "SKIP restic: restic not installed"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

export RESTIC_REPOSITORY="s3:$S3_ENDPOINT/smoke-restic" RESTIC_PASSWORD=smoke RESTIC_CACHE_DIR="$work/cache"
export AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" AWS_DEFAULT_REGION=us-east-1

mkdir -p "$work/src/sub"
for n in 1 2 3; do head -c $((n * 1000)) /dev/urandom > "$work/src/file$n"; done
head -c 4096 /dev/urandom > "$work/src/sub/nested"
head -c $((12 * 1024 * 1024)) /dev/urandom > "$work/src/large"

restic init
(cd "$work" && restic backup src)
snapshots=$(restic snapshots --json)
count=$(grep -o '"short_id"' <<<"$snapshots" | wc -l)
[[ "$count" == 1 ]] || { echo "expected one snapshot, got: $snapshots" >&2; exit 1; }
restic check --read-data
restic restore latest --target "$work/out"
diff -r "$work/src" "$work/out/src"

echo "PASS restic"
