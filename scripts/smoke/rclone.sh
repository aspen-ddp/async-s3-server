#!/usr/bin/env bash
# rclone smoke test against the standalone in-memory server: copy a tree (one file large enough for multipart) up,
# check it, copy it back, copy it to another bucket and set modification times on the server (both CopyObject), purge.
# Exits 77 if rclone is not installed.
set -euo pipefail
command -v rclone >/dev/null || { echo "SKIP rclone: rclone not installed"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

# Times are given and listed in it
export TZ=UTC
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

# Between buckets of one remote rclone copies on the server
rclone mkdir smoke:smoke-rclone-copy
rclone copy -v smoke:smoke-rclone smoke:smoke-rclone-copy 2> "$work/copy.log"
copied=$(grep -c "Copied (server-side copy)" "$work/copy.log" || true)
if [[ $copied != 5 ]]; then echo "$copied of 5 files copied on the server" >&2; cat "$work/copy.log" >&2; exit 1; fi
rclone check smoke:smoke-rclone smoke:smoke-rclone-copy
rclone check --download "$work/src" smoke:smoke-rclone-copy

# Setting a modification time copies the object onto itself with new metadata
for f in file1 large; do
  rclone touch --no-create --timestamp 2001-02-03T04:05:06 "smoke:smoke-rclone-copy/$f"
  listed=$(rclone lsf --format t "smoke:smoke-rclone-copy/$f")
  if [[ $listed != "2001-02-03 04:05:06" ]]; then echo "$f has the time $listed after touch" >&2; exit 1; fi
done
rclone check --download "$work/src" smoke:smoke-rclone-copy

rclone purge smoke:smoke-rclone-copy
rclone purge smoke:smoke-rclone
if rclone lsd smoke: | grep -q smoke-rclone; then echo "bucket smoke-rclone still listed after purge" >&2; exit 1; fi

echo "PASS rclone"
