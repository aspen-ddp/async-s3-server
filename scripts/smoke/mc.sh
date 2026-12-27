#!/usr/bin/env bash
# MinIO Client (mc) smoke test against the standalone in-memory server: make a bucket, mirror a tree (one file large
# enough for multipart) up, list, stat, read back, open a prefix and then the bucket to everyone, close it, remove.
# Exits 77 if mc is not installed.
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

# Public reads: refused while the bucket's public access block is on, which mc cannot lift
fail() { echo "$1" >&2; exit 1; }
gets() { # key, status: what a GET without a signature is answered
  local status
  status=$(curl -s -o "$work/got" -w '%{http_code}' "$S3_ENDPOINT/smoke-mc/$1")
  [ "$status" = "$2" ] || fail "unsigned GET of $1: $status, expected $2"
  [ "$status" != 200 ] || cmp "$work/got" "$work/src/$1"
}
if mc anonymous set download smoke/smoke-mc > "$work/refused" 2>&1; then fail "a blocked bucket was made public"; fi
grep -q "BlockPublicPolicy" "$work/refused" || fail "refused for another reason: $(cat "$work/refused")"
gets file1 403
curl -sS --fail -X DELETE --aws-sigv4 "aws:amz:us-east-1:s3" --user "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY" \
  "$S3_ENDPOINT/smoke-mc?publicAccessBlock"
# For a prefix, mc asks to list it with a StringEquals condition, which the server does not take (NotImplemented): the
# prefix is opened by a policy of our own instead
if mc anonymous set download smoke/smoke-mc/sub > "$work/refused" 2>&1; then
  fail "mc's policy for a prefix is taken now: use it here, in place of set-json"
fi
grep -q "the condition StringEquals" "$work/refused" || fail "refused for another reason: $(cat "$work/refused")"
gets sub/nested 403
cat > "$work/sub.json" <<'JSON'
{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"AWS": ["*"]}, "Action": ["s3:GetObject"],
  "Resource": ["arn:aws:s3:::smoke-mc/sub/*"]}]}
JSON
mc anonymous set-json "$work/sub.json" smoke/smoke-mc
gets sub/nested 200
gets file1 403
# Closed by itself: closing the bucket would leave what a prefix was given
mc anonymous set private smoke/smoke-mc/sub/
gets sub/nested 403
mc anonymous set download smoke/smoke-mc
gets file1 200
mc anonymous get smoke/smoke-mc | grep -q '`download`' || fail "anonymous get did not report download"
mc anonymous set private smoke/smoke-mc
gets sub/nested 403
gets file1 403

mc --quiet rm --recursive --force smoke/smoke-mc
mc --quiet rb smoke/smoke-mc
if mc ls smoke | grep -q smoke-mc; then echo "bucket smoke-mc still listed after rb" >&2; exit 1; fi

echo "PASS mc"
