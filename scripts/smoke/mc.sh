#!/usr/bin/env bash
# MinIO Client (mc) smoke test against the standalone in-memory server: make a bucket, mirror a tree (one file large
# enough for multipart) up, list, stat, read back, open a prefix and then the bucket to everyone, close it, remove;
# then, in a versioned bucket, overwrite, delete and undo the delete, and remove every version; and in one with Object
# Lock, a default retention and a legal hold, both of which a removal must respect until they are lifted and bypassed.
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
lists() { # prefix, status: what listing the bucket with that prefix, without a signature, is answered
  local status
  status=$(curl -s -o /dev/null -w '%{http_code}' "$S3_ENDPOINT/smoke-mc?list-type=2&prefix=$1")
  [ "$status" = "$2" ] || fail "unsigned listing of $1: $status, expected $2"
}
if mc anonymous set download smoke/smoke-mc > "$work/refused" 2>&1; then fail "a blocked bucket was made public"; fi
grep -q "BlockPublicPolicy" "$work/refused" || fail "refused for another reason: $(cat "$work/refused")"
gets file1 403
curl -sS --fail -X DELETE --aws-sigv4 "aws:amz:us-east-1:s3" --user "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY" \
  "$S3_ENDPOINT/smoke-mc?publicAccessBlock"
mc anonymous set download smoke/smoke-mc/sub
gets sub/nested 200
gets file1 403
lists sub 200
lists sub/ 403
mc anonymous get smoke/smoke-mc/sub | grep -q '`download`' || fail "anonymous get of the prefix did not report download"
# Closed by itself: closing the bucket would leave what a prefix was given
mc anonymous set private smoke/smoke-mc/sub
gets sub/nested 403
mc anonymous set download smoke/smoke-mc
gets file1 200
mc anonymous get smoke/smoke-mc | grep -q '`download`' || fail "anonymous get did not report download"
mc anonymous set private smoke/smoke-mc
gets sub/nested 403
gets file1 403

mc --quiet rm --recursive --force smoke/smoke-mc
mc --quiet rb smoke/smoke-mc
# A listing that fails ends the script, as it is not read in a condition
buckets=$(mc ls smoke)
[[ $buckets != *smoke-mc* ]] || fail "bucket smoke-mc still listed after rb"

# Versioning
mc --quiet mb smoke/smoke-mc-versions
mc --quiet version enable smoke/smoke-mc-versions
mc --quiet cp "$work/src/file1" smoke/smoke-mc-versions/doc
mc --quiet cp "$work/src/file2" smoke/smoke-mc-versions/doc
listed=$(mc ls --versions smoke/smoke-mc-versions | wc -l)
[ "$listed" -eq 2 ] || fail "listed $listed versions, expected 2"
mc --quiet rm smoke/smoke-mc-versions/doc
left=$(mc ls smoke/smoke-mc-versions)
[ -z "$left" ] || fail "the removed object is still listed: $left"
# Undoes the last operation: the delete marker goes
mc --quiet undo smoke/smoke-mc-versions/doc
mc cat smoke/smoke-mc-versions/doc | cmp - "$work/src/file2"
listed=$(mc ls --versions smoke/smoke-mc-versions | wc -l)
[ "$listed" -eq 2 ] || fail "listed $listed versions after undo, expected 2"
mc --quiet rm --recursive --versions --force smoke/smoke-mc-versions
left=$(mc ls --versions smoke/smoke-mc-versions)
[ -z "$left" ] || fail "left after removing every version: $left"
mc --quiet rb smoke/smoke-mc-versions
buckets=$(mc ls smoke)
[[ $buckets != *smoke-mc* ]] || fail "bucket smoke-mc-versions still listed after rb"

# Object Lock
mc --quiet mb --with-lock smoke/smoke-mc-locked
mc --quiet retention set --default GOVERNANCE 1d smoke/smoke-mc-locked
mc retention info --default smoke/smoke-mc-locked | grep -q GOVERNANCE || fail "the default retention is not shown"
mc --quiet cp "$work/src/file1" smoke/smoke-mc-locked/doc
mc retention info smoke/smoke-mc-locked/doc | grep -q GOVERNANCE || fail "the object did not get the default retention"
mc --quiet legalhold set smoke/smoke-mc-locked/doc
mc legalhold info smoke/smoke-mc-locked/doc | grep -qw ON || fail "the legal hold is not shown"
version=$(mc stat --json smoke/smoke-mc-locked/doc | sed -n 's/.*"versionID": *"\([^"]*\)".*/\1/p')
[ -n "$version" ] || fail "stat gave no version id"
refused() { # why, then further arguments of rm: that the version is not removed
  local why=$1
  shift
  if mc --quiet rm --version-id "$version" "$@" smoke/smoke-mc-locked/doc > "$work/refused" 2>&1; then
    fail "a version $why was removed"
  fi
  grep -qi "object lock" "$work/refused" || fail "refused for another reason: $(cat "$work/refused")"
  mc cat --version-id "$version" smoke/smoke-mc-locked/doc | cmp - "$work/src/file1"
}
refused "on hold and under governance"
refused "on hold" --bypass
mc --quiet legalhold clear smoke/smoke-mc-locked/doc
refused "under governance"
mc --quiet rm --version-id "$version" --bypass smoke/smoke-mc-locked/doc
left=$(mc ls --versions smoke/smoke-mc-locked)
[ -z "$left" ] || fail "left after removing the locked version: $left"
mc --quiet rb smoke/smoke-mc-locked
buckets=$(mc ls smoke)
[[ $buckets != *smoke-mc* ]] || fail "bucket smoke-mc-locked still listed after rb"

echo "PASS mc"
