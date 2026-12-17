#!/usr/bin/env bash
# s3fs smoke test against the standalone in-memory server: mount a bucket, write files (one large enough for
# multipart) and a directory through the mount, read them back, unmount; check the objects through S3 and a fresh
# mount, delete through it. No rename, chmod or touch: s3fs does those with CopyObject, which is Phase 2. Exits 77 if
# s3fs is not installed.
set -euo pipefail
command -v s3fs >/dev/null || { echo "SKIP s3fs: s3fs not installed"; exit 77; }
command -v aws >/dev/null || command -v uvx >/dev/null || { echo "SKIP s3fs: needs aws or uvx to make the bucket"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

if command -v aws >/dev/null; then aws_cmd=(aws); else aws_cmd=(uvx --quiet --from awscli aws); fi
s3() {
  AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" AWS_DEFAULT_REGION=us-east-1 \
    AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null "${aws_cmd[@]}" --endpoint-url "$S3_ENDPOINT" "$@"
}
s3 s3 mb s3://smoke-s3fs >/dev/null

printf '%s:%s\n' "$SMOKE_ACCESS_KEY" "$SMOKE_SECRET_KEY" > "$work/passwd"
chmod 600 "$work/passwd"
mnt="$work/mnt"
mount_bucket() {
  mkdir -p "$mnt"
  s3fs smoke-s3fs "$mnt" -o url="$S3_ENDPOINT" -o use_path_request_style -o endpoint=us-east-1 -o sigv4 \
    -o passwd_file="$work/passwd" -o multipart_size=5 -o stat_cache_expire=1 -o retries=1 -o logfile="$work/s3fs.log"
  local i
  for i in $(seq 50); do mountpoint -q "$mnt" && return 0; sleep 0.1; done
  echo "s3fs did not mount" >&2; cat "$work/s3fs.log" >&2 || true; return 1
}
unmount_bucket() { mountpoint -q "$mnt" && fusermount -u "$mnt"; }
standalone_on_exit 'unmount_bucket 2>/dev/null; mountpoint -q "$mnt" && fusermount -uz "$mnt"'

mkdir -p "$work/src/sub"
for n in 1 2 3; do head -c $((n * 1000)) /dev/urandom > "$work/src/file$n"; done
head -c 4096 /dev/urandom > "$work/src/sub/nested"
head -c $((12 * 1024 * 1024)) /dev/urandom > "$work/src/large"

mount_bucket
cp -r "$work/src/." "$mnt/"
diff -r "$work/src" "$mnt"
unmount_bucket

# The objects as stored, and the multipart ETag of the large one, seen through S3.
keys=$(s3 s3api list-objects-v2 --bucket smoke-s3fs --query 'Contents[].Key' --output text | tr '\t' '\n' | sort)
expected=$(printf '%s\n' file1 file2 file3 large sub/ sub/nested)
[ "$keys" = "$expected" ] || { echo "keys after the first mount:" >&2; echo "$keys" >&2; exit 1; }
s3 s3api head-object --bucket smoke-s3fs --key large --query ETag --output text | grep -Eq -- '-[0-9]+"$' ||
  { echo "large was not a multipart upload" >&2; exit 1; }

mount_bucket
cmp "$mnt/large" "$work/src/large"
cmp "$mnt/sub/nested" "$work/src/sub/nested"
rm -r "$mnt/sub" "$mnt/file1" "$mnt/file2" "$mnt/file3" "$mnt/large"
[ -z "$(ls -A "$mnt")" ] || { echo "mount not empty after rm: $(ls -A "$mnt")" >&2; exit 1; }
unmount_bucket
left=$(s3 s3api list-objects-v2 --bucket smoke-s3fs --no-paginate --query KeyCount --output text)
[ "$left" = 0 ] || { echo "KeyCount $left after rm, expected 0" >&2; exit 1; }
s3 s3 rb s3://smoke-s3fs >/dev/null

echo "PASS s3fs"
