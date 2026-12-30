#!/usr/bin/env bash
# Mountpoint for Amazon S3 smoke test against the standalone in-memory server: mount a bucket, write files (each a
# multipart upload with CRC32C part checksums, one of several parts) and a directory through the mount, read them back,
# overwrite one, delete through a fresh mount. Files only, by Mountpoint's rules: no rename, no chmod (so no `cp -r`,
# which sets a directory's mode), and a directory is there while it holds an object. Exits 77 if mount-s3 is not
# installed.
set -euo pipefail
command -v mount-s3 >/dev/null || { echo "SKIP mountpoint-s3: mount-s3 not installed"; exit 77; }
command -v aws >/dev/null || command -v uvx >/dev/null || {
  echo "SKIP mountpoint-s3: needs aws or uvx to make the bucket"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

export AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" AWS_DEFAULT_REGION=us-east-1
# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
if command -v aws >/dev/null; then aws_cmd=(aws); else aws_cmd=(uvx --quiet --from awscli aws); fi
s3() { "${aws_cmd[@]}" --endpoint-url "$S3_ENDPOINT" "$@"; }
s3 s3 mb s3://smoke-mountpoint >/dev/null

mnt="$work/mnt"
mount_bucket() {
  mkdir -p "$mnt"
  mount-s3 smoke-mountpoint "$mnt" --endpoint-url "$S3_ENDPOINT" --region us-east-1 --force-path-style \
    --allow-delete --allow-overwrite --write-part-size 5242880 --log-directory "$work/logs" >/dev/null
}
unmount_bucket() { mountpoint -q "$mnt" && fusermount -u "$mnt"; }
standalone_on_exit 'unmount_bucket 2>/dev/null; mountpoint -q "$mnt" && fusermount -uz "$mnt"'

mkdir -p "$work/src/sub"
for n in 1 2 3; do head -c $((n * 1000)) /dev/urandom > "$work/src/file$n"; done
head -c 4096 /dev/urandom > "$work/src/sub/nested"
head -c $((12 * 1024 * 1024)) /dev/urandom > "$work/src/large"

mount_bucket
mkdir "$mnt/sub"
for f in file1 file2 file3 large sub/nested; do cp "$work/src/$f" "$mnt/$f"; done
diff -r "$work/src" "$mnt"
head -c 777 /dev/urandom > "$work/src/file2"
cp "$work/src/file2" "$mnt/file2"
unmount_bucket

keys=$(s3 s3api list-objects-v2 --bucket smoke-mountpoint --query 'Contents[].Key' --output text | tr '\t' '\n' | sort)
expected=$(printf '%s\n' file1 file2 file3 large sub/nested)
[ "$keys" = "$expected" ] || { echo "keys after the first mount:" >&2; echo "$keys" >&2; exit 1; }
s3 s3api head-object --bucket smoke-mountpoint --key large --query ETag --output text | grep -Eq -- '-3"$' ||
  { echo "large was not a 3-part upload" >&2; exit 1; }
s3 s3api head-object --bucket smoke-mountpoint --key large --checksum-mode ENABLED --query ChecksumCRC32C \
  --output text | grep -Eq -- '^[A-Za-z0-9+/]{6}==-3$' || { echo "large has no composite CRC32C checksum" >&2; exit 1; }

mount_bucket
diff -r "$work/src" "$mnt"
rm "$mnt/sub/nested" "$mnt/file1" "$mnt/file2" "$mnt/file3" "$mnt/large"
left=$(ls -A "$mnt")
[ -z "$left" ] || { echo "mount not empty after rm: $left" >&2; exit 1; }
unmount_bucket
left=$(s3 s3api list-objects-v2 --bucket smoke-mountpoint --no-paginate --query KeyCount --output text)
[ "$left" = 0 ] || { echo "KeyCount $left after rm, expected 0" >&2; exit 1; }
s3 s3 rb s3://smoke-mountpoint >/dev/null

echo "PASS mountpoint-s3"
