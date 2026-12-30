#!/usr/bin/env bash
# s3fs smoke test against the standalone in-memory server: mount a bucket, write files (one large enough for
# multipart) and a directory through the mount, read them back, unmount; check the objects through S3 and a fresh
# mount, rename, chmod and touch a small and the large file (s3fs does those with CopyObject), rename a
# file with UploadPartCopy (as s3fs does over 512 MiB, here with lower limits), delete through it. Exits 77 if
# s3fs is not installed.
set -euo pipefail
command -v s3fs >/dev/null || { echo "SKIP s3fs: s3fs not installed"; exit 77; }
command -v aws >/dev/null || command -v uvx >/dev/null || { echo "SKIP s3fs: needs aws or uvx to make the bucket"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

if command -v aws >/dev/null; then aws_cmd=(aws); else aws_cmd=(uvx --quiet --from awscli aws); fi
# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
s3() {
  AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" AWS_DEFAULT_REGION=us-east-1 \
    AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null "${aws_cmd[@]}" --endpoint-url "$S3_ENDPOINT" "$@"
}
s3 s3 mb s3://smoke-s3fs >/dev/null

printf '%s:%s\n' "$SMOKE_ACCESS_KEY" "$SMOKE_SECRET_KEY" > "$work/passwd"
chmod 600 "$work/passwd"
mnt="$work/mnt"
mount_bucket() { # more s3fs arguments
  mkdir -p "$mnt"
  s3fs smoke-s3fs "$mnt" -o url="$S3_ENDPOINT" -o use_path_request_style -o endpoint=us-east-1 -o sigv4 \
    -o passwd_file="$work/passwd" -o multipart_size=5 -o stat_cache_expire=1 -o retries=1 -o logfile="$work/s3fs.log" "$@"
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

# Rename copies the object and deletes the old key; chmod and touch copy it onto itself with new metadata. A copy keeps
# the ETag. An unchanged ETag does not show that no data was sent: the same bytes uploaded again in the same parts have
# the same one.
etag_of() { s3 s3api head-object --bucket smoke-s3fs --key "$1" --query ETag --output text; }
file1_etag=$(etag_of file1)
large_etag=$(etag_of large)
mv "$mnt/file1" "$mnt/moved1"
mv "$mnt/large" "$mnt/sub/moved-large"
chmod 600 "$mnt/moved1" "$mnt/sub/moved-large"
touch -m -d '2001-02-03 04:05:06 UTC' "$mnt/moved1" "$mnt/sub/moved-large"
unmount_bucket

[ "$(etag_of moved1)" = "$file1_etag" ] || { echo "ETag of moved1 changed" >&2; exit 1; }
[ "$(etag_of sub/moved-large)" = "$large_etag" ] || { echo "ETag of sub/moved-large changed" >&2; exit 1; }
mount_bucket
[ ! -e "$mnt/file1" ] && [ ! -e "$mnt/large" ] || { echo "renamed files still under their old names" >&2; exit 1; }
cmp "$mnt/moved1" "$work/src/file1"
cmp "$mnt/sub/moved-large" "$work/src/large"
for f in moved1 sub/moved-large; do
  got=$(stat -c '%a %Y' "$mnt/$f")
  [ "$got" = "600 981173106" ] || { echo "$f: mode and mtime '$got', expected '600 981173106'" >&2; exit 1; }
done
unmount_bucket

# A rename with UploadPartCopy: the object, sent in one PUT, has a plain ETag, which a CopyObject would keep.
s3 s3api put-object --bucket smoke-s3fs --key whole --body "$work/src/large" >/dev/null
# In one part: s3fs 1.96 and 1.97 lose the ETags of all but one part of a copy, on any server, and the rename fails
# (s3fs-fuse issue 2989).
mount_bucket -o singlepart_copy_limit=5 -o multipart_copy_size=20
mv "$mnt/whole" "$mnt/moved-whole"
unmount_bucket
[[ "$(etag_of moved-whole)" == *-1\" ]] || { echo "whole was not renamed with UploadPartCopy: $(etag_of moved-whole)" >&2; exit 1; }
mount_bucket
[ ! -e "$mnt/whole" ] || { echo "whole still under its old name" >&2; exit 1; }
cmp "$mnt/moved-whole" "$work/src/large"
rm -r "$mnt/moved-whole" "$mnt/sub" "$mnt/moved1" "$mnt/file2" "$mnt/file3"
left=$(ls -A "$mnt")
[ -z "$left" ] || { echo "mount not empty after rm: $left" >&2; exit 1; }
unmount_bucket
left=$(s3 s3api list-objects-v2 --bucket smoke-s3fs --no-paginate --query KeyCount --output text)
[ "$left" = 0 ] || { echo "KeyCount $left after rm, expected 0" >&2; exit 1; }
s3 s3 rb s3://smoke-s3fs >/dev/null

echo "PASS s3fs"
