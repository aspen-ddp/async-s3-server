#!/usr/bin/env bash
# AWS CLI smoke test against the standalone in-memory server: bucket create/list/delete, a small and a multipart
# upload, downloads compared byte for byte, head-object, a copy between buckets in parts (UploadPartCopy), which with
# AWS CLI 2 takes the source's tags over.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

if command -v aws >/dev/null; then aws_cmd=(aws); else aws_cmd=(uvx --from awscli aws); fi

standalone_mktemp work
standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"

: > "$work/config"
: > "$work/credentials"
# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
export AWS_CONFIG_FILE="$work/config" AWS_SHARED_CREDENTIALS_FILE="$work/credentials"
export AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" AWS_DEFAULT_REGION=us-east-1
s3() { "${aws_cmd[@]}" --endpoint-url "$S3_ENDPOINT" "$@"; }

head -c 1024 /dev/urandom > "$work/small"
head -c $((20 * 1024 * 1024)) /dev/urandom > "$work/large"

s3 s3 mb s3://smoke-aws
s3 s3 cp --no-progress "$work/small" s3://smoke-aws/small
s3 s3 cp --no-progress "$work/large" s3://smoke-aws/dir/large
listing=$(s3 s3 ls --recursive s3://smoke-aws/)
grep -q ' small$' <<<"$listing" || { echo "small missing from listing: $listing" >&2; exit 1; }
grep -q ' dir/large$' <<<"$listing" || { echo "dir/large missing from listing: $listing" >&2; exit 1; }
s3 s3 cp --no-progress s3://smoke-aws/small "$work/small.back"
s3 s3 cp --no-progress s3://smoke-aws/dir/large "$work/large.back"
cmp "$work/small" "$work/small.back"
cmp "$work/large" "$work/large.back"
length=$(s3 s3api head-object --bucket smoke-aws --key dir/large --query ContentLength --output text)
[[ "$length" == 20971520 ]] || { echo "head-object ContentLength $length" >&2; exit 1; }
# Copied in parts: the source, sent in one PUT, has a plain ETag, which a CopyObject would keep.
s3 s3 mb s3://smoke-aws-copies
s3 s3api put-object --bucket smoke-aws --key whole --body "$work/large" --tagging 'team=smoke' >/dev/null
s3 s3 cp --no-progress s3://smoke-aws/whole s3://smoke-aws-copies/dir/copy
etag=$(s3 s3api head-object --bucket smoke-aws-copies --key dir/copy --query ETag --output text)
[[ "$etag" == *-3\" ]] || { echo "the copy was not made in 3 parts: ETag $etag" >&2; exit 1; }
s3 s3 cp --no-progress s3://smoke-aws-copies/dir/copy "$work/copy.back"
cmp "$work/large" "$work/copy.back"
# Only AWS CLI 2 carries tags over a copy in parts; `uvx --from awscli aws` is version 1
if [[ "$("${aws_cmd[@]}" --version 2>&1)" == aws-cli/1.* ]]; then
  echo "aws-cli.sh: AWS CLI 1 does not copy tags in parts: the copy's tags are not checked" >&2
else
  team=$(s3 s3api get-object-tagging --bucket smoke-aws-copies --key dir/copy \
    --query "TagSet[?Key=='team'].Value" --output text)
  [[ "$team" == smoke ]] || { echo "the copy made in parts has the tag team=$team" >&2; exit 1; }
fi
s3 s3 rm --recursive s3://smoke-aws-copies/
s3 s3 rb s3://smoke-aws-copies
s3 s3 rm --recursive s3://smoke-aws/
s3 s3 rb s3://smoke-aws

echo "PASS aws-cli"
