#!/usr/bin/env bash
# Docker registry smoke test against the standalone in-memory server: a registry with its s3 storage driver is pushed an
# image by skopeo, redirects a blob's download to a presigned URL, and gives the image back. Exits 77 if skopeo, the
# registry (docker-registry, or registry) or uv is not installed.
set -euo pipefail
command -v skopeo >/dev/null || { echo "SKIP registry: skopeo not installed"; exit 77; }
registry=$(command -v docker-registry || command -v registry) \
  || { echo "SKIP registry: docker-registry not installed"; exit 77; }
command -v uv >/dev/null || { echo "SKIP registry: uv not installed"; exit 77; }
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_mktemp work
standalone_start --base-domain localhost --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"
export AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY"
# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
# skopeo remembers where it has put blobs: not in the user's home, and not from one run to the next
export XDG_DATA_HOME="$work/data"

# bucket create|delete: makes the registry's bucket, or empties and removes it
bucket() {
  uv run --no-project --quiet --with boto3 python -I - "$1" <<'PY'
import os
import sys

import boto3

s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], region_name="us-east-1")
name = "smoke-registry"
if sys.argv[1] == "create":
    s3.create_bucket(Bucket=name)
else:
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=name):
        for found in page.get("Contents", []):
            s3.delete_object(Bucket=name, Key=found["Key"])
    for upload in s3.list_multipart_uploads(Bucket=name).get("Uploads", []):
        s3.abort_multipart_upload(Bucket=name, Key=upload["Key"], UploadId=upload["UploadId"])
    s3.delete_bucket(Bucket=name)
PY
}

registry_pid=""
stop_registry() {
  if [[ -n "$registry_pid" ]]; then
    kill "$registry_pid" 2>/dev/null || true
    wait "$registry_pid" 2>/dev/null || true
    registry_pid=""
  fi
}

# On a failure, the registry is stopped first, then the bucket removed: another server's must not keep it
bucket_made=""
passed=""
remove_bucket() {
  if [[ -n "$bucket_made" ]]; then
    bucket delete
    bucket_made=""
  fi
}
show_log() {
  if [[ -z "$passed" && -s "$work/registry.log" ]]; then
    echo "registry.sh: the end of the registry's log:" >&2
    tail -n 40 "$work/registry.log" >&2
  fi
}

bucket create
bucket_made=yes
standalone_on_exit remove_bucket

registry_port=$(python3 -I -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
cat > "$work/registry.yml" <<YAML
version: 0.1
log: {level: warn}
storage:
  s3:
    accesskey: "$SMOKE_ACCESS_KEY"
    secretkey: "$SMOKE_SECRET_KEY"
    region: us-east-1
    regionendpoint: "$S3_ENDPOINT"
    forcepathstyle: true
    bucket: smoke-registry
    secure: false
  delete: {enabled: true}
http: {addr: "127.0.0.1:$registry_port"}
YAML
standalone_on_exit show_log
standalone_on_exit stop_registry
"$registry" serve "$work/registry.yml" > "$work/registry.log" 2>&1 &
registry_pid=$!
deadline=$((SECONDS + 30))
until [[ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$registry_port/v2/")" == 200 ]]; do
  kill -0 "$registry_pid" 2>/dev/null || { echo "the registry exited" >&2; exit 1; }
  (( SECONDS < deadline )) || { echo "the registry does not answer after 30 s" >&2; exit 1; }
  sleep 0.2
done

python3 -I "$REPO_ROOT/scripts/smoke/make_oci_image.py" "$work/image"
image="docker://127.0.0.1:$registry_port/smoke/image:1"
skopeo --insecure-policy copy --quiet --preserve-digests --dest-tls-verify=false "oci:$work/image:smoke" "$image"

# The random layer is by far the largest blob
large=$(ls -S "$work/image/blobs/sha256" | head -n 1)
status=$(curl -sS -o /dev/null -D "$work/headers" -w '%{http_code}' \
  "http://127.0.0.1:$registry_port/v2/smoke/image/blobs/sha256:$large")
[[ "$status" == 307 ]] || { echo "GET of the blob: status $status, expected a redirect (307)" >&2; exit 1; }
location=$(sed -n 's/^location: *//Ip' "$work/headers" | tr -d '\r')
[[ "$location" == "$S3_ENDPOINT/"* && "$location" == *X-Amz-Signature=* ]] \
  || { echo "not redirected to a presigned URL of $S3_ENDPOINT: $location" >&2; exit 1; }
curl -sS --fail-with-body -o "$work/blob" "$location" \
  || { echo "GET of the presigned URL: $(head -c 2000 "$work/blob")" >&2; exit 1; }
fetched=$(sha256sum "$work/blob" | cut -d ' ' -f 1)
[[ "$fetched" == "$large" ]] || { echo "the presigned URL gave $fetched, expected $large" >&2; exit 1; }

skopeo --insecure-policy copy --quiet --preserve-digests --src-tls-verify=false "$image" "oci:$work/back:smoke"
diff -r "$work/image/blobs/sha256" "$work/back/blobs/sha256"

stop_registry
remove_bucket
passed=yes
echo "PASS registry"
