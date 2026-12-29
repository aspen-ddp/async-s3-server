#!/usr/bin/env bash
# Thanos smoke test against the standalone in-memory server: a Prometheus whose sidecar uploads a block, twelve
# blocks of a day in the past uploaded beside it, all queried through a store gateway that starts with an empty disk;
# then the old ones compacted, queried again, and removed by retention. Exits 77 if thanos, prometheus, promtool or uv
# is not installed. Written against Thanos 0.42 and Prometheus 3.17.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
clients_need thanos thanos prometheus promtool uv curl
thanos --version 2>&1 | head -n 1
prometheus --version 2>&1 | head -n 1

standalone_mktemp work
clients_start
clients_bucket smoke-thanos
cat > "$work/s3.yaml" <<YAML
type: S3
config:
  bucket: smoke-thanos
  endpoint: ${S3_ENDPOINT#http://}
  region: us-east-1
  access_key: "$SMOKE_ACCESS_KEY"
  secret_key: "$SMOKE_SECRET_KEY"
  insecure: true
  bucket_lookup_type: path
YAML
for name in prom_port side_http side_grpc store_http store_grpc query_http query_grpc compact_http; do
  clients_port "$name"
done
helper() { clients_python boto3 "$REPO_ROOT/scripts/smoke/smoke_thanos.py" "$@"; }

# Blocks of 10 s, not two hours, so that one is soon complete
mkdir "$work/prometheus"
cat > "$work/prometheus.yaml" <<YAML
global: {scrape_interval: 1s, external_labels: {smoke: new}}
scrape_configs:
  - {job_name: self, static_configs: [{targets: ["127.0.0.1:$prom_port"]}]}
YAML
clients_server prometheus prometheus --config.file="$work/prometheus.yaml" --storage.tsdb.path="$work/prometheus" \
  --web.listen-address="127.0.0.1:$prom_port" \
  --storage.tsdb.min-block-duration=10s --storage.tsdb.max-block-duration=10s
clients_wait_http prometheus "http://127.0.0.1:$prom_port/-/ready" 30
clients_server sidecar thanos sidecar --tsdb.path="$work/prometheus" --prometheus.url="http://127.0.0.1:$prom_port" \
  --objstore.config-file="$work/s3.yaml" --http-address="127.0.0.1:$side_http" --grpc-address="127.0.0.1:$side_grpc"

helper samples "$work/start" > "$work/samples"
promtool tsdb create-blocks-from openmetrics --quiet "$work/samples" "$work/old"

deadline=$((SECONDS + 90))
until [[ -n "$(helper blocks new)" ]]; do
  (( SECONDS < deadline )) || { echo "FAIL thanos: the sidecar uploaded no block within 90 s" >&2; exit 1; }
  sleep 1
done
helper note "http://127.0.0.1:$prom_port" "$work/noted" # a sample of that block, as Prometheus has it
clients_stop sidecar
clients_stop prometheus

thanos tools bucket upload-blocks --objstore.config-file="$work/s3.yaml" --path="$work/old" --label='smoke="old"' \
  > "$work/upload.log" 2>&1 || { cat "$work/upload.log" >&2; exit 1; }
helper blocks old > "$work/uploaded"
[[ "$(wc -l < "$work/uploaded")" == 12 ]] \
  || { echo "FAIL thanos: not 12 blocks:" >&2; cat "$work/uploaded" >&2; exit 1; }

ask() { # what to expect: the samples of the past day, the noted one or none
  local which
  rm -rf "$work/store"
  clients_server store thanos store --data-dir="$work/store" --objstore.config-file="$work/s3.yaml" \
    --http-address="127.0.0.1:$store_http" --grpc-address="127.0.0.1:$store_grpc" \
    --consistency-delay=0s --ignore-deletion-marks-delay=0s
  clients_wait_http store "http://127.0.0.1:$store_http/-/ready" 60
  clients_server query thanos query --endpoint="127.0.0.1:$store_grpc" --http-address="127.0.0.1:$query_http" \
    --grpc-address="127.0.0.1:$query_grpc"
  clients_wait_http query "http://127.0.0.1:$query_http/-/ready" 60
  for which in "$@"; do helper expect "http://127.0.0.1:$query_http" "$which" "$work/start" "$work/noted"; done
  clients_stop query
  clients_stop store
}
compact() { # more arguments of thanos compact. --foreground: or Ctrl-C would not reach it
  rm -rf "$work/compact"
  timeout --foreground 120 thanos compact --data-dir="$work/compact" --objstore.config-file="$work/s3.yaml" \
    --http-address="127.0.0.1:$compact_http" --consistency-delay=0s --delete-delay=0s --downsampling.disable "$@" \
    > "$work/compact.log" 2>&1 || { echo "FAIL thanos: compact:" >&2; tail -n 40 "$work/compact.log" >&2; exit 1; }
}

ask samples noted
compact
helper blocks old > "$work/compacted"
gone=$(head -n 8 "$work/uploaded" | cut -d ' ' -f 1)
if grep -qF "$gone" "$work/compacted" || [[ "$(grep -c ' level=2$' "$work/compacted")" != 2 ]]; then
  echo "FAIL thanos: the first 8 blocks are not compacted into 2 of level 2:" >&2
  cat "$work/compacted" >&2
  exit 1
fi
ask samples noted
compact --retention.resolution-raw=1d # marks the blocks
compact --retention.resolution-raw=1d # deletes those marked
left=$(helper blocks old)
[[ -z "$left" ]] || { echo "FAIL thanos: blocks past their retention are left: $left" >&2; exit 1; }
ask none noted
clients_pass thanos
