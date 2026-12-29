#!/usr/bin/env bash
# Loki smoke test against the standalone in-memory server: lines pushed and flushed to S3, read back by a Loki that
# starts with an empty disk, then compacted, and those older than the retention deleted. Loki sweeps deleted chunks once
# a minute, so this takes over one and a half. Exits 77 if loki or uv is not installed. Written against Loki 3.7.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
clients_need loki loki uv curl
loki --version 2>&1 | head -n 1

standalone_mktemp work
clients_start
clients_bucket smoke-loki
clients_port http_port
clients_port grpc_port
loki_url="http://127.0.0.1:$http_port"

loki_start() { # whether to delete what is older than a day
  cat > "$work/loki.yaml" <<YAML
auth_enabled: false
analytics: {reporting_enabled: false}
server:
  http_listen_address: 127.0.0.1
  http_listen_port: $http_port
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: $grpc_port
  log_level: warn
common:
  path_prefix: $work/loki
  replication_factor: 1
  instance_addr: 127.0.0.1
  ring: {instance_addr: 127.0.0.1, kvstore: {store: inmemory}}
  storage:
    s3:
      endpoint: ${S3_ENDPOINT#http://}
      bucketnames: smoke-loki
      region: us-east-1
      access_key_id: "$SMOKE_ACCESS_KEY"
      secret_access_key: "$SMOKE_SECRET_KEY"
      s3forcepathstyle: true
      insecure: true
ingester: {lifecycler: {min_ready_duration: 0s, final_sleep: 0s}}
schema_config:
  configs:
    - {from: 2024-01-01, store: tsdb, object_store: s3, schema: v13, index: {prefix: index_, period: 24h}}
limits_config: {reject_old_samples: false, retention_period: 24h}
compactor:
  working_directory: $work/loki/compactor
  compaction_interval: 5s
  retention_enabled: $1
  apply_retention_interval: 5s
  retention_delete_delay: 1s
  delete_request_store: s3
YAML
  clients_server loki loki -config.file="$work/loki.yaml"
  clients_wait_http loki "$loki_url/ready" 60
}
# Stops Loki, which uploads its index as it ends, and removes all that it has on disk
loki_stop() { clients_stop loki; rm -rf "$work/loki"; }
lines() { python3 -I "$REPO_ROOT/scripts/smoke/smoke_loki.py" "$loki_url" "$now" "$@"; } # push|expect|none STREAMS
chunks() { clients_keys smoke-loki fake/; }
wait_chunks() { # how many there must be, at least
  local deadline=$((SECONDS + 30))
  until (( $(chunks | wc -l) >= $1 )); do
    (( SECONDS < deadline )) || { echo "FAIL loki: fewer than $1 chunks in S3 30 s after a flush" >&2; exit 1; }
    sleep 0.5
  done
}

now=$(date +%s)
loki_start false
lines push recent
curl -sS --fail -X POST "$loki_url/flush"
wait_chunks 5
chunks > "$work/recent"
lines push old
curl -sS --fail -X POST "$loki_url/flush"
wait_chunks $(($(wc -l < "$work/recent") + 1))
chunks | LC_ALL=C comm -13 <(LC_ALL=C sort "$work/recent") <(LC_ALL=C sort) > "$work/old"
loki_stop

loki_start false
lines expect recent
lines expect old
loki_stop

loki_start true
deadline=$((SECONDS + 150))
while chunks | grep -qxFf "$work/old"; do
  (( SECONDS < deadline )) || { echo "FAIL loki: chunks past their retention are still there after 150 s" >&2; exit 1; }
  sleep 2
done
today="index/index_$((now / 86400))/"
index=$(clients_keys smoke-loki "$today")
grep -q -- '-compactor-' <<<"$index" || { echo "FAIL loki: the index was not compacted: $index" >&2; exit 1; }
[[ "$(chunks)" == "$(< "$work/recent")" ]] || { echo "FAIL loki: the recent chunks are not as they were" >&2; exit 1; }
lines expect recent
lines none old
clients_pass loki
