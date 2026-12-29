#!/usr/bin/env bash
# Delta Lake smoke test (delta-rs) against the standalone in-memory server. The table's log is protected by conditional
# PUTs alone: eight processes append at once, and no commit may be lost. Then rows are deleted, files compacted, an old
# version read and the replaced files vacuumed. Exits 77 if uv is not installed.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
clients_need delta uv

standalone_mktemp work
clients_start
clients_bucket smoke-delta
delta() { # subcommand and its arguments
  clients_python "deltalake==1.7.0 pyarrow==27.0.0 boto3" "$REPO_ROOT/scripts/smoke/smoke_delta.py" "$work" "$@"
}
delta create
writers=()
# A script cut short must not leave them writing to its bucket. The children of these shells are uv, which passes it on
stop_writers() {
  local pid
  for pid in "${writers[@]}"; do pkill -TERM -P "$pid" || true; done
  for pid in "${writers[@]}"; do wait "$pid" 2>/dev/null || true; done
}
standalone_on_exit stop_writers
for writer in {0..7}; do
  delta append "$writer" &
  writers+=($!)
done
failed=0
for pid in "${writers[@]}"; do wait "$pid" || failed=1; done
(( failed == 0 )) || { echo "FAIL delta: a writer failed" >&2; exit 1; }
delta verify
delta maintain
delta final
clients_pass delta
