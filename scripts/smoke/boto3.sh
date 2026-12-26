#!/usr/bin/env bash
# boto3 smoke test against the standalone in-memory server (see smoke_boto3.py).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

standalone_start --base-domain localhost --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"
export AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY"
# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
uv run --no-project --quiet --with boto3 python -I "$REPO_ROOT/scripts/smoke/smoke_boto3.py"
