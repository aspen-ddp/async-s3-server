#!/usr/bin/env bash
# Runs ceph/s3-tests (test_s3.py and test_headers.py) against the standalone in-memory server and compares the result
# with the Phase 1, 2 and 3 pass lists. Exits 1 if a pass-listed test did not pass; failing tests outside the lists
# are expected. Exits 2 if pytest did not complete a run.
#
#   scripts/s3-tests/run.sh                    # the full run (several minutes)
#   scripts/s3-tests/run.sh -k bucket_list     # extra arguments go to pytest
#
# With S3_ENDPOINT=http://host:port set, it runs against that server (which must know the keys of
# scripts/lib/keys.sh) instead of starting the standalone one. S3TESTS_EXCEPTIONS=<file> lists pass-listed tests that
# are known gaps of that server ("node-id  # reason" per line); see report.py --exceptions.
#
# Environment: S3TESTS_DIR (default ../ceph/src/test/rgw/s3-tests), S3TESTS_PASS_LIST (one list, in place of
# scripts/s3-tests/phase1-pass-list.txt, phase2-pass-list.txt and phase3-pass-list.txt), S3TESTS_LC_DAY (default 10: how
# many seconds a day of a lifecycle rule lasts, given to the standalone server and to the tests; a server at S3_ENDPOINT
# must have been started with that day). Needs uv; the first run builds a venv in
# target/s3-tests-venv.
# Output: target/s3-tests/{junit.xml,pytest.log,s3tests.conf}. The ceph checkout is left untouched.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

S3TESTS_DIR=${S3TESTS_DIR:-$REPO_ROOT/../ceph/src/test/rgw/s3-tests}
if [[ -n "${S3TESTS_PASS_LIST:-}" ]]; then
  pass_lists=(--pass-list "$S3TESTS_PASS_LIST")
else
  pass_lists=(--pass-list "$REPO_ROOT/scripts/s3-tests/phase1-pass-list.txt"
    --pass-list "$REPO_ROOT/scripts/s3-tests/phase2-pass-list.txt"
    --pass-list "$REPO_ROOT/scripts/s3-tests/phase3-pass-list.txt")
fi
[[ -f "$S3TESTS_DIR/s3tests/functional/test_s3.py" ]] || {
  echo "run.sh: no s3-tests checkout at $S3TESTS_DIR (set S3TESTS_DIR)" >&2; exit 2; }
command -v uv >/dev/null || { echo "run.sh: uv is required (https://docs.astral.sh/uv/)" >&2; exit 2; }
S3TESTS_DIR=$(cd "$S3TESTS_DIR" && pwd)

out="$REPO_ROOT/target/s3-tests"
venv="$REPO_ROOT/target/s3-tests-venv"
mkdir -p "$out"
lc_day=${S3TESTS_LC_DAY:-10}

wanted=$(sha256sum "$S3TESTS_DIR/requirements.txt" | cut -d' ' -f1)
if [[ "$(cat "$venv/.requirements.sha256" 2>/dev/null)" != "$wanted" ]]; then
  echo "run.sh: building $venv"
  rm -rf "$venv"
  uv venv --quiet --python 3.12 "$venv"
  uv pip install --quiet --python "$venv/bin/python" -r "$S3TESTS_DIR/requirements.txt" pytest-timeout
  echo "$wanted" > "$venv/.requirements.sha256"
fi

standalone_start --lifecycle-day "$lc_day" --key "$S3TESTS_MAIN_KEY:$S3TESTS_MAIN_SECRET" \
  --key "$S3TESTS_ALT_KEY:$S3TESTS_ALT_SECRET" --key "$S3TESTS_TENANT_KEY:$S3TESTS_TENANT_SECRET"
host=${S3_ENDPOINT#*://}
host=${host%:*}

# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE

# A user's user_id and display_name are its account's id, which is the server's to choose, so the server is asked:
# ListBuckets answers the caller's own.
account_id() { # access key, secret
  AWS_ACCESS_KEY_ID=$1 AWS_SECRET_ACCESS_KEY=$2 AWS_SESSION_TOKEN= AWS_CONFIG_FILE=/dev/null \
    AWS_SHARED_CREDENTIALS_FILE=/dev/null "$venv/bin/python" -I - "$S3_ENDPOINT" <<'PY' || {
import sys
import boto3
from botocore.config import Config
config = Config(connect_timeout=10, read_timeout=30, retries={"total_max_attempts": 3}, s3={"addressing_style": "path"})
client = boto3.client("s3", endpoint_url=sys.argv[1], region_name="us-east-1", config=config)
print(client.list_buckets()["Owner"]["ID"])
PY
    echo "run.sh: $S3_ENDPOINT did not answer ListBuckets with the account id of access key $1" >&2; return 1; }
}
main_id=$(account_id "$S3TESTS_MAIN_KEY" "$S3TESTS_MAIN_SECRET") || exit 2
alt_id=$(account_id "$S3TESTS_ALT_KEY" "$S3TESTS_ALT_SECRET") || exit 2
tenant_id=$(account_id "$S3TESTS_TENANT_KEY" "$S3TESTS_TENANT_SECRET") || exit 2

cat > "$out/s3tests.conf" <<CONF
[DEFAULT]
host = $host
port = $S3_PORT
is_secure = False
ssl_verify = False

[fixtures]
bucket prefix = s3tests-{random}-
iam name prefix = s3-tests-
iam path prefix = /s3-tests/

[s3 main]
display_name = $main_id
user_id = $main_id
email = tester@ceph.com
api_name = us-east-1
lc_debug_interval = $lc_day
access_key = $S3TESTS_MAIN_KEY
secret_key = $S3TESTS_MAIN_SECRET

[s3 alt]
display_name = $alt_id
user_id = $alt_id
email = john.doe@example.com
access_key = $S3TESTS_ALT_KEY
secret_key = $S3TESTS_ALT_SECRET

[s3 tenant]
display_name = $tenant_id
user_id = $tenant_id
email = tenanteduser@example.com
tenant = testx
access_key = $S3TESTS_TENANT_KEY
secret_key = $S3TESTS_TENANT_SECRET

[iam]
email = s3@example.com
user_id = 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
access_key = ABCDEFGHIJKLMNOPQRST
secret_key = abcdefghijklmnopqrstuvwxyzabcdefghijklmn
display_name = youruseridhere

[iam root]
access_key = AAAAAAAAAAAAAAAAAAaa
secret_key = aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
account_id = RGW11111111111111111
user_id = RGW11111111111111111
email = account1@ceph.com

[iam alt root]
access_key = BBBBBBBBBBBBBBBBBBbb
secret_key = bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
account_id = RGW22222222222222222
user_id = RGW22222222222222222
email = account2@ceph.com
CONF

echo "run.sh: running s3-tests against $S3_ENDPOINT (log: $out/pytest.log)"
rm -f "$out/junit.xml"
status=0
# TZ: a lifecycle header test compares the expiry date, which is in GMT, with its own local time
(cd "$S3TESTS_DIR" && TZ=UTC PYTHONDONTWRITEBYTECODE=1 S3TEST_CONF="$out/s3tests.conf" \
  PYTHONPATH="$REPO_ROOT/scripts/s3-tests" \
  "$venv/bin/pytest" -p no:cacheprovider -p cleanup_shim --timeout=120 -q -rN \
    --junitxml="$out/junit.xml" \
    s3tests/functional/test_s3.py s3tests/functional/test_headers.py "$@") > "$out/pytest.log" 2>&1 || status=$?

# pytest exits 0 (all passed) or 1 (some failed) after a complete run; anything else (interrupted, internal error,
# usage error, nothing collected) means the run itself went wrong, and a JUnit report from it would mislead.
if (( status > 1 )) || [[ ! -s "$out/junit.xml" ]]; then
  echo "run.sh: pytest did not complete a run (exit $status); see $out/pytest.log" >&2
  tail -20 "$out/pytest.log" >&2
  exit 2
fi
# Extra pytest arguments (-k ...) make a partial run: only the pass-listed tests that ran are checked.
subset=()
(( $# > 0 )) && subset=(--subset)
exceptions=()
[[ -n "${S3TESTS_EXCEPTIONS:-}" ]] && exceptions=(--exceptions "$S3TESTS_EXCEPTIONS")
python3 -I "$REPO_ROOT/scripts/s3-tests/report.py" --junit "$out/junit.xml" "${pass_lists[@]}" \
  "${subset[@]}" "${exceptions[@]}"
