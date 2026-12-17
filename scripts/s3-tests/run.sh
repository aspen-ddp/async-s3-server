#!/usr/bin/env bash
# Runs ceph/s3-tests (test_s3.py and test_headers.py) against the standalone in-memory server and compares the result
# with the Phase 1 pass list. Exits 1 if a pass-listed test did not pass; failing tests outside the list are expected.
# Exits 2 if pytest did not complete a run.
#
#   scripts/s3-tests/run.sh                    # the full run (several minutes)
#   scripts/s3-tests/run.sh -k bucket_list     # extra arguments go to pytest
#
# Environment: S3TESTS_DIR (default ../ceph/src/test/rgw/s3-tests), S3TESTS_PASS_LIST (default
# scripts/s3-tests/phase1-pass-list.txt). Needs uv; the first run builds a venv in target/s3-tests-venv.
# Output: target/s3-tests/{junit.xml,pytest.log,s3tests.conf}. The ceph checkout is left untouched.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"

S3TESTS_DIR=${S3TESTS_DIR:-$REPO_ROOT/../ceph/src/test/rgw/s3-tests}
S3TESTS_PASS_LIST=${S3TESTS_PASS_LIST:-$REPO_ROOT/scripts/s3-tests/phase1-pass-list.txt}
[[ -f "$S3TESTS_DIR/s3tests/functional/test_s3.py" ]] || {
  echo "run.sh: no s3-tests checkout at $S3TESTS_DIR (set S3TESTS_DIR)" >&2; exit 2; }
command -v uv >/dev/null || { echo "run.sh: uv is required (https://docs.astral.sh/uv/)" >&2; exit 2; }
S3TESTS_DIR=$(cd "$S3TESTS_DIR" && pwd)

out="$REPO_ROOT/target/s3-tests"
venv="$REPO_ROOT/target/s3-tests-venv"
mkdir -p "$out"

wanted=$(sha256sum "$S3TESTS_DIR/requirements.txt" | cut -d' ' -f1)
if [[ "$(cat "$venv/.requirements.sha256" 2>/dev/null)" != "$wanted" ]]; then
  echo "run.sh: building $venv"
  rm -rf "$venv"
  uv venv --quiet --python 3.12 "$venv"
  uv pip install --quiet --python "$venv/bin/python" -r "$S3TESTS_DIR/requirements.txt" pytest-timeout
  echo "$wanted" > "$venv/.requirements.sha256"
fi

main_key=0555b35654ad1656d804 main_secret='h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q=='
alt_key=NOPQRSTUVWXYZABCDEFG alt_secret=nopqrstuvwxyzabcdefghijklmnabcdefghijklm
tenant_key=HIJKLMNOPQRSTUVWXYZA tenant_secret=opqrstuvwxyzabcdefghijklmnopqrstuvwxyzab
standalone_start --key "$main_key:$main_secret" --key "$alt_key:$alt_secret" --key "$tenant_key:$tenant_secret"

# Owner identity in this server is the access key id, so each user's user_id and display_name is its access key.
cat > "$out/s3tests.conf" <<CONF
[DEFAULT]
host = 127.0.0.1
port = $S3_PORT
is_secure = False
ssl_verify = False

[fixtures]
bucket prefix = s3tests-{random}-
iam name prefix = s3-tests-
iam path prefix = /s3-tests/

[s3 main]
display_name = $main_key
user_id = $main_key
email = tester@ceph.com
api_name = us-east-1
access_key = $main_key
secret_key = $main_secret

[s3 alt]
display_name = $alt_key
user_id = $alt_key
email = john.doe@example.com
access_key = $alt_key
secret_key = $alt_secret

[s3 tenant]
display_name = $tenant_key
user_id = $tenant_key
email = tenanteduser@example.com
tenant = testx
access_key = $tenant_key
secret_key = $tenant_secret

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
(cd "$S3TESTS_DIR" && PYTHONDONTWRITEBYTECODE=1 S3TEST_CONF="$out/s3tests.conf" \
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
python3 -I "$REPO_ROOT/scripts/s3-tests/report.py" --junit "$out/junit.xml" --pass-list "$S3TESTS_PASS_LIST" "${subset[@]}"
