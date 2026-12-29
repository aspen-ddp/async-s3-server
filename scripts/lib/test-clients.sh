#!/usr/bin/env bash
# Self-test of clients.sh: each case runs a small script that sources it, against one in-memory server that outlives
# them all, and checks what the script leaves behind. Prints PASS/FAIL per case; exits 1 if any case failed. Needs uv.
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$here/standalone.sh"
standalone_mktemp tmp
standalone_start --base-domain localhost --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY" || exit 1
failures=0

pass() { echo "PASS $1"; }
fail() { echo "FAIL $1: $2"; failures=$((failures + 1)); }
preamble="set -euo pipefail; source '$here/standalone.sh'; source '$here/clients.sh'; standalone_mktemp work"
# Runs a script that has sourced the library; prints its combined output.
run() { bash -c "$preamble; $1" 2>&1; }
# s3 PYTHON: runs it with a boto3 client `s3`, apart from the library under test.
s3() {
  AWS_ACCESS_KEY_ID=$SMOKE_ACCESS_KEY AWS_SECRET_ACCESS_KEY=$SMOKE_SECRET_KEY AWS_CONFIG_FILE=/dev/null \
    AWS_SHARED_CREDENTIALS_FILE=/dev/null uv run --no-project --quiet --with boto3 python -I -c "
import os, boto3
s3 = boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'], region_name='us-east-1')
$1"
}
buckets() { s3 "print(' '.join(b['Name'] for b in s3.list_buckets()['Buckets']))"; }

case=keys
s3 "s3.create_bucket(Bucket='t-keys')
for k in ('b', 'a/x y'): s3.put_object(Bucket='t-keys', Key=k, Body=b'1')"
out=$(run 'clients_start; clients_keys t-keys; echo --; clients_keys t-keys a/')
if [[ "$out" != $'a/x y\nb\n--\na/x y' ]]; then fail $case "printed: $out"; else pass $case; fi

case=leftover-bucket
s3 "s3.create_bucket(Bucket='t-left')
s3.put_object(Bucket='t-left', Key='old', Body=b'1')
s3.create_multipart_upload(Bucket='t-left', Key='unfinished')"
out=$(run 'clients_start; clients_bucket t-left; echo "keys=[$(clients_keys t-left)]"; clients_pass left'); status=$?
if (( status != 0 )) || [[ "$out" != $'keys=[]\nPASS left' ]]; then fail $case "status $status: $out"
elif [[ " $(buckets) " == *" t-left "* ]]; then fail $case "the bucket is still there"
else pass $case; fi

case=unfinished-upload-fails
upload="uv run --no-project --quiet --with boto3 python -I -c \"
import os, boto3
boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT']).create_multipart_upload(Bucket='t-unfinished', Key='half')\""
out=$(run "clients_start; clients_bucket t-unfinished; $upload; clients_pass unfinished"); status=$?
if (( status == 0 )) || grep -q '^PASS' <<<"$out"; then fail $case "status $status: $out"
elif ! grep -q 'unfinished upload.*half' <<<"$out"; then fail $case "the upload is not named: $out"
elif [[ " $(buckets) " == *" t-unfinished "* ]]; then fail $case "the bucket is still there"
else pass $case; fi

case=removed-on-failure
out=$(run 'clients_start; clients_bucket t-failed; exit 3'); status=$?
if (( status != 3 )); then fail $case "exit status $status, not 3: $out"
elif [[ " $(buckets) " == *" t-failed "* ]]; then fail $case "the bucket is still there"
else pass $case; fi

served='clients_start; clients_bucket t-served; clients_port port
  clients_server web python3 -I -m http.server --bind 127.0.0.1 --directory "$work" "$port"
  clients_wait_http web "http://127.0.0.1:$port/" 10; echo "pid=$(clients_pid web)"'
gone() { # case output: the server whose pid is in the output has ended, and the bucket is gone
  local pid; pid=$(sed -n 's/^pid=//p' <<<"$2")
  if [[ -z "$pid" ]]; then fail "$1" "no server: $2"
  elif kill -0 "$pid" 2>/dev/null; then fail "$1" "the server is still running"; kill "$pid"
  elif [[ " $(buckets) " == *" t-served "* ]]; then fail "$1" "the bucket is still there"
  else pass "$1"; fi
}
gone no-orphan-after-failure "$(run "$served; false")"

# As Ctrl-C does it: to the whole process group, of a script that has not inherited an ignored SIGINT
gone no-orphan-after-interrupt "$(python3 -I - "$preamble; $served; sleep 30" <<'PY'
import os, signal, subprocess, sys, time
p = subprocess.Popen(["bash", "-c", sys.argv[1]], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                     start_new_session=True, preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
for line in p.stdout:
    print(line, end="", flush=True)
    if line.startswith("pid="):
        time.sleep(0.5) # the script is in its sleep by then
        os.killpg(p.pid, signal.SIGINT)
p.wait(timeout=60)
PY
)"

case=log-on-failure
start=$SECONDS
out=$(run 'clients_start; clients_server bad bash -c "echo boom; exit 1"
  clients_wait_http bad http://127.0.0.1:1/ 30'); status=$?
if (( status == 0 )); then fail $case "returned 0"
elif (( SECONDS - start > 5 )); then fail $case "took $((SECONDS - start)) s"
elif ! grep -q boom <<<"$out"; then fail $case "the log is not shown: $out"
else pass $case; fi

case=wait-deadline
start=$SECONDS
out=$(run 'clients_start; clients_port port; clients_server slow sleep 60
  clients_wait_http slow "http://127.0.0.1:$port/" 2 || echo "gave up"'); status=$?
if (( SECONDS - start > 8 )); then fail $case "took $((SECONDS - start)) s"
elif ! grep -q 'gave up' <<<"$out"; then fail $case "status $status: $out"
else pass $case; fi

case=stop
start=$SECONDS
# Many times, as a server may be stopped before its process has become the program
out=$(run 'clients_start; for i in {1..50}; do clients_server one sleep 60; pid=$(clients_pid one); clients_stop one
  if kill -0 $pid 2>/dev/null; then echo running; fi; done; clients_server one sleep 60; echo again')
if [[ "$out" != again ]]; then fail $case "printed: $out"
elif (( SECONDS - start > 25 )); then fail $case "took $((SECONDS - start)) s"
else pass $case; fi

case=skip
out=$(run 'clients_need x bash no-such-program'); status=$?
if (( status != 77 )) || [[ "$out" != "SKIP x: no-such-program not installed" ]]; then fail $case "status $status: $out"
else pass $case; fi

(( failures == 0 )) && echo "PASS clients"
exit $(( failures > 0 ))
