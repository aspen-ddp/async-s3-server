#!/usr/bin/env bash
# Self-test of standalone.sh: each case runs a small script that sources the library, and checks what it leaves
# behind. Prints PASS/FAIL per case; exits 1 if any case failed.
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../.." && pwd)
lib="$here/standalone.sh"
failures=0

pass() { echo "PASS $1"; }
fail() { echo "FAIL $1: $2"; failures=$((failures + 1)); }
jvms() { pgrep -f 'io.github.aspen_ddp.asyncs3.netty.StandaloneServer' || true; }
# Runs a bash snippet that has sourced the library; prints its combined output.
run() { bash -c "source '$lib'; $1" 2>&1; }

# Prime the classpath cache so that timings below measure the launcher, not sbt.
run 'standalone_classpath >/dev/null' >/dev/null

case=fail-fast
start=$SECONDS
out=$(run 'standalone_start --port notanumber'); status=$?
if (( status == 0 )); then fail $case "returned 0"
elif (( SECONDS - start > 10 )); then fail $case "took $((SECONDS - start)) s"
elif ! grep -q 'needs a number' <<<"$out"; then fail $case "no server error in: $out"
else pass $case; fi

case=no-orphan-after-failure
run 'standalone_start --key a:b >/dev/null; false' >/dev/null
if [[ -n "$(jvms)" ]]; then fail $case "a server is still running"; else pass $case; fi

# The failures above keep their server logs, by design.
rm -f "$repo"/target/standalone-*.log

case=log-kept-on-failure
out=$(run 'standalone_start --key a:b; exit 3'); status=$?
logs=("$repo"/target/standalone-*.log)
if (( status != 3 )); then fail $case "exit status $status, not 3"
elif [[ ! -s "${logs[0]}" ]]; then fail $case "no server log kept"
elif ! grep -qF "${logs[0]}" <<<"$out"; then fail $case "log path not printed: $out"
else pass $case; fi
rm -f "$repo"/target/standalone-*.log

case=log-removed-on-success
run 'standalone_start --key a:b' >/dev/null
logs=$(find "$repo/target" -maxdepth 1 -name 'standalone-*.log')
if [[ -n "$logs" ]]; then fail $case "left $logs"; else pass $case; fi

case=other-host
start=$SECONDS
out=$(run 'standalone_start --host localhost --key a:b && echo "endpoint=$S3_ENDPOINT"'); status=$?
if (( status != 0 )); then fail $case "failed: $out"
elif (( SECONDS - start > 10 )); then fail $case "took $((SECONDS - start)) s"
elif ! grep -qE '^endpoint=http://localhost:[0-9]+$' <<<"$out"; then fail $case "endpoint: $out"
else pass $case; fi

case=second-start-refused
out=$(run 'standalone_start --key a:b >/dev/null || exit 9; standalone_start --key a:b; echo "second=$?"')
if ! grep -q '^second=1$' <<<"$out"; then fail $case "second start did not return 1: $out"
elif [[ -n "$(jvms)" ]]; then fail $case "a server is still running"
else pass $case; fi

case=exit-hooks-run-first-in-reverse
out=$(run 'standalone_mktemp d; standalone_start --key a:b >/dev/null || exit 9
  standalone_on_exit "echo first; [[ -d \$d ]] && echo dir-there"
  standalone_on_exit "echo second; kill -0 \$_standalone_pid && echo server-up"
  exit 4'); status=$?
expected=$'second\nserver-up\nfirst\ndir-there'
if (( status != 4 )); then fail $case "exit status $status, not 4"
elif ! grep -qzF "$expected" <<<"$out"; then fail $case "hooks did not run in reverse before cleanup: $out"
elif [[ -n "$(jvms)" ]]; then fail $case "a server is still running"
else pass $case; fi
rm -f "$repo"/target/standalone-*.log

case=external-endpoint-starts-nothing
before=$(jvms)
out=$(S3_ENDPOINT=http://127.0.0.1:1 run 'standalone_start --key a:b && echo "port=$S3_PORT endpoint=$S3_ENDPOINT"')
status=$?
if (( status != 0 )); then fail $case "failed: $out"
elif ! grep -q '^port=1 endpoint=http://127.0.0.1:1$' <<<"$out"; then fail $case "port/endpoint: $out"
elif [[ "$(jvms)" != "$before" ]]; then fail $case "a server was started"
else pass $case; fi

case=external-endpoint-scheme-and-slash
out=$(S3_ENDPOINT=https://127.0.0.1:1 run 'standalone_start --key a:b'); status=$?
if (( status == 0 )) || ! grep -q 'must be http://host:port' <<<"$out"; then fail $case "https accepted: $out"
else
  out=$(S3_ENDPOINT=http://127.0.0.1:7/ run 'standalone_start --key a:b && echo "port=$S3_PORT endpoint=$S3_ENDPOINT"')
  if grep -q '^port=7 endpoint=http://127.0.0.1:7$' <<<"$out"; then pass $case
  else fail $case "trailing slash: $out"; fi
fi

case=cache-rebuilt-when-a-class-dir-is-missing
cache="$repo/target/standalone.classpath"
saved=$(cat "$cache")
printf '%s:/nonexistent/classes\n' "$saved" > "$cache"
cp=$(run 'standalone_classpath')
if grep -q /nonexistent <<<"$cp"; then fail $case "stale classpath kept"; else pass $case; fi

case=cache-rebuilt-when-project-changes
before=$(stat -c %Y "$cache")
sleep 1
touch "$repo/project/build.properties"
run 'standalone_classpath >/dev/null' >/dev/null
after=$(stat -c %Y "$cache")
if (( after <= before )); then fail $case "cache not rebuilt"; else pass $case; fi

(( failures == 0 ))
