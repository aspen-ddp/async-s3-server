# Starts and stops the standalone in-memory S3 server for scripts. Source it from a bash script:
#
#   source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
#   standalone_mktemp work                                         # sets $work
#   standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"   # sets S3_PORT and S3_ENDPOINT
#
# On exit, however the script ends, the server is stopped and every directory from standalone_mktemp is removed.

REPO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
SMOKE_ACCESS_KEY=smoke-access-key
SMOKE_SECRET_KEY='smoke/secret+key='

_standalone_pid=""
_standalone_dirs=()

_standalone_exit() {
  standalone_stop
  local d
  for d in "${_standalone_dirs[@]}"; do rm -rf "$d"; done
}
trap _standalone_exit EXIT

# Makes a temporary directory, removed on exit, and stores its path in the variable named by $1.
standalone_mktemp() {
  local d
  d=$(mktemp -d "${TMPDIR:-/tmp}/s3-smoke.XXXXXX")
  _standalone_dirs+=("$d")
  printf -v "$1" '%s' "$d"
}

# Prints the netty module's runtime classpath, compiling first. Cached in target/standalone.classpath and rebuilt when
# a Scala source or build.sbt is newer than the cache.
standalone_classpath() {
  local cache="$REPO_ROOT/target/standalone.classpath"
  if [[ ! -s "$cache" ]] || [[ -n "$(find "$REPO_ROOT/build.sbt" "$REPO_ROOT/core/src/main" "$REPO_ROOT/netty/src/main" \
      -newer "$cache" \( -name '*.scala' -o -name build.sbt \) -print -quit)" ]]; then
    mkdir -p "$REPO_ROOT/target"
    local out
    out=$(cd "$REPO_ROOT" && sbt -batch -error netty/compile "export netty/Runtime/fullClasspath") || {
      echo "standalone.sh: sbt failed:" >&2; echo "$out" >&2; return 1; }
    tail -n 1 <<<"$out" > "$cache"
  fi
  cat "$cache"
}

# Starts the server on a free port with the given extra flags (at least one --key), waits until it listens, and
# exports S3_PORT and S3_ENDPOINT. Fails, printing the server's output, if it exits or is not listening within 60 s.
standalone_start() {
  local cp log
  cp=$(standalone_classpath) || return 1
  log="$REPO_ROOT/target/standalone-$$.log"
  java -cp "$cp" io.github.aspen_ddp.asyncs3.netty.StandaloneServer --port 0 "$@" > "$log" 2>&1 &
  _standalone_pid=$!
  local deadline=$((SECONDS + 60)) line
  while :; do
    line=$(grep -m1 -E '^listening on 127\.0\.0\.1:[0-9]+$' "$log" || true)
    if [[ -n "$line" ]]; then
      S3_PORT=${line##*:}
      S3_ENDPOINT="http://127.0.0.1:$S3_PORT"
      export S3_PORT S3_ENDPOINT
      return 0
    fi
    if ! kill -0 "$_standalone_pid" 2>/dev/null; then
      wait "$_standalone_pid" 2>/dev/null || true
      _standalone_pid=""
      echo "standalone.sh: the server exited before listening:" >&2
      cat "$log" >&2
      return 1
    fi
    if (( SECONDS >= deadline )); then
      echo "standalone.sh: the server is not listening after 60 s:" >&2
      cat "$log" >&2
      standalone_stop
      return 1
    fi
    sleep 0.2
  done
}

# Stops the server if it is running and waits for it to exit.
standalone_stop() {
  if [[ -n "$_standalone_pid" ]]; then
    kill "$_standalone_pid" 2>/dev/null || true
    wait "$_standalone_pid" 2>/dev/null || true
    _standalone_pid=""
  fi
  rm -f "$REPO_ROOT/target/standalone-$$.log"
}
