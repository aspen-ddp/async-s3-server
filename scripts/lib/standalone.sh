# Starts and stops the standalone in-memory S3 server for scripts. Source it from a bash script:
#
#   source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
#   standalone_mktemp work                                         # sets $work
#   standalone_start --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"   # sets S3_PORT and S3_ENDPOINT
#
# With S3_ENDPOINT set (http://host:port) in the environment, standalone_start starts nothing: it sets S3_PORT from the
# endpoint and the script runs against that server, which must know the keys of keys.sh. Nothing is stopped on exit.
#
# On exit, however the script ends, the server is stopped and every directory from standalone_mktemp is removed. The
# server's output is kept (and its path printed) when the script exits with a non-zero status. A script that sources
# this library must not set its own EXIT trap, which would replace this one: it registers its own cleanup (an unmount,
# say) with standalone_on_exit.

REPO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
source "$(dirname "${BASH_SOURCE[0]}")/keys.sh"

_standalone_pid=""
_standalone_log=""
_standalone_dirs=()
_standalone_hooks=()

_standalone_exit() {
  local status=$? i
  for (( i = ${#_standalone_hooks[@]} - 1; i >= 0; i-- )); do eval "${_standalone_hooks[i]}" || true; done
  standalone_stop
  if [[ -n "$_standalone_log" && -f "$_standalone_log" ]]; then
    if (( status != 0 )); then echo "standalone.sh: server log kept at $_standalone_log" >&2
    else rm -f "$_standalone_log"; fi
  fi
  local d
  for d in "${_standalone_dirs[@]}"; do rm -rf "$d"; done
}
trap _standalone_exit EXIT

# Registers a command to run on exit, before the server stops and the temporary directories go; the last registered
# runs first. A failing command does not stop the others.
standalone_on_exit() {
  _standalone_hooks+=("$1")
}

# Makes a temporary directory, removed on exit, and stores its path in the variable named by $1.
standalone_mktemp() {
  local d
  d=$(mktemp -d "${TMPDIR:-/tmp}/s3-smoke.XXXXXX")
  _standalone_dirs+=("$d")
  printf -v "$1" '%s' "$d"
}

# Prints the netty module's runtime classpath, compiling first. Cached in target/standalone.classpath; rebuilt when a
# source or build file (build.sbt, project/) is newer than the cache, or when an entry of the cached classpath is gone
# (after `sbt clean`).
standalone_classpath() {
  local cache="$REPO_ROOT/target/standalone.classpath"
  if ! _standalone_cache_fresh "$cache"; then
    mkdir -p "$REPO_ROOT/target"
    local out tmp
    out=$(cd "$REPO_ROOT" && sbt -batch -error netty/compile "export netty/Runtime/fullClasspath") || {
      echo "standalone.sh: sbt failed:" >&2; echo "$out" >&2; return 1; }
    # Written whole and renamed, so that a concurrent run never reads half a classpath.
    tmp=$(mktemp "$cache.XXXXXX")
    tail -n 1 <<<"$out" > "$tmp"
    mv -f "$tmp" "$cache"
  fi
  cat "$cache"
}

_standalone_cache_fresh() {
  local cache=$1 entry
  [[ -s "$cache" ]] || return 1
  [[ -z "$(find "$REPO_ROOT/build.sbt" "$REPO_ROOT/project" "$REPO_ROOT/core/src/main" "$REPO_ROOT/netty/src/main" \
      -path "$REPO_ROOT/project/target" -prune -o -path "$REPO_ROOT/project/project" -prune -o \
      -type f -newer "$cache" -print -quit)" ]] || return 1
  local -a entries
  IFS=: read -r -a entries < "$cache"
  for entry in "${entries[@]}"; do [[ -e "$entry" ]] || return 1; done
}

# With S3_ENDPOINT set, starts nothing and sets S3_PORT from it (the flags are ignored). Otherwise starts the server
# on a free port with the given extra flags (at least one --key), waits until it listens, and exports S3_PORT and
# S3_ENDPOINT. Fails, printing the server's output, if it exits or is not listening within 60 s.
standalone_start() {
  if [[ -n "$_standalone_pid" ]]; then
    echo "standalone.sh: a server is already running (pid $_standalone_pid)" >&2
    return 1
  fi
  if [[ -n "${S3_ENDPOINT:-}" ]]; then
    local authority=${S3_ENDPOINT%/}
    authority=${authority#http://}
    S3_PORT=${authority##*:}
    if [[ "$authority" == "$S3_ENDPOINT" || "$authority" == */* || "$authority" == "$S3_PORT" \
        || ! "$S3_PORT" =~ ^[0-9]+$ ]]; then
      echo "standalone.sh: S3_ENDPOINT must be http://host:port, not $S3_ENDPOINT" >&2
      return 1
    fi
    S3_ENDPOINT=${S3_ENDPOINT%/}
    export S3_PORT S3_ENDPOINT
    return 0
  fi
  local cp log
  cp=$(standalone_classpath) || return 1
  log="$REPO_ROOT/target/standalone-$$.log"
  _standalone_log=$log
  java -cp "$cp" io.github.aspen_ddp.asyncs3.netty.StandaloneServer --port 0 "$@" > "$log" 2>&1 &
  _standalone_pid=$!
  local deadline=$((SECONDS + 60)) line
  while :; do
    line=$(grep -m1 -E '^listening on .+:[0-9]+$' "$log" || true)
    if [[ -n "$line" ]]; then
      local host=${line#listening on }
      host=${host%:*}
      # A wildcard listener is reached through the loopback address.
      [[ "$host" == 0.0.0.0 || "$host" == :: ]] && host=127.0.0.1
      [[ "$host" == *:* ]] && host="[$host]"
      S3_PORT=${line##*:}
      S3_ENDPOINT="http://$host:$S3_PORT"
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
}
