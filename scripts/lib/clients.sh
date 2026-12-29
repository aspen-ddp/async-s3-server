# What the smoke scripts of applications share: a bucket of their own, servers in the background, Python clients. Source
# it after standalone.sh:
#
#   source "$(dirname "${BASH_SOURCE[0]}")/../lib/standalone.sh"
#   source "$(dirname "${BASH_SOURCE[0]}")/../lib/clients.sh"
#   clients_need loki loki uv                # SKIP and exit 77 unless they are installed
#   standalone_mktemp work                   # the servers' logs go to $work
#   clients_start                            # the S3 server, or the one at S3_ENDPOINT; exports the AWS_ variables
#   clients_bucket smoke-loki
#   ...
#   clients_pass loki
#
# However the script ends, its servers are stopped, then its buckets emptied and removed. If it fails, the end of each
# server's log is printed first.

_clients_lib=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
_clients_buckets=()
_clients_names=()          # of every server started, those stopped since included
declare -A _clients_pids=()

_clients_exit() {
  local exit_status=$status name bucket # _standalone_exit's
  for name in "${!_clients_pids[@]}"; do clients_stop "$name"; done
  if (( exit_status != 0 )); then
    for name in "${_clients_names[@]}"; do
      echo "clients.sh: the end of $name's log:" >&2
      tail -n 40 "$work/$name.log" >&2
    done
  fi
  for bucket in "${_clients_buckets[@]}"; do _clients_s3 delete "$bucket"; done
}
standalone_on_exit _clients_exit

# clients_need CLIENT PROGRAM...: ends the script with status 77 if a program is not installed.
clients_need() {
  local client=$1 program
  for program in "${@:2}"; do
    command -v "$program" >/dev/null || { echo "SKIP $client: $program not installed"; exit 77; }
  done
}

# Starts the S3 server and gives AWS clients its key, and nothing of the user's own configuration.
clients_start() {
  standalone_start --base-domain localhost --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY"
  export AWS_ACCESS_KEY_ID=$SMOKE_ACCESS_KEY AWS_SECRET_ACCESS_KEY=$SMOKE_SECRET_KEY
  export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
  # A profile named in the environment would be looked for in the empty files, and fail the client
  unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_SESSION_TOKEN AWS_ENDPOINT_URL AWS_ENDPOINT_URL_S3
  export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
}

# clients_python DEPS FILE [ARG...]: runs FILE with the packages of DEPS, separated by spaces.
clients_python() {
  local dep
  local -a with=()
  for dep in $1; do with+=(--with "$dep"); done
  uv run --no-project --quiet --python 3.13 "${with[@]}" python -I "${@:2}"
}

_clients_s3() { clients_python boto3 "$_clients_lib/smoke_bucket.py" "$@"; }

# clients_bucket NAME: makes the bucket, or empties the one that a killed run left.
clients_bucket() {
  _clients_buckets+=("$1")
  _clients_s3 create "$1"
}

# clients_keys BUCKET [PREFIX]: the keys, one per line, sorted.
clients_keys() { _clients_s3 keys "$@"; }

# clients_pass CLIENT: the end of a script whose checks all passed. Fails if the client left an upload unfinished.
clients_pass() {
  local name bucket left
  for name in "${!_clients_pids[@]}"; do clients_stop "$name"; done
  for bucket in "${_clients_buckets[@]}"; do
    left=$(_clients_s3 uploads "$bucket")
    if [[ -n "$left" ]]; then
      echo "FAIL $1: unfinished uploads left in $bucket:" $left >&2
      exit 1
    fi
  done
  while (( ${#_clients_buckets[@]} )); do
    _clients_s3 delete "${_clients_buckets[-1]}"
    unset '_clients_buckets[-1]'
  done
  echo "PASS $1"
}

# clients_port VAR: a loopback port that is free now.
clients_port() {
  local _port
  _port=$(python3 -I -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
  printf -v "$1" '%s' "$_port"
}

# clients_server NAME COMMAND...: starts it in the background, its output added to $work/NAME.log.
clients_server() {
  local name=$1
  [[ " ${_clients_names[*]} " == *" $name "* ]] || _clients_names+=("$name")
  "${@:2}" >> "$work/$name.log" 2>&1 &
  _clients_pids[$name]=$!
  # Until the child has become the program it is still this shell, which would swallow a SIGTERM
  while cmp -s "/proc/$!/cmdline" "/proc/$BASHPID/cmdline"; do sleep 0.01; done
}

clients_pid() { echo "${_clients_pids[$1]}"; }

# Whether the process runs. Not kill -0: in an EXIT trap bash reaps no ended child, which then still answers it.
_clients_running() {
  local stat
  stat=$(ps -o stat= -p "$1") && [[ "$stat" != Z* ]]
}

# clients_stop NAME: SIGTERM, and SIGKILL if it is still there after 30 s.
clients_stop() {
  local pid=${_clients_pids[$1]:-} i
  [[ -n "$pid" ]] || return 0
  kill "$pid" 2>/dev/null || true
  for (( i = 0; i < 300; i++ )); do _clients_running "$pid" || break; sleep 0.1; done
  if (( i == 300 )); then echo "clients.sh: $1 did not stop, killed" >&2; kill -9 "$pid" 2>/dev/null || true; fi
  wait "$pid" 2>/dev/null || true
  unset "_clients_pids[$1]"
}

# clients_wait_http NAME URL SECONDS: waits until the server NAME answers URL with 200. Returns 1 if it exits first, or
# does not within SECONDS.
clients_wait_http() {
  local pid=${_clients_pids[$1]} deadline=$((SECONDS + $3))
  until [[ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$2")" == 200 ]]; do
    _clients_running "$pid" || { echo "clients.sh: $1 exited" >&2; return 1; }
    (( SECONDS < deadline )) || { echo "clients.sh: $1 does not answer $2 after $3 s" >&2; return 1; }
    sleep 0.2
  done
}
