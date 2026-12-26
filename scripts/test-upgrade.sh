#!/usr/bin/env bash
# Build a downstream application on the previous release, upgrade its module to
# the candidate, and move live state and callers between the two on an in-memory
# S3 server. With no argument the candidate is this checkout; pass a version or
# commit to resolve the published module without a replacement.
set -euo pipefail
cd "$(dirname "$0")/.."

previous=v0.1.0-rc.1 # the latest release; check-release.sh refuses to release from an older pin
module=github.com/viethoangcr/go-durable-objects
candidate=${1:-}
root=$PWD
tmp=$(mktemp -d)
cleanup() {
  local rc=$?
  set +e
  jobs -p | xargs -r kill -9 2>/dev/null
  if (( rc != 0 )); then tail -n 20 "$tmp"/*.log "$tmp"/follow.* >&2; fi
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
fail() { echo "upgrade: $*" >&2; exit 1; }

CGO_ENABLED=1 go build -o "$tmp/testbucket" ./examples/inventory/testbucket

export GOWORK=off CGO_ENABLED=1
mkdir "$tmp/app"
cp scripts/upgrade/consumer/main.go "$tmp/app/"
cd "$tmp/app"
go mod init example.com/ledger
go get "$module@$previous" 2>/dev/null || fail "cannot download $previous"
go mod tidy
[[ $(go list -m -f '{{.Version}}{{.Replace}}' "$module") == "$previous<nil>" ]] || fail "the application is not on $previous"
go build -o "$tmp/old" .

# The upgrade changes go.mod only.
if [[ -n $candidate ]]; then
  go get "$module@$candidate"
else
  go mod edit -replace="$module=$root"
fi
go mod tidy
go build -o "$tmp/new" .
go build -o "$tmp/doctl" "$module/cmd/doctl"
cp "$root/scripts/upgrade/consumer/client.go" .
go mod tidy
go build -o "$tmp/client" .
cd "$tmp"

# start NAME COMMAND... sets $pid, and $listening to the addresses it logs.
start() {
  local log=$tmp/$1.log
  shift
  : >"$log"
  "$@" >"$log" 2>&1 &
  pid=$!
  for _ in {1..300}; do
    listening=$(sed -n 's/.*listening on //p' "$log")
    [[ -z $listening ]] || return 0
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  fail "$* did not start"
}
serve() { # BUILD [-next]: the server moves between builds but keeps its addresses
  start server "$tmp/$1" serve -http "${http:-127.0.0.1:0}" -grpc "${grpc:-127.0.0.1:0}" "${@:2}"
  read -r http grpc <<<"$listening"
}
stop() {
  kill "$pid"
  wait "$pid" || fail "unclean shutdown"
}
expect() { # WANT COMMAND...: retry with the same key until it is answered
  local want=$1 got
  shift
  for _ in {1..60}; do
    if got=$(timeout 10 "$@" 2>>"$tmp/calls.log"); then
      [[ $got == "$want" ]] || fail "$* = $got, want $want"
      return
    fi
    sleep 1
  done
  fail "$* kept failing"
}
refused() { # STATUS COMMAND...
  local want=$1 got
  shift
  if got=$(timeout 30 "$@" 2>&1); then fail "$* = $got, want a refusal"; fi
  [[ $got == *"$want" ]] || fail "$* failed with $got, want $want"
}
followed() { # EVENT: wait until the old upstream has applied it
  for _ in {1..300}; do
    ! grep -qx "$1" "$events" || return 0
    sleep 0.1
  done
  fail "the old upstream did not receive event $1"
}
exported() { # WANT [FLAGS...]: integrity, schema, total, events and keys of the ledger
  local want=$1 got
  shift
  rm -f "$tmp/export.sqlite"
  "$tmp/doctl" export ledger acme:main "$@" -o "$tmp/export.sqlite" >/dev/null
  got=$(python3 -c '
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
one = lambda sql: db.execute(sql).fetchone()[0]
print(one("PRAGMA integrity_check"), one("PRAGMA user_version"), one("SELECT total FROM ledger"),
      one("SELECT count(*) FROM _do_events"), one("SELECT count(*) FROM _do_requests"))' "$tmp/export.sqlite")
  [[ $got == "$want" ]] || fail "export $* = $got, want $want"
}

unset AWS_SESSION_TOKEN WRITE_BEHIND_WINDOWS
start bucket "$tmp/testbucket"
export AWS_ENDPOINT_URL_S3=$listening AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test LEASE_TTL_S=15

scenario() { # NAME, with the storage format in the environment
  local build events=$tmp/follow.$1 follower
  export BUCKET_URL=s3://test/$1
  http='' grpc=''

  # The previous release serves its own upstream and the candidate's client.
  serve old
  "$tmp/old" follow "$grpc" >"$events" 2>>"$tmp/calls.log" &
  follower=$!
  expect 3 "$tmp/old" http "$http" ledger op-1 3
  expect 7 "$tmp/old" grpc "$grpc" ledger op-2 4
  expect '12, event 1 3' "$tmp/client" client "$http" op-3 5
  followed '3 5'
  stop
  expect '13 13' "$tmp/old" embedded op-4 1
  exported 'ok 1 13 4 4' # the candidate reads state it has never opened

  # Upgrade the backend. The old upstream keeps its stream, keys and bytes.
  serve new
  expect 3 "$tmp/old" http "$http" ledger op-1 3
  expect 7 "$tmp/old" grpc "$grpc" ledger op-2 4
  expect 15 "$tmp/old" http "$http" ledger op-5 2
  kill -9 "$pid"
  wait "$pid" 2>/dev/null || true
  serve new
  expect 15 "$tmp/old" grpc "$grpc" ledger op-5 2
  expect 15 "$tmp/old" http "$http" ledger '' ''
  followed '5 2'
  stop
  expect '16 16' "$tmp/new" embedded op-6 1

  # Without a new migration the library upgrade can be rolled back.
  serve old
  expect 16 "$tmp/old" http "$http" ledger op-6 1
  expect 18 "$tmp/old" http "$http" ledger op-7 2
  followed '7 2'
  stop

  # The application's next release adds a migration and a write-behind namespace.
  serve new -next
  expect 18 "$tmp/old" http "$http" ledger '' ''
  expect 22 "$tmp/old" grpc "$grpc" ledger op-8 4
  followed '8 4'
  expect 9 "$tmp/old" http "$http" audit op-1 9 # durable: it creates the schema
  expect '10 provisional' "$tmp/old" http "$http" audit op-2 1
  expect '12 provisional' "$tmp/old" grpc "$grpc" audit op-3 2
  stop

  # Builds without that migration refuse the actor and leave it unchanged.
  for build in old new; do
    serve "$build"
    refused 'HTTP 503' "$tmp/old" http "$http" ledger '' ''
    refused 'HTTP 503' "$tmp/old" http "$http" ledger op-9 1
    refused 'HTTP 404' "$tmp/old" http "$http" audit op-1 9
    stop
  done
  serve new -next
  expect 22 "$tmp/old" http "$http" ledger op-8 4
  expect 12 "$tmp/old" http "$http" audit '' ''
  stop
  kill "$follower"
  wait "$follower" || fail "the old upstream stopped following"
  exported 'ok 2 22 8 8'
  exported 'ok 1 3 1 1' --at-txid 1 # written by the previous release

  [[ $(grep -v subscribed "$events") == $'1 3\n2 4\n3 5\n4 1\n5 2\n6 1\n7 2\n8 4' ]] ||
    fail "the old upstream missed an event"
  grep -qx 'subscribed after 3' "$events" || fail "the old upstream did not resume from its cursor"
  echo "upgrade: $1 ok"
}

JOURNAL_ENABLED=0 PITR_ENABLED=0 scenario legacy
JOURNAL_ENABLED=1 PITR_ENABLED=1 scenario journal
echo "upgrade: ok ($previous to ${candidate:-local checkout})"
