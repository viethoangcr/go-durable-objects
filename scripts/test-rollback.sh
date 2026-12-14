#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# Build the actual reader and writer from merged PR #7, not a schema
# selection in the current executable. Only the test driver is shared.
git archive 47abdda60e3d1a0c742127ca4b4f6b43e3b9e15d | tar -xf - -C "$tmp"
cp durable/rollback_test.go "$tmp/durable/"
export ROLLBACK_BUCKET="$tmp/history.json"
run() {
  ROLLBACK_PHASE=$1 go test -C "$2" -count=1 -v -run '^TestFormatRollback$' ./durable
}
run seed "$tmp"
run canary .
run rollback "$tmp"
run upgrade .
