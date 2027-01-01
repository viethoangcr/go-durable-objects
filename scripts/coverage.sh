#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

min=${COVERAGE_MIN:-60}
packages=("$@")
if (( ${#packages[@]} == 0 )); then
  # ./... stops at module boundaries; go.work resolves the nested modules.
  modules=$(./scripts/modules.sh build)
  for dir in $modules; do
    packages+=("$dir/...")
  done
fi

profile=$(mktemp)
filtered=$(mktemp)
trap 'rm -f "$profile" "$filtered"' EXIT

go test -race -count=1 -timeout=15m -covermode=atomic -coverprofile="$profile" "${packages[@]}"
# Count only service runtime packages: root, actor, client, cmd, durable,
# internal.
# Tests in examples (including the server), godotest, scripts and generated proto still
# run but do not affect the coverage score.
module=$(GOWORK=off go list -m)
awk -v prefix="$module/" '
  NR == 1 { print; next }
  {
    if (index($1, prefix) != 1) next
    rest = substr($1, length(prefix) + 1)
    if (rest ~ /^(actor|client|cmd|durable|internal)\// || index(rest, "/") == 0) print
  }
' "$profile" > "$filtered"
total=$(go tool cover -func="$filtered" | awk '/^total:/ {gsub("%", "", $NF); print $NF}')
awk -v total="$total" -v min="$min" 'BEGIN {
  if (total + 0 < min + 0) {
    printf "coverage %.1f%% is below the %.1f%% baseline\n", total, min > "/dev/stderr"
    exit 1
  }
  printf "coverage %.1f%% (baseline %.1f%%)\n", total, min
}'
