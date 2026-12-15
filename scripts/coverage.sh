#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

min=${COVERAGE_MIN:-60}
packages=("$@")
if (( ${#packages[@]} == 0 )); then
  packages=(./...)
fi

profile=$(mktemp)
trap 'rm -f "$profile"' EXIT

go test -race -count=1 -covermode=atomic -coverprofile="$profile" "${packages[@]}"
total=$(go tool cover -func="$profile" | awk '/^total:/ {gsub("%", "", $NF); print $NF}')
awk -v total="$total" -v min="$min" 'BEGIN {
  if (total + 0 < min + 0) {
    printf "coverage %.1f%% is below the %.1f%% baseline\n", total, min > "/dev/stderr"
    exit 1
  }
  printf "coverage %.1f%% (baseline %.1f%%)\n", total, min
}'
