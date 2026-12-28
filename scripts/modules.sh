#!/usr/bin/env bash
# Prints the directory of every module in go.work, one per line and in its order.
# "build" leaves out ./integration, which holds only tests tagged "integration".
# Usage: scripts/modules.sh [build]
set -euo pipefail
cd "$(dirname "$0")/.."

json=$(go work edit -json go.work)
modules=$(sed -n 's/^[[:space:]]*"DiskPath": "\([^"]*\)".*/\1/p' <<<"$json")
if [[ ${1:-} == build ]]; then
  modules=$(sed '\#^\./integration$#d' <<<"$modules")
fi
if [[ -z $modules ]]; then
  echo 'go.work lists no modules' >&2
  exit 1
fi
printf '%s\n' "$modules"
