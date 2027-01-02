#!/usr/bin/env bash
# Prints which pull request jobs a change needs, as NAME=true or NAME=false lines
# for $GITHUB_OUTPUT. A path that no rule names needs every job.
#   scripts/ci-changes.sh              every job
#   scripts/ci-changes.sh BASE HEAD    the paths changed between two commits
#   scripts/ci-changes.sh -            the paths on standard input
set -euo pipefail
cd "$(dirname "$0")/.."

jobs=(lint test library integration kind-smoke kind-failover)
selected=' '
need() { selected+="$* "; }

case $# in
  0) paths= ;;
  1) [[ $1 == - ]] || { echo "usage: $0 [- | BASE HEAD]" >&2; exit 2; }; paths=$(cat) ;;
  # Without rename detection a moved file also lists its old path.
  2) paths=$(git diff --no-renames --name-only "$1" "$2" --) ;;
  *) echo "usage: $0 [- | BASE HEAD]" >&2; exit 2 ;;
esac

# The first match wins.
while IFS= read -r path; do
  case $path in
    # test-starter.sh runs the commands in the guide and checks every template file.
    docs/guides/starter.md | examples/starter/*) need lint test integration ;;
    # The specifications are checked by hand with spec.yml, not in a pull request.
    *.md | docs/* | spec/* | LICENSE) ;;
    scripts/spec.sh | scripts/test-github.sh | .github/workflows/spec.yml) need lint ;;
    Dockerfile | deploy/*) need lint kind-smoke kind-failover ;;
    # The server is built from the examples module.
    examples/cmd/* | examples/go.mod | examples/go.sum) need "${jobs[@]}" ;;
    examples/inventory/* | examples/inventory-upstream/*) need lint test integration ;;
    examples/booking/* | examples/scheduler/* | examples/state/*) need lint test ;;
    # The integration tests import demo, which imports the actors.
    examples/demo/* | examples/internal/*) need lint test integration kind-smoke kind-failover ;;
    examples/*) need lint test kind-smoke kind-failover ;;
    client/*) need lint test library integration ;;
    integration/*) need lint test integration ;;
    scripts/*.go) need "${jobs[@]}" ;; # in the root module
    scripts/bench/*) need lint test ;;
    scripts/kind/* | scripts/r2/*) need lint test kind-smoke kind-failover ;;
    *_test.go) need lint test library ;;
    *) need "${jobs[@]}" ;; # also an empty list
  esac
done <<<"$paths"

for job in "${jobs[@]}"; do
  if [[ $selected == *" $job "* ]]; then echo "$job=true"; else echo "$job=false"; fi
done
