#!/usr/bin/env bash
# Tests the job selection in ci-changes.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

# expect JOBS PATH... checks the jobs selected for a change to the paths.
expect() {
  local want=$1 got
  shift
  got=$(printf '%s\n' "$@" | ./scripts/ci-changes.sh - | sed -n 's/=true$//p' | paste -sd ' ' -)
  [[ $got == "$want" ]] || { echo "$*: selected '$got', want '$want'" >&2; exit 1; }
}
all='lint test library integration kind-smoke kind-failover'

expect '' README.md docs/guides/storage.md actor/AGENTS.md
expect '' spec/Files.tla spec/Files.cfg spec/Dockerfile
expect lint spec/README.md scripts/spec.sh scripts/test-github.sh .github/workflows/spec.yml
expect 'lint test integration' docs/guides/starter.md
expect 'lint test integration' examples/starter/template/README.md
expect 'lint kind-smoke kind-failover' Dockerfile docs/README.md
expect 'lint test integration kind-smoke kind-failover' examples/demo/demo.go examples/internal/actors/counter/actor.go
expect 'lint test' examples/state/state.ts examples/booking/main.go examples/scheduler/main.go
expect 'lint test library integration' client/client.go
expect 'lint test library' actor/actor_test.go
expect 'lint test integration kind-smoke kind-failover' deploy/single.yaml examples/inventory/Dockerfile
# Everything else, including a file nobody has classified, runs every job.
for path in actor/actor.go go.mod examples/go.mod examples/cmd/godo/main.go scripts/kind/probe/main.go \
  scripts/ci-changes.sh .github/workflows/ci.yml new-directory/file ''; do
  expect "$all" "$path"
done
expect "$all" README.md durable/store.go
[[ $(./scripts/ci-changes.sh) == "$(./scripts/ci-changes.sh - <<<go.mod)" ]] || { echo 'no arguments must select every job' >&2; exit 1; }
if ./scripts/ci-changes.sh missing-ref HEAD >/dev/null 2>&1; then echo 'a failed diff must fail' >&2; exit 1; fi
echo 'ci-changes: ok'
