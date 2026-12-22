#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

stage=${1:-all}
case "$stage" in
  all|lint|test) ;;
  *) echo "usage: $0 [all|lint|test]" >&2; exit 2 ;;
esac

if [[ $stage != test ]]; then
  unformatted=$(gofmt -l .)
  if [[ -n "$unformatted" ]]; then
    printf 'Run gofmt on:\n%s\n' "$unformatted" >&2
    exit 1
  fi

  go mod tidy -diff
  ./scripts/proto.sh --check
  go vet ./...
  go tool staticcheck ./...
  go tool revive -config revive.toml . ./actor/... ./durable/... ./examples/... ./cmd/...
fi

if [[ $stage != lint ]]; then
  ./scripts/coverage.sh
  go build ./...
fi
