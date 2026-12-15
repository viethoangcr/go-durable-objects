#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

unformatted=$(gofmt -l .)
if [[ -n "$unformatted" ]]; then
  printf 'Run gofmt on:\n%s\n' "$unformatted" >&2
  exit 1
fi

go mod tidy -diff
./scripts/proto.sh --check
go vet ./...
go tool staticcheck ./...
go tool revive -config revive.toml ./actor/... ./durable/... ./examples/... ./cmd/...
./scripts/coverage.sh
go build ./...
