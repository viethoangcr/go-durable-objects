#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

stage=${1:-all}
case "$stage" in
  all|lint|test|vuln) ;;
  *) echo "usage: $0 [all|lint|test|vuln]" >&2; exit 2 ;;
esac

root=$PWD
# ./... stops at module boundaries, so every Go module is listed here.
nested=(cmd/godo examples integration)

# Run a command in each module on its own go.mod, without go.work.
each() {
  local dir
  for dir in . "${nested[@]}"; do
    (cd "$dir" && GOWORK=off GOFLAGS=-tags=integration "$@")
  done
}
tool() { go tool -modfile="$root/tools/go.mod" "$@"; }

if [[ $stage == vuln ]]; then
  each tool govulncheck -test ./...
  exit
fi

if [[ $stage != test ]]; then
  unformatted=$(gofmt -l .)
  if [[ -n "$unformatted" ]]; then
    printf 'Run gofmt on:\n%s\n' "$unformatted" >&2
    exit 1
  fi

  each go mod tidy -diff
  (cd tools && GOWORK=off go mod tidy -diff)
  leaked=$(GOWORK=off go list -m all | grep '^github.com/viethoangcr/go-durable-objects/' || true)
  if [[ -n $leaked ]]; then
    printf 'The root module must not require nested modules:\n%s\n' "$leaked" >&2
    exit 1
  fi
  ./scripts/proto.sh --check
  each go vet ./...
  each tool staticcheck ./...
  revive=(go tool -modfile="$root/tools/go.mod" revive -config "$root/revive.toml")
  GOWORK=off "${revive[@]}" . ./actor/... ./client/... ./durable/... ./godotest/... ./cmd/...
  for dir in "${nested[@]}"; do
    (cd "$dir" && GOWORK=off "${revive[@]}" ./...)
  done
fi

if [[ $stage != lint ]]; then
  ./scripts/coverage.sh
  # Client-only consumers build without CGO, SQLite or storage SDKs.
  CGO_ENABLED=0 GOWORK=off go test -count=1 ./client/...
  heavy=$(CGO_ENABLED=0 GOWORK=off go list -deps ./client/... | grep -E 'go-sqlite3|aws-sdk-go|smithy-go|go-durable-objects/(actor|durable|internal)' || true)
  if [[ -n $heavy ]]; then
    printf 'The client package must not depend on:\n%s\n' "$heavy" >&2
    exit 1
  fi
  each go build -o /dev/null ./...
fi
