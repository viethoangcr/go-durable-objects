#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

stage=${1:-all}
case "$stage" in
  all|lint|test|vuln) ;;
  *) echo "usage: $0 [all|lint|test|vuln]" >&2; exit 2 ;;
esac

root=$PWD
# ./... stops at module boundaries, so the commands run in each module of go.work.
modules=$(./scripts/modules.sh)
build_modules=$(./scripts/modules.sh build)

# Run a command in each module on its own go.mod, without go.work.
each() {
  local dir
  for dir in $modules; do
    (cd "$dir" && GOWORK=off "$@")
  done
}
tool() { go tool -modfile="$root/tools/go.mod" "$@"; }

if [[ $stage == vuln ]]; then
  each tool govulncheck -tags=integration -test ./...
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
  # Examples stand for outside projects, which cannot import internal packages.
  internal=$(grep -rnE --include='*.go' '"github.com/viethoangcr/go-durable-objects/(internal|scripts|cmd|integration)[/"]' examples || true)
  if [[ -n $internal ]]; then
    printf 'Examples must use only the public packages:\n%s\n' "$internal" >&2
    exit 1
  fi
  ./scripts/proto.sh --check
  each go vet -tags=integration ./...
  each tool staticcheck -tags=integration ./...
  revive=(go tool -modfile="$root/tools/go.mod" revive -config "$root/revive.toml")
  GOWORK=off "${revive[@]}" . ./actor/... ./client/... ./durable/... ./godotest/... ./cmd/... ./internal/...
  for dir in $build_modules; do
    [[ $dir == . ]] && continue
    (cd "$dir" && GOWORK=off "${revive[@]}" ./...)
  done
  # revive's ./... crosses module boundaries, so pass the root module's directories.
  packages=$(GOWORK=off go list -f '{{.Dir}}' ./...)
  dirs=()
  while IFS= read -r dir; do
    dirs+=("$dir")
  done <<<"$packages"
  GOWORK=off go tool -modfile="$root/tools/go.mod" revive -config "$root/complexity.toml" "${dirs[@]}"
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
  # 64-bit atomics need 8-byte alignment, which only a 32-bit run checks.
  # Linux on x86-64 runs 386 binaries; other hosts can only compile them.
  store386=(env CGO_ENABLED=0 GOWORK=off GOOS=linux GOARCH=386 go test)
  if [[ $(go env GOHOSTOS)/$(go env GOHOSTARCH) == linux/amd64 ]]; then
    "${store386[@]}" -count=1 ./internal/store
  else
    echo 'Compiling the 386 store tests without running them: this needs linux/amd64.' >&2
    "${store386[@]}" -c -o /dev/null ./internal/store
  fi
  for dir in $build_modules; do
    (cd "$dir" && GOWORK=off go build -o /dev/null ./...)
  done
  (cd integration && GOWORK=off go test -tags=integration -c -o /dev/null .)
fi
