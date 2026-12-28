#!/usr/bin/env bash
# Build, test and run examples/inventory as an independent Go module.
# With no argument it uses this checkout; pass a version, such as v0.1.0 or a
# commit, to resolve the published module without a replacement.
set -euo pipefail
cd "$(dirname "$0")/.."

module=github.com/viethoangcr/go-durable-objects
version=${1:-}
root=$PWD
tmp=$(mktemp -d)
pid=
cleanup() {
  if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT

fail() { echo "consumer: $*" >&2; exit 1; }

cp -R examples/inventory/*.go examples/inventory/contract "$tmp/"
cd "$tmp"
export GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=1

go mod init example.com/inventory
go mod edit -go=1.21 # let the dependency raise it to the supported minimum
if [[ -n $version ]]; then
  go get "$module@$version"
else
  go mod edit -require="$module@v0.0.0" -replace="$module=$root"
fi
go mod tidy

minimum=$(go list -m -f '{{.GoVersion}}' "$module")
actual=$(go list -m -f '{{.GoVersion}}')
[[ $actual == "$minimum" ]] || fail "go directive is $actual, want $minimum"
export GOTOOLCHAIN="go$minimum" # prove the documented minimum works

modules=$(go list -m all)
forbidden=$(grep -E "^($module/[^ ]+|(github\.com/(Azure|AzureAD|testcontainers|moby|containerd|shirou/gopsutil|coder/acp-go-sdk|modelcontextprotocol|mgechev/revive)|golang\.org/x/vuln|google\.golang\.org/grpc/cmd)(/| ))" <<<"$modules" || true)
# grpc-gateway, an OpenTelemetry dependency, lists staticcheck in its own go.mod,
# so only check that this module does not require it.
staticcheck_edge=$(go mod graph | grep -E "^$module(@[^ ]+)? honnef\.co/go/tools@" || true)
if [[ -n $staticcheck_edge ]]; then
  forbidden+=${forbidden:+$'\n'}$staticcheck_edge
fi
[[ -z $forbidden ]] || fail "modules in the consumer graph: $forbidden"
echo "consumer: $(wc -l <<<"$modules") modules in go list -m all"

go vet ./...
go test -race -count=1 ./... "$module/godotest"
go build -o inventory .

extra=$(go list -deps ./... | grep -E "^($module/(cmd|examples|scripts)|github.com/(coder/acp-go-sdk|modelcontextprotocol|testcontainers))(/|$)" || true)
[[ -z $extra ]] || fail "example-only packages in build: $extra"

if CGO_ENABLED=0 go build -o /dev/null . 2>/dev/null; then
  fail "build without CGO succeeded; update the documented requirements"
fi

./inventory -local -http 127.0.0.1:0 2>server.log &
pid=$!
url=
for _ in {1..50}; do
  url=$(sed -n 's/.*listening on //p' server.log)
  [[ -z $url ]] || break
  sleep 0.1
done
[[ -n $url ]] || { cat server.log >&2; fail "server did not start"; }

post() { curl -fsS --max-time 10 -H "Idempotency-Key: $2" -d "$3" "$url/v1/actors/inventory/widget/$1"; }
post restock restock-1 '{"quantity":10}' >/dev/null
for _ in 1 2; do # the second request replays the first
  got=$(post reserve order-1 '{"quantity":3}')
  [[ $got == '{"outcome":"reserved","available":7,"reservation_id":1}' ]] || fail "unexpected reservation: $got"
done
kill "$pid"
wait "$pid" || fail "server did not shut down cleanly"
pid=
echo "consumer: ok (${version:-local checkout}, go $minimum)"
