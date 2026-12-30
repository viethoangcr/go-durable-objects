#!/usr/bin/env bash
# Build the inventory service and its Node upstream outside this repository and
# run them with Docker Compose on a local S3 server. The image build sees only the
# service's own module; vendoring stands in for downloading the unpublished
# checkout.
set -euo pipefail
cd "$(dirname "$0")/.."

module=github.com/viethoangcr/go-durable-objects
root=$PWD
tmp=$(mktemp -d)
export COMPOSE_PROJECT_NAME="inventory-test-$$" UPSTREAM_PORT=0
# compose.test.yaml replaces these; keep the caller's credentials out of the test.
unset AWS_SESSION_TOKEN R2_ENDPOINT R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY
export BUCKET_URL=unused

compose() { docker compose -f "$tmp/inventory-upstream/compose.yaml" -f "$tmp/inventory-upstream/compose.test.yaml" "$@"; }
cleanup() {
  local rc=$?
  if [[ -f $tmp/inventory-upstream/compose.yaml ]]; then
    if (( rc != 0 )); then compose logs --tail 50 >&2 || true; fi
    compose down --volumes --rmi local --timeout 5 >/dev/null 2>&1 || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT
fail() { echo "inventory-compose: $*" >&2; exit 1; }

cp -R examples/inventory examples/inventory-upstream "$tmp/"
(
  cd "$tmp/inventory"
  grep -rl "$module/examples/inventory" --include=*.go . | xargs sed -i "s#$module/examples/inventory#example.com/inventory#"
  export GOWORK=off
  go mod init example.com/inventory
  go mod edit -require="$module@v0.0.0" -replace="$module=$root"
  go mod tidy
  go mod vendor
)

compose up --build --wait --wait-timeout 180

[[ -z $(compose ps --format '{{range .Publishers}}{{if .PublishedPort}}{{.URL}}{{end}}{{end}}' inventory storage) ]] ||
  fail "the backend is published"
if compose exec -T upstream env | grep -E '^(AWS|R2|BUCKET)_'; then fail "the upstream has storage settings"; fi

# Only the private network reaches the operator method.
compose exec -T upstream node -e '
  fetch(process.env.GODO_URL + "/v1/actors/inventory/acme%3Awidget/restock", {
    method: "POST", headers: { "Idempotency-Key": "restock-1" }, body: JSON.stringify({ quantity: 10 }),
  }).then((r) => process.exit(r.ok ? 0 : 1))'

url=http://$(compose port upstream 8081)
reserve() {
  curl -fsS --max-time 15 -H 'Authorization: Bearer dev-alice' -H 'X-Tenant: acme' \
    -H 'Idempotency-Key: order-1' -d '{"quantity":3}' "$url/items/widget/reservations"
}
want='{"outcome":"reserved","available":7,"reservation_id":1}'
got=$(reserve)
[[ $got == "$want" ]] || fail "unexpected reservation: $got"

# A new container starts with an empty disk, so this state comes from storage.
compose up --no-deps --force-recreate --wait --wait-timeout 120 inventory
got=$(reserve)
[[ $got == "$want" ]] || fail "unexpected replay after a restart: $got"
got=$(curl -fsS --max-time 15 -H 'Authorization: Bearer dev-alice' -H 'X-Tenant: acme' "$url/items/widget")
[[ $got == '{"available":7}' ]] || fail "unexpected stock after a restart: $got"
echo "inventory-compose: ok"
