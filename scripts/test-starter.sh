#!/usr/bin/env bash
# Generate the starter application with "godo new" outside this repository, then
# build, test and run it like a downstream team would.
#   module   tests, an added operation, durable restart, export and manifests.
#            Pass a commit to resolve the library without a replacement, or a
#            release tag to also generate the application with its image
#   compose  both images on a local S3 server (needs Docker)
#   kind     one server, a cluster, recovery and a rolling upgrade (needs Docker, kind)
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-module}
version=${2:-}
case "$mode:$version" in
  module:*|compose:|kind:) ;;
  *) echo "usage: $0 [module [version]|compose|kind]" >&2; exit 2 ;;
esac

module=github.com/viethoangcr/go-durable-objects
root=$PWD
umask 077
tmp=$(mktemp -d)
app=$tmp/orders
id=orders-$(openssl rand -hex 5)
pids=()
compose_up=false
cluster_up=false

compose() { docker compose -f "$app/compose.yaml" -f "$app/compose.local.yaml" "$@"; }
k() { timeout 300 kubectl --context "kind-$id" "$@"; }
cleanup() {
  local rc=$?
  set +e
  if (( ${#pids[@]} )); then kill "${pids[@]}" 2>/dev/null; fi
  if (( rc != 0 )); then tail -n 30 "$tmp"/*.log >&2 2>/dev/null; fi
  if $compose_up; then
    if (( rc != 0 )); then compose logs --tail 50 >&2; fi
    compose down --volumes --rmi local --timeout 5 >/dev/null 2>&1
  fi
  if $cluster_up; then
    if (( rc != 0 )); then
      k get pods -o wide
      k get events --sort-by=.lastTimestamp | tail -30
      k logs -l app=orders --tail=40 --prefix
      k logs -l app=orders-upstream --tail=20 --prefix
    fi
    timeout 90 kind delete cluster --name "$id"
  fi
  if [[ $mode == kind ]]; then
    docker image rm "$id-server:1" "$id-server:2" "$id-upstream:1" "$id-upstream:2" "miniflare:$id" >/dev/null 2>&1
  fi
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
fail() { echo "starter: $*" >&2; exit 1; }

# request METHOD PATH KEY [BODY] calls the upstream at $url.
request() {
  curl -fsS --max-time 15 -X "$1" -H 'Authorization: Bearer dev-token' -H "Idempotency-Key: $3" -d "${4:-}" "$url/counters/visits$2"
}
expect() {
  local want=$1 got
  shift
  got=$(request "$@") || fail "$* failed"
  [[ $got == "$want" ]] || fail "$* = $got, want $want"
}

CGO_ENABLED=1 go build -o "$tmp/godo" ./cmd/godo
if [[ $mode == module ]]; then CGO_ENABLED=1 go build -o "$tmp/testbucket" ./examples/inventory/testbucket; fi

export GOWORK=off
cd "$tmp"
generate=(./godo)
if [[ $version == v* ]]; then
  generate=(docker run --rm -u "$(id -u):$(id -g)" -v "$tmp:/work" -w /work "ghcr.io/viethoangcr/go-durable-objects:${version#v}")
fi
"${generate[@]}" new orders -module example.com/team/orders >/dev/null
if ./godo new orders 2>/dev/null; then fail "godo new replaced an existing application"; fi
cd "$app"
case "$version" in
  '') go mod edit -replace="$module=$root" ;; # this checkout is not published
  v*-rc.* | [!v]*) # the template requires the release a candidate leads to
    go mod edit -droprequire="$module"
    go get "$module@$version"
    ;;
  *) grep -qx "require $module $version" go.mod || fail "the image does not pin $version" ;;
esac
go mod tidy

if [[ $mode != module ]]; then
  # The image build sees only the application, so vendoring stands in for the
  # download of the library.
  go mod vendor
fi

if [[ $mode == compose ]]; then
  export COMPOSE_PROJECT_NAME=$id UPSTREAM_PORT=0 BUCKET_URL=unused
  unset API_TOKENS AWS_SESSION_TOKEN R2_ENDPOINT R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY
  compose_up=true
  compose up --build --wait --wait-timeout 180
  [[ -z $(compose ps --format '{{range .Publishers}}{{if .PublishedPort}}{{.URL}}{{end}}{{end}}' server storage) ]] ||
    fail "the server is published"
  if compose exec -T upstream env | grep -E '^(AWS|R2|AZURE|BUCKET)_'; then fail "the upstream has storage settings"; fi
  url=http://$(compose port upstream 8081)
  expect '{"value":3,"changes":1}' POST /add op-1 '{"amount":3}'
  # A new container starts with an empty disk, so this state comes from storage.
  compose up --no-deps --force-recreate --wait --wait-timeout 120 server
  expect '{"value":3,"changes":1}' POST /add op-1 '{"amount":3}'
  expect '{"value":5,"changes":2}' POST /add op-2 '{"amount":2}'
  echo "starter: compose ok"
  exit
fi

if [[ $mode == module ]]; then
  [[ -z $(gofmt -l .) ]] || fail "generated code is not formatted"
  direct=$(go list -m -f '{{if not .Indirect}}{{.Path}}{{end}}' all | grep -v '^$' | sort | paste -sd ' ')
  [[ $direct == "example.com/team/orders $module" ]] || fail "unexpected direct dependencies: $direct"
  go vet ./...
  CGO_ENABLED=1 go test -race -count=1 ./...
  mkdir "$tmp/bin"
  CGO_ENABLED=1 go build -o "$tmp/bin/" ./cmd/server "$module/cmd/doctl"
  CGO_ENABLED=0 go build -o "$tmp/bin/" ./cmd/upstream

  # The documented way to add an operation.
  cp -R "$app" "$tmp/changed"
  (cd "$tmp/changed" && patch -s -p1 <"$root/scripts/starter/add-operation.patch" && CGO_ENABLED=1 go test -count=1 ./...)

  # start NAME COMMAND... sets $address to the URL the process logs.
  start() {
    local log=$tmp/$1.log
    shift
    : >"$log"
    "$@" >"$log" 2>&1 &
    pids+=($!)
    for _ in {1..300}; do
      address=$(grep -oE 'http://127\.0\.0\.1:[0-9]+' "$log" | head -n 1 || true)
      [[ -z $address ]] || return 0
      kill -0 "${pids[-1]}" 2>/dev/null || break
      sleep 0.1
    done
    fail "$1 did not start"
  }
  stop_last() {
    kill "${pids[-1]}"
    wait "${pids[-1]}" || fail "unclean shutdown"
    unset 'pids[-1]'
  }

  start dev "$tmp/godo" dev -http 127.0.0.1:0 -health ''
  url=$address
  [[ $(curl -fsS -H 'Idempotency-Key: op-1' -d '{"amount":3}' "$url/v1/actors/counter/acme%3Avisits/add") == '{"value":3,"changes":1}' ]] ||
    fail "godo dev does not serve the project"
  stop_last

  start bucket "$tmp/testbucket"
  export AWS_ENDPOINT_URL_S3=$address BUCKET_URL=s3://test/orders AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
  export API_TOKENS='{"dev-token":"acme"}'
  start server "$tmp/bin/server" -http 127.0.0.1:0 -health ''
  server=$address
  start upstream env GODO_URL="$server" "$tmp/bin/upstream" -http 127.0.0.1:0
  url=$address
  expect '{"value":3,"changes":1}' POST /add op-1 '{"amount":3}'
  stop_last
  stop_last
  start server "$tmp/bin/server" -http 127.0.0.1:0 -health ''
  server=$address
  start upstream env GODO_URL="$server" "$tmp/bin/upstream" -http 127.0.0.1:0
  url=$address
  expect '{"value":3,"changes":1}' POST /add op-1 '{"amount":3}'
  expect '{"value":5,"changes":2}' POST /add op-2 '{"amount":2}'
  stop_last
  stop_last

  # The export drill from deploy/README.md, with every server stopped.
  "$tmp/bin/doctl" export counter acme:visits -o "$tmp/export.sqlite"
  exported=$(python3 -c '
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
print(db.execute("PRAGMA integrity_check").fetchone()[0], *db.execute("SELECT value, changes FROM counter").fetchone())' "$tmp/export.sqlite")
  [[ $exported == 'ok 5 2' ]] || fail "exported state is $exported"

  docker compose -f compose.yaml config -q
  docker compose -f compose.yaml -f compose.local.yaml config -q
  for variant in single multi; do
    mkdir "$tmp/$variant"
    kubectl kustomize "deploy/$variant" -o "$tmp/$variant"
    if grep -lE 'NodePort|LoadBalancer|kind: Ingress' "$tmp/$variant"/*; then fail "$variant exposes a service"; fi
    if grep -E 'orders-storage|BUCKET_URL|configMapRef' "$tmp/$variant/apps_v1_deployment_orders-upstream.yaml"; then
      fail "the $variant upstream has storage settings"
    fi
  done
  echo "starter: module ok (${version:-local checkout})"
  exit
fi

export KIND_EXPERIMENTAL_PROVIDER=docker KUBECONFIG="$tmp/kubeconfig"
build() { # VERSION
  docker build -q -t "$id-server:$1" --target server --build-arg "VERSION=$1" .
  docker build -q -t "$id-upstream:$1" --target upstream .
}
build 1
patch -s -p1 <"$root/scripts/starter/add-operation.patch"
build 2
docker build -q -t "miniflare:$id" "$root/scripts/r2"

cp "$root/scripts/kind/cluster.yaml" "$tmp/cluster.yaml"
for _ in 1 2 3; do
  echo '  - role: worker' >>"$tmp/cluster.yaml"
  grep 'image: kindest/node:' "$root/scripts/kind/cluster.yaml" >>"$tmp/cluster.yaml"
done
cluster_up=true
timeout 240 kind create cluster --name "$id" --config "$tmp/cluster.yaml" --wait 120s
timeout 300 kind load docker-image --name "$id" "$id-server:1" "$id-server:2" "$id-upstream:1" "$id-upstream:2" "miniflare:$id"
url=http://$(docker port "$id-control-plane" 30080/tcp)

# A signed R2 server stands in for the storage provider.
openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=miniflare \
  -addext subjectAltName=DNS:miniflare -keyout "$tmp/key" -out "$tmp/cert" 2>/dev/null
k create secret tls fixture-tls --key="$tmp/key" --cert="$tmp/cert"
k create configmap fixture-ca --from-file=ca.crt="$tmp/cert"
cat >"$tmp/storage.env" <<EOF2
R2_ACCESS_KEY_ID=$(openssl rand -hex 16)
R2_SECRET_ACCESS_KEY=$(openssl rand -hex 32)
R2_ENDPOINT=https://miniflare:8443/cdn-cgi/local/r2/s3/
EOF2
{ cat "$tmp/storage.env"; echo "BUCKET_URL=r2://proof-bucket/$id"; } >"$tmp/fixture.env"
k create secret generic godo-r2 --from-env-file="$tmp/fixture.env"
sed "s/miniflare:fixture/miniflare:$id/" "$root/scripts/kind/storage.yaml" | k apply -f -
k delete service client # the upstream takes its node port
k wait --for=condition=Ready pod/miniflare --timeout=90s

# The Secrets and settings from deploy/README.md.
openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=godo-peers \
  -addext subjectAltName=DNS:godo-peers -keyout "$tmp/tls.key" -out "$tmp/tls.crt" 2>/dev/null
k create secret generic orders-storage --from-env-file="$tmp/storage.env"
k create secret generic orders-api --from-literal='API_TOKENS={"dev-token":"acme"}'
k create secret generic orders-peer --from-file="$tmp/tls.crt" --from-file="$tmp/tls.key" --from-file=ca.crt="$tmp/tls.crt"
sed -i "s#registry.example.com/orders#$id#; s#s3://my-bucket/orders#r2://proof-bucket/$id#" deploy/{single,multi}/kustomization.yaml

# Test-only additions: the fixture's certificate and a node port.
for variant in single multi; do
  mkdir -p "$app/test/$variant"
  cat >"$app/test/$variant/kustomization.yaml" <<EOF2
resources: [../../deploy/$variant]
patches:
  - target: {kind: Service, name: orders-upstream}
    patch: |
      - {op: add, path: /spec/type, value: NodePort}
      - {op: add, path: /spec/ports/0/nodePort, value: 30080}
  - patch: |
      apiVersion: apps/v1
      kind: Deployment
      metadata: {name: orders}
      spec:
        template:
          spec:
            containers:
              - name: server
                env:
                  - {name: SSL_CERT_FILE, value: /trust/ca.crt}
                volumeMounts:
                  - {name: trust, mountPath: /trust, readOnly: true}
            volumes:
              - name: trust
                configMap: {name: fixture-ca}
EOF2
done
deploy() { # VARIANT
  k apply -k "test/$1"
  k rollout status deployment/orders --timeout=280s
  k rollout status deployment/orders-upstream --timeout=120s
}
gone() { # APP REPLICAS: "rollout status" returns while old pods still serve
  for _ in {1..100}; do
    [[ $(k get pods -l "app=$1" -o name | wc -l) != "$2" ]] || return 0
    sleep 1
  done
  fail "old $1 pods are still running"
}
retry() { # until the node port follows the ready pods
  for _ in {1..30}; do request "$@" >/dev/null 2>&1 && return; sleep 1; done
  fail "$* kept failing"
}

deploy single
retry POST /add op-1 '{"amount":3}'
expect '{"value":3,"changes":1}' POST /add op-1 '{"amount":3}'
for port in 8080 7001; do
  if k exec miniflare -- node -e "fetch('http://$(k get pod -l app=orders -o jsonpath='{.items[0].status.podIP}'):$port/ready', {signal: AbortSignal.timeout(3000)}).then(() => 0, () => process.exit(1))" 2>/dev/null; then
    fail "another pod reached the private port $port"
  fi
done
k delete pod -l app=orders
k rollout status deployment/orders --timeout=120s
retry GET '' ''
expect '{"value":3,"changes":1}' POST /add op-1 '{"amount":3}'
echo "starter: single server recovered"

k scale deployment/orders --replicas=0
k wait --for=delete pod -l app=orders --timeout=90s
deploy multi
retry GET '' ''
expect '{"value":3,"changes":1}' POST /add op-1 '{"amount":3}'

# Keep writing through the upstream while both services are upgraded. Every write
# is retried with its key until it is confirmed, and must count exactly once.
traffic() {
  local n=0 retries=0
  while [[ ! -e $tmp/stop ]]; do
    n=$((n + 1))
    until request POST /add "roll-$n" '{"amount":1}' >/dev/null 2>&1; do retries=$((retries + 1)); sleep 0.2; done
    echo "$n $retries" >"$tmp/writes"
    sleep 0.1
  done
}
traffic &
pids+=($!)
sed -i "/newName: $id-server/{n;s/\"1\"/\"2\"/}" deploy/multi/kustomization.yaml
deploy multi
gone orders 3
sed -i "/newName: $id-upstream/{n;s/\"1\"/\"2\"/}" deploy/multi/kustomization.yaml
deploy multi
gone orders-upstream 2
touch "$tmp/stop"
wait "${pids[-1]}"
unset 'pids[-1]'
read -r writes retries <"$tmp/writes"
expect "{\"value\":$((writes + 3)),\"changes\":$((writes + 1))}" GET '' ''
expect "{\"value\":0,\"changes\":$((writes + 2))}" POST /reset reset-1
expect "{\"value\":0,\"changes\":$((writes + 2))}" POST /reset reset-1
[[ $(k get pods -l app=orders -o jsonpath='{.items[*].spec.containers[0].image}' | tr ' ' '\n' | sort -u) == *"$id-server:2" ]] ||
  fail "old servers are still running"
echo "starter: kind ok ($writes writes during the upgrade, $retries retries)"
