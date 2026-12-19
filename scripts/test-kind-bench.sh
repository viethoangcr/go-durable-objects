#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

export KIND_EXPERIMENTAL_PROVIDER=docker
[[ $(kind version) == 'kind v0.33.0 '* ]] || { echo 'need kind v0.33.0' >&2; exit 1; }
umask 077
name=godo-bench-$(openssl rand -hex 6)
tmp=$(mktemp -d)
out_dir=${BENCH_OUT:-$tmp/bench-out}
mkdir -p "$out_dir"
export KUBECONFIG="$tmp/kubeconfig"
owned=false
app=godo:$name
fixture=miniflare:$name
images=("$app" "$fixture")
k() { timeout 120 kubectl --context "kind-$name" "$@"; }
cleanup() {
  status=$?
  set +e
  if $owned; then
    if (( status != 0 )); then
      k get pods -o wide
      k get events --sort-by=.lastTimestamp | tail -40
      k logs miniflare --tail=40
      k logs -l app=godo --tail=60
    fi
    timeout 90 kind delete cluster --name "$name" || status=1
  fi
  timeout 30 docker image rm "${images[@]}" >/dev/null 2>&1
  rm -rf "$tmp"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

echo "Benchmark output directory: $out_dir"
timeout 480 docker build -q -t "$app" .
timeout 240 docker build -q -t "$fixture" scripts/r2
CGO_ENABLED=1 timeout 180 go build -o "$tmp/doctl" ./cmd/doctl

cp scripts/kind/cluster.yaml "$tmp/cluster.yaml"
for _ in 1 2 3; do
  echo '  - role: worker' >>"$tmp/cluster.yaml"
  grep 'image: kindest/node:' scripts/kind/cluster.yaml >>"$tmp/cluster.yaml"
done

owned=true
timeout 240 kind create cluster --name "$name" --config "$tmp/cluster.yaml" --wait 120s
timeout 180 kind load docker-image --name "$name" "${images[@]}"
node=$name-control-plane
address=$(timeout 10 docker port "$node" 30080/tcp)
[[ $address == 127.0.0.1:* ]]

r2_key=$(openssl rand -hex 16)
r2_secret=$(openssl rand -hex 32)
openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=miniflare \
  -addext "subjectAltName=DNS:miniflare,DNS:localhost,IP:127.0.0.1" \
  -keyout "$tmp/key" -out "$tmp/cert" 2>/dev/null
k create secret tls fixture-tls --key="$tmp/key" --cert="$tmp/cert"
k create configmap fixture-ca --from-file=ca.crt="$tmp/cert"
cat >"$tmp/env" <<EOF
R2_ACCESS_KEY_ID=$r2_key
R2_SECRET_ACCESS_KEY=$r2_secret
R2_ENDPOINT=https://miniflare:8443/cdn-cgi/local/r2/s3/
BUCKET_URL=r2://proof-bucket/$name-base
DISTRIBUTED=1
EOF
openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=godo-peers \
  -addext subjectAltName=DNS:godo-peers -keyout "$tmp/tls.key" -out "$tmp/tls.crt" 2>/dev/null
cp "$tmp/tls.crt" "$tmp/ca.crt"
k create secret generic godo-peer --from-file="$tmp/tls.key" --from-file="$tmp/tls.crt" --from-file="$tmp/ca.crt"
k create secret generic godo-r2 --from-env-file="$tmp/env"

sed "s/miniflare:fixture/$fixture/" scripts/kind/storage.yaml >"$tmp/storage.yaml"
k apply -f "$tmp/storage.yaml"
k wait --for=condition=Ready pod/miniflare --timeout=90s

cp deploy/multi.yaml "$tmp/base.yaml"
awk '/LEASE_TTL_S/ { print; print "            - {name: PPROF_ENABLED, value: \"1\"}"; next } { print }' \
  scripts/kind/single.yaml >"$tmp/patch.yaml"

cat >"$tmp/kustomization.yaml" <<EOF
resources: [base.yaml]
images:
  - name: godo
    newTag: $name
  - name: miniflare
    newTag: $name
patches:
  - path: patch.yaml
    target: {kind: Deployment, name: godo}
EOF
k apply -k "$tmp"
k rollout status deployment/godo --timeout=120s

export KUBE_CTX="kind-$name"
export CLUSTER_NAME="$name"
export DOCTL_BIN="$tmp/doctl"
export CA_CRT="$tmp/cert"
export R2_ACCESS_KEY_ID="$r2_key"
export R2_SECRET_ACCESS_KEY="$r2_secret"
export BENCH_OUT="$out_dir"
timeout 1200 python3 -I -B -u scripts/kind/bench.py "$address" "$name"
