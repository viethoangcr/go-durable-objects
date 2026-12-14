#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-}
case "$mode" in
  single) ;;
  *) echo "usage: $0 single" >&2; exit 2 ;;
esac
export KIND_EXPERIMENTAL_PROVIDER=docker
[[ $(kind version) == 'kind v0.33.0 '* ]] || { echo 'need kind v0.33.0' >&2; exit 1; }
umask 077
name=godo-$(openssl rand -hex 10)
tmp=$(mktemp -d)
export KUBECONFIG="$tmp/kubeconfig"
owned=false
app=godo:$name
fixture=miniflare:$name
k() { timeout 120 kubectl --context "kind-$name" "$@"; }
cleanup() {
  status=$?
  set +e
  if $owned; then
    if (( status != 0 )); then
      k get pods -o wide
      k get events --sort-by=.lastTimestamp | tail -50
      k logs miniflare --tail=40
      k logs -l app=godo -c wait-storage --tail=20
      k logs -l app=godo --tail=60
      k logs -l app=godo --previous --tail=60
      if [[ -f $tmp/acks.tsv ]]; then tail "$tmp/acks.tsv"; fi
    fi
    timeout 90 kind delete cluster --name "$name" || status=1
  fi
  timeout 30 docker image rm "$app" "$fixture" >/dev/null 2>&1
  rm -rf "$tmp"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

timeout 480 docker build -q -t "$app" .
timeout 240 docker build -q -t "$fixture" scripts/r2
clusters=$(timeout 30 kind get clusters)
if grep -Fxq "$name" <<<"$clusters"; then exit 1; fi
owned=true
timeout 240 kind create cluster --name "$name" --config scripts/kind/cluster.yaml --wait 120s
timeout 180 kind load docker-image --name "$name" "$app" "$fixture"
node=$name-control-plane
address=$(timeout 10 docker port "$node" 30080/tcp)
[[ $address == 127.0.0.1:* ]]

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=miniflare \
  -addext subjectAltName=DNS:miniflare -keyout "$tmp/key" -out "$tmp/cert" 2>/dev/null
k create secret tls fixture-tls --key="$tmp/key" --cert="$tmp/cert"
k create configmap fixture-ca --from-file=ca.crt="$tmp/cert"
cat >"$tmp/env" <<EOF
R2_ACCESS_KEY_ID=$(openssl rand -hex 16)
R2_SECRET_ACCESS_KEY=$(openssl rand -hex 32)
R2_ENDPOINT=https://miniflare:8443/cdn-cgi/local/r2/s3/
BUCKET_URL=r2://proof-bucket/$name
EOF
k create secret generic godo-r2 --from-env-file="$tmp/env"
sed "s/miniflare:fixture/$fixture/" scripts/kind/storage.yaml | k apply -f -
k wait --for=condition=Ready pod/miniflare --timeout=90s

cp "deploy/$mode.yaml" "$tmp/base.yaml"
cp "scripts/kind/$mode.yaml" "$tmp/patch.yaml"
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
k rollout status deployment/godo --timeout=90s
timeout 600 python3 -I -u "scripts/kind/$mode.py" "$address" "$node" "$tmp/acks.tsv"
