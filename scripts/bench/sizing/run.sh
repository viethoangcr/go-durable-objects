#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."

export KIND_EXPERIMENTAL_PROVIDER=docker

usage() {
  cat <<'EOF'
Usage: ./scripts/bench/sizing/run.sh [options] [-- <matrix.py args>]

Provisions a disposable 1-control-plane + 6-worker kind cluster with the
64-shard gos3mock S3 mock, runs the deployment sizing & scaling matrix, and
tears down the cluster and temporary Docker images on exit.

Options:
  --out <path>          Output JSON path (default: scripts/bench/sizing/results/<date>-<commit>.json)
  --workers <n>         Number of kind worker nodes (default: 6; must cover max replicas)
  --topologies <csv>    Subset of topology names to run (forwarded to matrix.py)
  --workloads <csv>     Subset of workload names to run (forwarded to matrix.py)
  --resume              Resume into an existing --out JSON file
  --no-pprof            Skip 8s live pprof collection
  --list                List configured topologies and workloads without creating a cluster
  -h, --help            Show this help
EOF
}

commit=$(git rev-parse --short HEAD 2>/dev/null || echo "unknown")
date_tag=$(date +%Y-%m-%d)
out_path="scripts/bench/sizing/results/${date_tag}-${commit}.json"
workers=6
list_only=false
matrix_args=()

while (( $# > 0 )); do
  case "$1" in
    --out) out_path=$2; shift 2 ;;
    --workers) workers=$2; shift 2 ;;
    --topologies|--workloads) matrix_args+=("$1" "$2"); shift 2 ;;
    --resume|--no-pprof) matrix_args+=("$1"); shift ;;
    --list) list_only=true; shift ;;
    --) shift; matrix_args+=("$@"); break ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if $list_only; then
  python3 -B scripts/bench/sizing/matrix.py --list
  exit 0
fi

# shellcheck source=/dev/null
. scripts/kind/version
[[ $(kind version) == "kind $KIND_VERSION "* ]] || { echo "need kind $KIND_VERSION" >&2; exit 1; }
if (( workers < 1 )); then echo '--workers must be >= 1' >&2; exit 2; fi

umask 077
name=godo-sizing-$(openssl rand -hex 3)
tmp=$(mktemp -d)
export KUBECONFIG="$tmp/kubeconfig"
owned=false
app=godo:$name
mock=gos3mock:$name
images=("$app" "$mock")

k() { timeout 120 kubectl --kubeconfig "$KUBECONFIG" --context "kind-$name" "$@"; }

cleanup() {
  status=$?
  set +e
  if $owned; then
    if (( status != 0 )); then
      k get pods -o wide
      k get events --sort-by=.lastTimestamp | tail -40
    fi
    timeout 120 kind delete cluster --name "$name" || status=1
  fi
  timeout 30 docker image rm "${images[@]}" >/dev/null 2>&1
  rm -rf "$tmp"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

echo "Building $app, $mock, and loadgen (commit=$commit)..."
timeout 480 docker build -q -t "$app" .
timeout 240 docker build -q -t "$mock" scripts/bench/gos3mock
CGO_ENABLED=0 timeout 180 go build -o "$tmp/loadgen" ./scripts/bench/loadgen

cp scripts/kind/cluster.yaml "$tmp/cluster.yaml"
for _ in $(seq 1 "$workers"); do
  echo '  - role: worker' >>"$tmp/cluster.yaml"
  grep 'image: kindest/node:' scripts/kind/cluster.yaml >>"$tmp/cluster.yaml"
done

owned=true
timeout 300 kind create cluster --name "$name" --config "$tmp/cluster.yaml" --wait 180s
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
BUCKET_URL=r2://proof-bucket/$name-init
DISTRIBUTED=1
EOF
openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=godo-peers \
  -addext subjectAltName=DNS:godo-peers -keyout "$tmp/tls.key" -out "$tmp/tls.crt" 2>/dev/null
cp "$tmp/tls.crt" "$tmp/ca.crt"
k create secret generic godo-peer --from-file="$tmp/tls.key" --from-file="$tmp/tls.crt" --from-file="$tmp/ca.crt"
k create secret generic godo-r2 --from-env-file="$tmp/env"

sed "s|miniflare:fixture|$mock|" scripts/kind/storage.yaml >"$tmp/storage.yaml"
k apply -f "$tmp/storage.yaml"
k apply -f - <<'EOF'
apiVersion: v1
kind: Service
metadata:
  name: godo
spec:
  selector: {app: godo}
  ports:
    - {name: http, port: 8080, targetPort: http}
    - {name: grpc, port: 9090, targetPort: grpc}
---
apiVersion: v1
kind: Service
metadata:
  name: godo-grpc
spec:
  clusterIP: None
  selector: {app: godo}
  ports:
    - {name: grpc, port: 9090, targetPort: grpc}
---
apiVersion: v1
kind: Service
metadata:
  name: godo-peers
spec:
  clusterIP: None
  selector: {app: godo}
  ports:
    - {name: peer, port: 7000, targetPort: peer}
EOF

k wait --for=condition=Ready pod/miniflare --timeout=90s
k wait --for=condition=Ready nodes --all --timeout=120s

python3 - "$tmp/cluster_env.json" "$name" "$KUBECONFIG" "$address" "$tmp/loadgen" "$app" "$commit" <<'PY'
import json, sys
out, name, kubeconfig, addr, loadgen, godo_image, commit = sys.argv[1:]
with open(out, "w", encoding="utf-8") as f:
    json.dump({
        "cluster_name": name,
        "kube_ctx": f"kind-{name}",
        "kubeconfig": kubeconfig,
        "address": addr,
        "loadgen_bin": loadgen,
        "godo_image": godo_image,
        "commit": commit,
    }, f, indent=2)
PY

echo "Running deployment sizing matrix -> $out_path"
python3 -B -u scripts/bench/sizing/matrix.py \
  --cluster-env "$tmp/cluster_env.json" \
  --out "$out_path" \
  "${matrix_args[@]}"
