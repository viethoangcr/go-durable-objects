#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-}
case "$mode" in
  single|multi|mixed|rolling|chat|editor|agents|failover) limit=720 ;;
  starter) exec ./scripts/test-starter.sh kind ;;
  swarm) exec ./scripts/test-starter.sh swarm ;;
  soak)
    export SOAK_SECONDS=${SOAK_SECONDS:-90}
    if [[ ! $SOAK_SECONDS =~ ^[1-9][0-9]{1,4}$ ]] || (( SOAK_SECONDS < 60 || SOAK_SECONDS > 86400 )); then
      echo "SOAK_SECONDS must be 60..86400" >&2
      exit 2
    fi
    limit=$((SOAK_SECONDS + 1200))
    ;;
  fleet)
    export SOAK_SECONDS=${SOAK_SECONDS:-300}
    case "$SOAK_SECONDS" in
      300|1800|86400) ;;
      *) echo "fleet SOAK_SECONDS must be 300, 1800 or 86400" >&2; exit 2 ;;
    esac
    limit=$((SOAK_SECONDS + 1800))
    DOCKER_ROOT=$(docker info --format '{{.DockerRootDir}}')
    [[ -n $DOCKER_ROOT ]]
    export DOCKER_ROOT
    export FREE_GIB=50
    if [[ $SOAK_SECONDS == 300 && ${GITHUB_ACTIONS:-} == true ]]; then export FREE_GIB=5; fi
    (( $(df -k --output=avail "$DOCKER_ROOT" | tail -1) >= FREE_GIB*1024*1024 )) ||
      { echo "need $FREE_GIB GiB free on Docker filesystem" >&2; exit 1; }
    ;;
  *) echo "usage: $0 single|multi|mixed|rolling|chat|editor|agents|starter|swarm|failover|soak|fleet" >&2; exit 2 ;;
esac
export KIND_EXPERIMENTAL_PROVIDER=docker
# shellcheck source=/dev/null
. scripts/kind/version
[[ $(kind version) == "kind $KIND_VERSION "* ]] || { echo "need kind $KIND_VERSION" >&2; exit 1; }
umask 077
name=godo-$(openssl rand -hex 10)
tmp=$(mktemp -d)
if [[ $mode == fleet ]]; then
  artifacts=$(mktemp -d "${SOAK_ARTIFACTS:-${TMPDIR:-/tmp}}/godo-fleet.XXXXXXXX")
  echo "Fleet evidence: $artifacts"
  exec 3>&1 4>&2
  exec > >(tee "$artifacts/run.log") 2>&1
  tee_pid=$!
fi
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
    for worker in "$name-worker"{,2,3}; do
      if [[ $(timeout 5 docker inspect -f '{{.State.Paused}}' "$worker" 2>/dev/null) == true ]]; then
        timeout 10 docker unpause "$worker"
      fi
    done
    if (( status != 0 )); then
      k get pods -o wide
      k get nodes -o wide
      k get events --sort-by=.lastTimestamp | tail -50
      k logs miniflare --tail=40
      k logs -l app=godo -c wait-storage --tail=20
      k logs -l app=godo --tail=60
      k logs -l app=godo --previous --tail=60
      if [[ -f $tmp/acks.tsv ]]; then tail "$tmp/acks.tsv"; fi
    fi
    timeout 90 kind delete cluster --name "$name" || status=1
  fi
  timeout 30 docker image rm "${images[@]}" >/dev/null 2>&1
  if [[ $mode == fleet ]]; then
    for file in "$tmp"/*.tsv; do
      if [[ -f $file ]]; then cp "$file" "$artifacts/" || status=1; fi
    done
    exec 1>&3 2>&4 3>&- 4>&-
    wait "$tee_pid" || { echo "Failed to save fleet log" >&2; status=1; }
    echo "Fleet exit: $status" >>"$artifacts/run.log" || status=1
    echo "Fleet exit: $status; evidence: $artifacts"
  fi
  rm -rf "$tmp"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

timeout 480 docker build -q -t "$app" .
# Without Kubernetes' fsGroup, the image itself must let any user write to /data.
timeout 30 docker run --rm --user 1000 -v /data --entrypoint mkdir "$app" /data/godo-cache
timeout 240 docker build -q -t "$fixture" scripts/r2
initial=$name
if [[ $mode == rolling ]]; then
  # Build the first commit that reads archived heartbeats (#200), with its own
  # pinned Dockerfile and modules. Older builds cannot run beside this one.
  previous=d56070549cbeebdf67af2579535b0646942f2d4b
  initial=$name-previous
  images+=("godo:$initial")
  echo "Building previous release from $previous"
  git archive "$previous" | timeout 480 docker build -q -t "godo:$initial" -
  [[ $(docker image inspect -f '{{.Id}}' "$app") != "$(docker image inspect -f '{{.Id}}' "godo:$initial")" ]]
  export CURRENT_IMAGE=$app PREVIOUS_IMAGE=godo:$initial
fi
clusters=$(timeout 30 kind get clusters)
if grep -Fxq "$name" <<<"$clusters"; then exit 1; fi
cp scripts/kind/cluster.yaml "$tmp/cluster.yaml"
base=$mode
if [[ $mode != single ]]; then
  base=multi
  for _ in 1 2 3; do
    echo '  - role: worker' >>"$tmp/cluster.yaml"
    grep 'image: kindest/node:' scripts/kind/cluster.yaml >>"$tmp/cluster.yaml"
    if [[ $mode == fleet ]]; then
      cat >>"$tmp/cluster.yaml" <<'EOF'
    extraPortMappings:
      - {containerPort: 8080, hostPort: 0, listenAddress: "127.0.0.1"}
      - {containerPort: 9090, hostPort: 0, listenAddress: "127.0.0.1"}
EOF
    fi
  done
  if [[ $mode == agents ]]; then
    timeout 180 go build -o "$tmp/acp" ./examples/agents/cmd/acp
  else
    timeout 180 go build -o "$tmp/" ./scripts/kind/probe ./scripts/kind/checkhistory
  fi
  if [[ $mode == multi ]]; then
    CGO_ENABLED=0 timeout 180 go build -o "$tmp/balance" ./scripts/kind/balance
  fi
fi
owned=true
timeout 240 kind create cluster --name "$name" --config "$tmp/cluster.yaml" --wait 120s
timeout 180 kind load docker-image --name "$name" "${images[@]}"
node=$name-control-plane
address=$(timeout 10 docker port "$node" 30080/tcp)
[[ $address == 127.0.0.1:* ]]

openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=miniflare \
  -addext subjectAltName=DNS:miniflare -keyout "$tmp/key" -out "$tmp/cert" 2>/dev/null
k create secret tls fixture-tls --key="$tmp/key" --cert="$tmp/cert"
k create configmap fixture-ca --from-file=ca.crt="$tmp/cert"
cat >"$tmp/env" <<EOF
R2_ACCESS_KEY_ID=$(openssl rand -hex 16)
R2_SECRET_ACCESS_KEY=$(openssl rand -hex 32)
R2_ENDPOINT=https://miniflare:8443/cdn-cgi/local/r2/s3/
BUCKET_URL=r2://proof-bucket/$name
EOF
if [[ $mode != single ]]; then
  echo 'DISTRIBUTED=1' >>"$tmp/env"
  openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=godo-peers \
    -addext subjectAltName=DNS:godo-peers -keyout "$tmp/tls.key" -out "$tmp/tls.crt" 2>/dev/null
  cp "$tmp/tls.crt" "$tmp/ca.crt"
  k create secret generic godo-peer --from-file="$tmp/tls.key" --from-file="$tmp/tls.crt" --from-file="$tmp/ca.crt"
fi
k create secret generic godo-r2 --from-env-file="$tmp/env"
sed "s/miniflare:fixture/$fixture/" scripts/kind/storage.yaml >"$tmp/storage.yaml"
if [[ $mode == fleet ]]; then
  sed -i '/^      imagePullPolicy:/a\      resources: {requests: {cpu: 250m}, limits: {cpu: "2"}}' "$tmp/storage.yaml"
fi
k apply -f "$tmp/storage.yaml"
k wait --for=condition=Ready pod/miniflare --timeout=90s
if [[ $mode == multi ]]; then
  k exec -i miniflare -- sh -ec 'cat >/tmp/balance && chmod 700 /tmp/balance' <"$tmp/balance"
fi

cp "deploy/$base.yaml" "$tmp/base.yaml"
cp scripts/kind/single.yaml "$tmp/patch.yaml"
# Default kind suites (failover, chat, editor, agents) run on the shipping
# default stack (v2 journal + inline, LEASE_BOUNDED_READS=1,
# EVICTION_POLICY=adaptive). Override only what specific suites assert:
# - single: keeps LEASE_BOUNDED_READS=1, pins static eviction for churn() 429/25s sweeps.
# - rolling/multi/mixed/soak/fleet: pin LEASE_BOUNDED_READS=0, static for
#   block-GET warm read checks, and fixed static idle-close sweeps.
case "$mode" in
  single)
    sed -i '/ALARMS_ENABLED/a\            - {name: EVICTION_POLICY, value: "static"}' "$tmp/patch.yaml"
    ;;
  rolling|multi|mixed|soak|fleet)
    sed -i '/ALARMS_ENABLED/a\            - {name: LEASE_BOUNDED_READS, value: "0"}\n            - {name: EVICTION_POLICY, value: "static"}' "$tmp/patch.yaml"
    ;;
esac
if [[ $mode == fleet ]]; then
  sed -i 's/limits: {memory:/limits: {cpu: "1", memory:/' "$tmp/base.yaml"
  # Exactly one replica per worker. Target that pod without an API-server tunnel.
  sed -i -E 's/containerPort: (8080|9090)}/containerPort: \1, hostPort: \1}/' "$tmp/base.yaml"
elif [[ $mode != single ]]; then
  sed -i 's/DELAY_S, value: "5"/DELAY_S, value: "120"/' "$tmp/patch.yaml"
fi
if [[ $mode == multi || $mode == rolling ]]; then
  # multi: any write makes an actor due for compaction. The next maintenance tick
  # stages a snapshot and the write after that installs it.
  # rolling: only the second segment after a snapshot does. An idle actor can then
  # keep one segment, without a staged snapshot that its release would install.
  objects=$([[ $mode == rolling ]] && echo 3 || echo 1)
  sed -i '/{name: LEASE_BOUNDED_READS,/a\            - {name: COMPACTION_MIN_OBJECTS, value: "'"$objects"'"}' "$tmp/patch.yaml"
  if [[ $mode == multi ]]; then # exports an earlier TXID
    sed -i '/{name: LEASE_BOUNDED_READS,/a\            - {name: PITR_WINDOW_DAYS, value: "1"}' "$tmp/patch.yaml"
  fi
fi
if [[ $mode == mixed ]]; then
  sed -i 's/replicas: 3/replicas: 2/' "$tmp/base.yaml"
fi
cat >"$tmp/kustomization.yaml" <<EOF
resources: [base.yaml]
images:
  - name: godo
    newTag: $initial
  - name: miniflare
    newTag: $name
patches:
  - path: patch.yaml
    target: {kind: Deployment, name: godo}
EOF
k apply -k "$tmp"
k rollout status deployment/godo --timeout=90s
export KIND_MODE=$mode
if [[ $mode == fleet || $mode == chat || $mode == editor || $mode == agents || $mode == rolling || $mode == failover ]]; then base=$mode; fi
timeout "$limit" python3 -I -B -u "scripts/kind/$base.py" "$address" "$node" "$tmp/acks.tsv"
