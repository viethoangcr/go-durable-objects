# Kubernetes Deployment

`godo` runs on Kubernetes with **no StatefulSet or PersistentVolumeClaim**—each
pod keeps a disposable SQLite cache on an `emptyDir` while durable state and
ownership live in object storage.

These manifests deploy the bundled demo image
(`ghcr.io/viethoangcr/go-durable-objects:<version>`), which has only sample actors.
Use it to try and test `godo`. For your own app, build an image with your actors
from the [starter application](starter.md). For rollouts, metrics, and incident
handling, see [Operations](../operations/operations.md). Without Kubernetes, see
[Docker Compose and Swarm](docker.md).

## Ports & Services at a glance

| Manifest | Mode | Client HTTP | Client gRPC | Peer mTLS gRPC | Health & `/metrics` | Services |
| --- | --- | :---: | :---: | :---: | :---: | --- |
| [`deploy/single.yaml`](../../deploy/single.yaml) | 1 pod (`Recreate`) | `:8080` | `:9090` | none | `:7000` | `godo` (ClusterIP) |
| [`deploy/multi.yaml`](../../deploy/multi.yaml) | 3+ pods (`RollingUpdate`) | `:8080` | `:9090` | `:7000` | `:7001` | `godo` (ClusterIP), `godo-grpc` (headless), `godo-peers` (headless) |

> **Critical operator rules:**
> - **Never** run `single.yaml` and `multi.yaml` against the same bucket prefix.
> - **Never** delete `meta/nodes/*.json` or `meta/dead/*.json` heartbeat records from object storage
>   (an actor whose last owner's heartbeat is missing cannot be taken over).
> - **Never** add `preStop: sleep 15` to `godo` pods (`godo` already waits 15 s
>   after cordoning on `SIGTERM`; adding `preStop` double-waits and cuts into
>   `terminationGracePeriodSeconds`).
> - **Never** fail `/ready` to shed load (peers still discover the pod via
>   `meta/nodes/`; `godo`'s built-in pressure ladder handles spillover).

## Secrets setup

Both manifests expect a `godo-r2` Secret containing your object-storage settings
(R2, S3, or Azure Blob—see [storage](storage.md#provider-setup) and
[configuration](../reference/configuration.md)):

```sh
kubectl create secret generic godo-r2 \
  --from-literal=BUCKET_URL='r2://my-bucket/cluster' \
  --from-literal=R2_ENDPOINT='https://<account-id>.r2.cloudflarestorage.com' \
  --from-literal=R2_ACCESS_KEY_ID='...' \
  --from-literal=R2_SECRET_ACCESS_KEY='...'
```

Multi-replica deployments also need a `godo-peer` TLS Secret (`ca.crt`,
`tls.crt`, `tls.key`) from a dedicated CA, valid for both **client and server
auth** with DNS SAN `godo-peers`:

```sh
dir=$(mktemp -d)
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj '/CN=godo-ca' \
  -keyout "$dir/ca.key" -out "$dir/ca.crt"
openssl req -newkey rsa:2048 -nodes -subj '/CN=godo-peers' \
  -addext 'subjectAltName=DNS:godo-peers' \
  -keyout "$dir/tls.key" -out "$dir/tls.csr"
openssl x509 -req -in "$dir/tls.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
  -CAcreateserial -days 365 -out "$dir/tls.crt" \
  -extfile <(printf 'subjectAltName=DNS:godo-peers\nextendedKeyUsage=serverAuth,clientAuth\n')
kubectl create secret generic godo-peer \
  --from-file=ca.crt="$dir/ca.crt" --from-file=tls.crt="$dir/tls.crt" --from-file=tls.key="$dir/tls.key"
rm -rf "$dir" # back up ca.key securely if you plan to rotate leaf certs
```

Pods read these files again for every new peer connection, so renewing `tls.crt` and
`tls.key` in the Secret needs no restart. Renew them before they expire: Kubernetes can
take a minute or more to update the files. If a file cannot be read or the key does not
match, a pod keeps the last good ones and logs `peer certificate not reloaded`. A valid
certificate from the wrong CA is used, and new peer connections then fail. To replace the
CA, first add the new one to `ca.crt`, then renew the certificates, then remove the old
one. Wait before each next step until every pod has the updated files.

## Single replica on Kubernetes

Build a local image (`docker build -t godo:single .`) or substitute the
published GHCR image in [`deploy/single.yaml`](../../deploy/single.yaml), create
the `godo-r2` Secret, and apply:

```sh
kubectl apply -f deploy/single.yaml
```

The container runs `-pod` as non-root, owns `/data/godo-cache` on a disk-backed
`emptyDir` (cleared on every boot so replacements start clean), and reports
`:7000/ready` once storage probes and lease registration pass. `Recreate` incurs
brief downtime on restarts; use `multi.yaml` for high availability.

## Multiple replicas

Build and tag the same Dockerfile as `godo:multi` (`docker build -t godo:multi .`,
or use the published GHCR image), create `godo-r2` and `godo-peer`, and apply a
**fresh** deployment:

```sh
kubectl apply -f deploy/multi.yaml
```

`multi.yaml` injects `POD_IP` via the downward API to enable peer routing,
exposes plaintext HTTP/gRPC on `godo` (`:8080`/`:9090`, keep behind trusted
networks), publishes ready pod IPs on headless `godo-grpc` (for client-side gRPC
`round_robin` via `dns:///godo-grpc:9090`), and restricts peer mTLS `:7000`
(`godo-peers`) via `NetworkPolicy` (requires an enforcing CNI). Spread pods
across worker nodes with capacity for a rolling surge.

## Optional actor-sticky routing (REST & gRPC)

Sticky routing is **optional** (not needed for correctness—`godo` always forwards
to the true owner), but eliminates `(N - 1) / N` extra mTLS hops and proxy
stream legs on hot or stream-heavy clusters. Do **not** use
`Service.spec.sessionAffinity: ClientIP`—it pins by client IP instead of actor
ID and breaks load balancing for gateways.

1. **Send `x-actor-key: <namespace>/<actor_id>`:**
   - **HTTP / WebSocket (`:8080`):** Attach `x-actor-key` (percent-encoded like
     the [Go client](clients.md#plan-capacity)), or configure the proxy to hash
     only the namespace and actor ID segments (never the full URI with method or
     `/ws`).
   - **gRPC (`:9090`):** Attach gRPC metadata `x-actor-key: <namespace>/<actor_id>`
     so L7 proxies (Envoy `MAGLEV`/`RING_HASH`, NGINX, Gateway API) can hash on
     HTTP/2 headers.
2. **Align cold placement (`STICKY_LOCAL_PLACEMENT=1`):** Makes healthy,
   non-cordoned, non-saturated pods claim cold actors locally so proxy hashing
   matches actor ownership. Warm owners and failover remain authoritative.

See [`deploy/sticky-ingress.yaml`](../../deploy/sticky-ingress.yaml) for NGINX
Ingress and Envoy gRPC examples.

## Autoscaling (HPA v2 / KEDA) & pressure-aware spillover

[`deploy/hpa.yaml`](../../deploy/hpa.yaml) provides a starter HPA v2 and
commented KEDA `ScaledObject` + `PodDisruptionBudget` templates (use KEDA *in
place of* the standalone HPA, and **replace**—do not coexist with—`multi.yaml`'s
`minAvailable: 2` PDB when adopting `maxUnavailable: 1` above 3 replicas).

- **Scale down one pod at a time:** Use `scaleDown.stabilizationWindowSeconds: 600`
  and `policies: [{type: Pods, value: 1, periodSeconds: 120}]` (`selectPolicy: Min`,
  strictly longer than `terminationGracePeriodSeconds: 100`) to avoid
  simultaneous drains.
- **Scale on `max(...)` pressure, not average CPU:** Live actors stay pinned to
  existing pods on scale-up, diluting average CPU. Scale on
  `max(godo_pressure_score{dimension="composite"}) >= 0.65` from `:7001/metrics`.
- **Automatic spillover:** Under `BandScarce` / `BandCritical` (`>= 0.75`), pods
  reject new cold placements (`epoch == 0`) with `x-node-saturated: 1`; peers
  cache that backoff for `10s` and route cold actors elsewhere while warm owners
  continue normally.
- **Faster idle shedding (optional):** Non-static eviction keeps idle actors
  resident for 60 m when abundant; set `EVICTION_ABUNDANT_EVICT_AGE_S` (e.g.,
  `300–900`) if you want faster shedding on elastic clusters.

## Cluster internals (leases, routing & drain)

- **Discovery & leases:** Pods list `meta/nodes/` every `TTL/6` (~26,000 rounds
  per pod per day at default `LEASE_TTL_S=20`, 1 `LIST` per 1,000 keys; each
  boot advertises its 128-bit ID, address, binary version, and per-namespace
  schema capabilities). Heartbeat validity is measured from the **start** of
  each `PUT` using the local monotonic clock: at `TTL=20s`, admission closes at
  `14s` and the standalone binary calls `os.Exit(1)` at `15s` (embedded apps
  never exit; they surface `durable.ErrFenced`).
- **Routing & peer pools:** Cold placement uses rendezvous hashing (or local
  claim when `STICKY_LOCAL_PLACEMENT=1`). Routes cache for `30s` (up to `65,536`
  entries). Each peer uses TLS 1.3 mTLS with 1 control connection + 4
  FNV-1a-sharded stream connections, up to `64` stream peer pools per pod (only
  relevant above ~65 pods including rollout surge). Pre-dispatch rejections retry
  up to 4 times within `30s`; ambiguous errors retry only for `Retryable`
  methods.
- **Graceful drain (`SIGTERM`):**
  1. `t = 0s`: Cordons locally and writes `meta/nodes/<boot>.cordoned` for a
     `15s` endpoint-removal wait while warm actors keep serving.
  2. Staggers stream disconnects over `5s` and closes public listeners.
  3. Writes `.draining`, releases resident actors hottest-first (up to 32 in
     parallel), and sends best-effort `Handoff` RPCs (5 s wait, preferring newer
     binaries and higher schema versions). `minReadySeconds: 25` spaces rolling
     replacements.
- **Demo schema flag (`COUNTER_SCHEMA`):** `1` (default) or `2` toggles the
  bundled `counter` demo's migration set independently of the server's `v3`
  cluster binary marker. Keep a schema-2 pool running while migrated actors
  exist.
