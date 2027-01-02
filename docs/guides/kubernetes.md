# Kubernetes deployment

`godo` runs on Kubernetes without a `StatefulSet` or `PersistentVolumeClaim`. Each pod keeps a disposable SQLite cache on an `emptyDir` volume while durable state and ownership live in object storage.

The manifests in `deploy/` deploy the bundled demo image (`ghcr.io/viethoangcr/go-durable-objects:<version>`), which includes only sample actors. Use it to evaluate and test `godo`. For your own service, build an image with your actors from the [starter application](starter.md). For rollouts, metrics, and incident handling, see [operations](../operations/operations.md). If you are deploying without Kubernetes, see [Docker Compose and Swarm](docker.md).

## Ports and services at a glance

| Manifest | Mode | Client HTTP | Client gRPC | Peer mTLS gRPC | Health and `/metrics` | Services |
| --- | --- | :---: | :---: | :---: | :---: | --- |
| [`deploy/single.yaml`](../../deploy/single.yaml) | 1 pod (`Recreate`) | `:8080` | `:9090` | none | `:7000` | `godo` (ClusterIP) |
| [`deploy/multi.yaml`](../../deploy/multi.yaml) | 3 or more pods (`RollingUpdate`) | `:8080` | `:9090` | `:7000` | `:7001` | `godo` (ClusterIP), `godo-grpc` (headless), `godo-peers` (headless) |

> **Operator rules:**
> - Never run `single.yaml` and `multi.yaml` against the same bucket prefix.
> - Never delete `meta/nodes/*.json` or `meta/dead/*.json` heartbeat records from object storage. An actor whose last owner's heartbeat is missing cannot be taken over.
> - Never add `preStop: sleep 15` to `godo` pods. `godo` already waits 15 seconds after cordoning on `SIGTERM`, so adding `preStop` double-waits and cuts into `terminationGracePeriodSeconds`.
> - Never fail `/ready` to shed load. Peers still discover the pod through `meta/nodes/`, and `godo`'s built-in pressure ladder handles spillover.

## Secrets setup

Both manifests expect a `godo-r2` Secret containing your object-storage settings for R2, S3, or Azure Blob (see [provider setup](storage.md#provider-setup) and [configuration](../reference/configuration.md)):

```sh
kubectl create secret generic godo-r2 \
  --from-literal=BUCKET_URL='r2://my-bucket/cluster' \
  --from-literal=R2_ENDPOINT='https://<account-id>.r2.cloudflarestorage.com' \
  --from-literal=R2_ACCESS_KEY_ID='...' \
  --from-literal=R2_SECRET_ACCESS_KEY='...'
```

Multi-replica deployments also need a `godo-peer` TLS Secret (`ca.crt`, `tls.crt`, and `tls.key`) from a dedicated CA, valid for both client and server authentication with DNS SAN `godo-peers`:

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

Pods reload these files for every new peer connection, so renewing `tls.crt` and `tls.key` in the Secret needs no restart. Renew them before they expire because Kubernetes can take a minute or more to update mounted Secret files. If a file cannot be read or the key does not match, a pod keeps the last valid files and logs `peer certificate not reloaded`. A valid certificate from the wrong CA is accepted on reload, and new peer connections then fail. To replace the CA, first add the new CA to `ca.crt`, then renew the leaf certificates, and finally remove the old CA. Wait between steps until every pod has the updated files.

## Single replica on Kubernetes

Build a local image (`docker build -t godo:single .`) or substitute the published GHCR image in [`deploy/single.yaml`](../../deploy/single.yaml), create the `godo-r2` Secret, and apply the manifest:

```sh
kubectl apply -f deploy/single.yaml
```

The container runs `-pod` as non-root, owns `/data/godo-cache` on a disk-backed `emptyDir` (cleared on every boot so replacements start clean), and reports `:7000/ready` once storage probes and lease registration pass. `Recreate` causes brief downtime on restarts. Use `multi.yaml` for high availability.

## Multiple replicas

Build and tag the same Dockerfile as `godo:multi` (`docker build -t godo:multi .`, or use the published GHCR image), create `godo-r2` and `godo-peer`, and apply a fresh deployment:

```sh
kubectl apply -f deploy/multi.yaml
```

`multi.yaml` injects `POD_IP` through the downward API to enable peer routing, exposes plaintext HTTP (`:8080`) and gRPC (`:9090`) on the `godo` Service (keep it behind trusted networks), publishes ready pod IPs on headless `godo-grpc` (for client-side gRPC `round_robin` through `dns:///godo-grpc:9090`), and restricts peer mTLS on `:7000` (`godo-peers`) with a `NetworkPolicy` (which requires an enforcing CNI). Spread pods across worker nodes with enough spare capacity for a rolling surge.

## Optional actor-sticky routing (REST and gRPC)

Sticky routing is optional. `godo` is always correct without it because any pod forwards requests to the true owner. On hot or stream-heavy clusters, sticky routing eliminates `(N - 1) / N` extra mTLS hops and proxy stream legs. Do not use `Service.spec.sessionAffinity: ClientIP`: it pins by client IP instead of actor ID and breaks load balancing behind gateways.

1. **Send `x-actor-key: <namespace>/<actor_id>`:**
   - **HTTP and WebSocket (`:8080`):** Attach `x-actor-key` (percent-encoded like the [Go client](clients.md#plan-capacity)), or configure the proxy to hash only the namespace and actor ID path segments (never the full URI with method or `/ws`).
   - **gRPC (`:9090`):** Attach gRPC metadata `x-actor-key: <namespace>/<actor_id>` so L7 proxies (Envoy `MAGLEV` or `RING_HASH`, NGINX, or Gateway API) can hash on HTTP/2 headers.
2. **Align cold placement (`STICKY_LOCAL_PLACEMENT=1`):** Healthy, non-cordoned, non-saturated pods claim cold actors locally so proxy hashing matches actor ownership. Warm owners and failover remain authoritative.

See [`deploy/sticky-ingress.yaml`](../../deploy/sticky-ingress.yaml) for NGINX Ingress and Envoy gRPC examples.

## Autoscaling (HPA v2 and KEDA) and pressure-aware spillover

[`deploy/hpa.yaml`](../../deploy/hpa.yaml) provides a starter HPA v2 manifest along with commented KEDA `ScaledObject` and `PodDisruptionBudget` templates. Use KEDA instead of the standalone HPA. If you adopt `maxUnavailable: 1` above 3 replicas, replace `multi.yaml`'s `minAvailable: 2` PDB rather than running both together.

- **Scale down one pod at a time:** Set `scaleDown.stabilizationWindowSeconds: 600` and `policies: [{type: Pods, value: 1, periodSeconds: 120}]` with `selectPolicy: Min`. The 120-second period is strictly longer than `terminationGracePeriodSeconds: 100`, preventing simultaneous drains.
- **Scale on `max(...)` pressure, not average CPU:** Live actors stay pinned to existing pods during scale-up, which dilutes average CPU. Scale on `max(godo_pressure_score{dimension="composite"}) >= 0.65` from `:7001/metrics`.
- **Automatic spillover:** Under `BandScarce` or `BandCritical` (`>= 0.75`), pods reject new cold placements (`epoch == 0`) with `x-node-saturated: 1`. Peers cache that backoff for 10 seconds and route cold actors elsewhere while warm owners keep serving normally.
- **Faster idle shedding (optional):** Adaptive eviction keeps idle actors resident for 60 minutes when resources are abundant. Set `EVICTION_ABUNDANT_EVICT_AGE_S` (for example, `300` to `900`) if you want faster shedding on elastic clusters.

## Cluster internals (leases, routing, and drain)

- **Discovery and leases:** Pods list `meta/nodes/` every `TTL/6` (about 26,000 rounds per pod per day at default `LEASE_TTL_S=20`, at 1 `LIST` per 1,000 keys). Each boot advertises its 128-bit ID, address, binary version, and per-namespace schema capabilities. Heartbeat validity is measured from the start of each `PUT` using the local monotonic clock. At `TTL=20s`, admission closes at 14 seconds and the standalone binary calls `os.Exit(1)` at 15 seconds. Embedded apps never exit; they return `durable.ErrFenced`.
- **Routing and peer pools:** Cold placement uses rendezvous hashing (or local claim when `STICKY_LOCAL_PLACEMENT=1`). Routes cache for 30 seconds (up to 65,536 entries). Each peer uses TLS 1.3 mTLS with 1 control connection and 4 FNV-1a-sharded stream connections, up to 64 stream peer pools per pod (only relevant above about 65 pods including rollout surge). Pre-dispatch rejections retry up to 4 times within 30 seconds. Ambiguous errors retry only for `Retryable` methods.
- **Graceful drain (`SIGTERM`):**
  1. At `t = 0s`, the pod cordons locally and writes `meta/nodes/<boot>.cordoned` for a 15-second endpoint-removal wait while warm actors keep serving.
  2. It staggers stream disconnects over 5 seconds and closes public listeners.
  3. It writes `.draining`, releases resident actors hottest-first (up to 32 in parallel), and sends best-effort `Handoff` RPCs (5-second wait, preferring newer binaries and higher schema versions). `minReadySeconds: 25` spaces rolling replacements.
- **Demo schema flag (`COUNTER_SCHEMA`):** Setting `1` (default) or `2` toggles the bundled `counter` demo's migration set independently of the server's `v3` cluster binary marker. Keep a schema-2 pool running while migrated actors exist.
