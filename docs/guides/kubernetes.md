# Kubernetes deployment

For rollout order, alarms, telemetry and incident response, see
[operations](../operations/operations.md). For the reproducible kind test suites, see
[testing](testing.md). These manifests run the bundled examples; to deploy your own
image, start from the [starter application](starter.md).

## Single replica on Kubernetes

Build `docker build -t godo:single .` and load the image on the node (or
substitute the published image in [deploy/single.yaml](../../deploy/single.yaml)).
Create a `godo-r2` Secret in the same namespace containing the bucket settings
from [object storage and recovery](storage.md) (R2, Amazon S3, or Azure Blob —
see [configuration](../reference/configuration.md)), then `kubectl apply -f deploy/single.yaml`. The
container runs `-pod` as a non-root user, exposes plaintext HTTP and gRPC via a
ClusterIP, and checks `:7000/ready` after the signed probe and lease
registration. Restrict access to trusted clients. SIGTERM makes the pod unready
and drains accepted work before releasing ownership. `Recreate` intentionally
incurs downtime; use the separate multi-replica manifest to scale out.

The pod exclusively owns `/data/godo-cache` on a disk-backed `emptyDir`.
Every `-pod` boot removes that subtree before accepting work, even when
Kubernetes preserves the volume across a crash. A replacement starts empty.
Both paths recover on demand using a fresh boot identity. Outside pod mode,
the CLI binds loopback and creates temporary directories in `TMPDIR`.

## Multiple replicas

Start a **new** deployment with [deploy/multi.yaml](../../deploy/multi.yaml),
the `godo:multi` image, and the same R2 settings on every pod. The manifest
uses the downward API (`POD_IP`) to enable routing. Mount a `godo-peer`
Secret containing `tls.crt`, `tls.key` and `ca.crt`. Use a CA dedicated
to this cluster and a certificate valid for both client and server auth
with DNS SAN `godo-peers`. Rotate by rolling the pods with overlapping
trust roots. Only trusted clients should reach plaintext ports 8080/9090.
`godo` is the ClusterIP Service for HTTP and public gRPC. For client-side
gRPC balancing, use `dns:///godo-grpc:9090` in the same namespace with
`round_robin` (in Go, import `google.golang.org/grpc/balancer/roundrobin`
and pass `{"loadBalancingConfig":[{"round_robin":{}}]}` to
`grpc.WithDefaultServiceConfig`).
That headless Service publishes ready pod IPs, not ownership records.
The separate headless `godo-peers` exposes peer gRPC on 7000; the NetworkPolicy permits
only same-namespace `app=godo` peers there (requires an enforcing CNI).
HTTP readiness is separate on 7001. The PDB covers voluntary disruptions.
Spread replicas across workers with enough capacity for a rolling surge.

### Discovery and leases

* Discovery lists `meta/nodes/` every TTL/6. Each boot publishes a new
  128-bit ID, immutable address and counter schema capability. LIST times
  only filter placement candidates; skew can delay routing, never justify a
  takeover. LIST discovers immutable `<boot>.cordoned` and `<boot>.draining`
  notices. Cordon excludes a boot from new placements and handoffs without
  blocking pinned owners. A definite cold rejection due to cordon, drain, or
  saturation updates placement eligibility from its trailer and retries
  without the ordinary backoff.
* Distributed `godo` charges each successful heartbeat from the **start** of
  its PUT. With TTL 20s (allowed 15–60s), admission closes at 14s and a
  separate goroutine calls `os.Exit(1)` at 15s (TTL minus 6s and 5s).
  The 5s reserve includes a 4s safety margin and 1s scheduling allowance.
  Each renewal context gets `min(4s, TTL/5)`, capped at the hard deadline;
  even if I/O ignores cancellation the watchdog does not wait for it.
  A failed round with at most one round left before that
  deadline, a lost heartbeat CAS or a watchdog stall of at least three
  TTLs also fences the process. SIGTERM disarms process exit for drain;
  lease checks still apply. Libraries never exit the process.
* These are local Go monotonic-clock bounds, assuming the clock advances
  during pauses and the watchdog can run. A frozen process exits only when
  scheduled again; host suspend can also stop the monotonic clock. Admission
  and output checks consult lease validity synchronously. Neither bucket
  `Date` nor a wall-clock skew estimate establishes validity. Strong reads
  still validate the manifest and the manifest CAS decides ownership and
  commits, including after a pause.

### Routing and forwarding

* Every pod accepts HTTP, gRPC and WebSocket clients. A live owner stays pinned;
  cold placement uses rendezvous hashing among eligible peers by default. Routes
  cache for 30 seconds (up to 65,536 entries). Peer RPCs use TLS 1.3 mutual
  authentication and one pooled control connection per boot ID plus four lazy stream connections
  sharded by `FNV-1a(namespace + NUL + actor ID) % 4`. Up to 64 stream
  peer pools can coexist, including detached pools with active streams.
  If LIST omits a boot, it immediately
  leaves placement. Its detached connection closes only after all borrowers
  finish; an authoritative route can still reach the owner.
  The destination checks the expected ID
  and, for known routes, the current manifest and local epoch before enqueue.
  Forwarding ends there; the receiver never recursively proxies.
* The router retries confirmed pre-dispatch rejections with jitter, at
  most four retries within 30 seconds or the caller's shorter deadline.
  Ambiguous errors require a registered `Retryable` method. Overload stops
  retries immediately. If a previous attempt may have committed, a later
  rejection still returns 503/`Aborted`. Keep the original key for replay.
* `COUNTER_SCHEMA=1` (default) or `2` selects the example migration set,
  independently of this release's `v2` binary marker. Handoff prefers
  newer binaries and then higher capabilities among eligible successors.
  Schema 2 adds a column on the first new mutation. Read-only handoffs
  preserve rollback. Keep a schema-2 pool while any migrated actors exist:
  rollback to schema 1 alone leaves those actors unavailable, by design.
* **Rendezvous rolling-restart skew & ephemeral namespaces:** Forward-preferring
  handoffs (`Binary` / schema preference) naturally steer drained actors toward
  the first ready new pod during a rolling upgrade. Pair `maxSurge` and
  `minReadySeconds: 25` with `EVICTION_POLICY=adaptive` so saturation spillover
  (`x-node-saturated: 1`) sheds excess placements across peers before overload.
  By default, ephemeral namespaces (`Definition.Ephemeral: true,
  RendezvousRouting: false`) use lazy `leader.json` claims (`AcquireEphemeral`)
  so they work seamlessly with `STICKY_LOCAL_PLACEMENT=1` (`0` peer hops), HPA
  scale-ups, and zero-rebalance rolling restarts. Opt-in `RendezvousRouting:
  true` namespaces route purely by Rendezvous hashing (skipping
  `STICKY_LOCAL_PLACEMENT` and `leader.json` calls). Both modes enforce
  matching `NamespaceSchema.Ephemeral` and `NamespaceSchema.Rendezvous` across
  peers.

### Graceful shutdown and handoff

* SIGTERM immediately calls `Router.Cordon()` (`t = 0s`), setting the local
  cordon gate and writing `meta/nodes/<bootID>.cordoned` so peers stop assigning
  new cold placements or handoffs during the 15-second endpoint-removal wait
  while warm owned durable and lazy-claim ephemeral actors (`epoch != 0`),
  already-resident `RendezvousRouting` ephemeral actors, and remote forwarding
  continue.
  **Do not add `preStop: sleep 15`** on top of `godo` — it double-waits and cuts
  into `terminationGracePeriodSeconds`.
* Peer unary calls continue during the five-second stagger of stream
  disconnects and public shutdown. Before announcing `.draining`, `Router.DrainErr`
  runs **Transfer-Before-Drain** for opt-in `RendezvousRouting` ephemeral actors
  (`Manager.DrainRendezvousEphemeral`): stateful actors upload a single-use
  `meta/handoff/` blob, notify the Rendezvous successor via `Handoff`, delete
  their local temp dir, and record a local redirect (`handedOff[key]`) until
  drain completes. Full drain then announces `.draining`, drains default
  lazy-claim ephemeral actors (`Manager.DrainEphemeral` — releasing
  `leader.json`, transferring any stateful handoff blob so the successor claims
  epoch `N+1`, and skipping `EphemeralKV` / `Snapshot == nil`), and releases
  all resident durable actors
  hottest first (up to 32 in parallel) before sending best-effort `Handoff` RPCs
  on a separate worker pool so slow RPCs cannot head-of-line block releases.
  RPCs still resolving ownership can fail before enqueue. Each successor sizes
  its concurrent handoff warming limit adaptively from `DiskHigh` and restore
  reserve in non-static eviction modes (up to `32`; `2` in `static` mode).
  After waiting, the successor checks admission and ownership before a
  normal claim. The handoff RPC stops waiting after five seconds. A shared
  restore retains its slot until activation succeeds or cleanup finishes,
  even if the RPC times out. Handoff is best effort; a racing claimant can win.
  An unreleased actor still needs a full unchanged-heartbeat observation.
  `minReadySeconds: 25` spaces successive replacements to allow for
  endpoint withdrawal and ordinary handoffs; it cannot bound a slow restore.

### Optional actor-sticky routing (REST & gRPC)

Sticky routing is **not required for correctness** — `internal/cluster.Router`
always resolves and forwards to the authoritative owner. It is an optional
production optimization that eliminates `(N - 1) / N` extra mTLS hops and proxy
stream slots on high-throughput or stream-heavy clusters.

* **Why not `Service.spec.sessionAffinity: ClientIP`?** It pins by client IP
  rather than actor key, which breaks load distribution for multiplexed gRPC
  clients and stateless WebSocket gateways.
* **Header convention (no protobuf change):**
  * **REST / WebSocket (`:8080`):** send the same advisory
    `x-actor-key: <namespace>/<actor_id>` on every request and upgrade. For
    clients that cannot set headers, configure the proxy to extract only the
    namespace and actor ID from the path; hashing the full URI includes the
    method or `/ws` and breaks stickiness. All callers of an actor must send the
    same bytes: percent-encode the namespace and actor ID as the
    [Go client](clients.md#plan-capacity) does.
  * **gRPC (`:9090`):** because `namespace` and `actor_id` live inside the
    protobuf frames rather than HTTP/2 headers, clients should attach the
    advisory metadata header `x-actor-key: <namespace>/<actor_id>` on `Invoke`
    and `Stream` calls for L7 proxies (NGINX Ingress, Envoy `MAGLEV`/`RING_HASH`,
    or Gateway API) to hash on.
* **Owner alignment (`STICKY_LOCAL_PLACEMENT=1`):** By default, cold placement
  hashes over random 128-bit boot IDs, so an external proxy hash will not match
  `godo`'s internal choice. Setting `STICKY_LOCAL_PLACEMENT=1` enables opt-in
  local-first cold placement: a healthy, non-cordoned, non-saturated pod claims
  cold actors locally, while warm owners and failover forwarding remain
  authoritative.
* See [deploy/sticky-ingress.yaml](../../deploy/sticky-ingress.yaml) for
  NGINX Ingress recipes and an Envoy gRPC example.

### Autoscaling (HPA v2 / KEDA) & pressure-aware spillover

See [deploy/hpa.yaml](../../deploy/hpa.yaml) for a starter `HorizontalPodAutoscaler`
(`autoscaling/v2`) and commented KEDA `ScaledObject` / `PodDisruptionBudget`
templates:

Use the KEDA `ScaledObject` in place of the standalone HPA. Its generated HPA
uses the same scale-down limits.

* **Scale down one pod at a time:** Set `scaleDown.stabilizationWindowSeconds: 600`
  and `policies: [{type: Pods, value: 1, periodSeconds: 120}]` with
  `selectPolicy: Min` (strictly longer than `terminationGracePeriodSeconds: 100`)
  to prevent simultaneous multi-pod drains. Use `PDB maxUnavailable: 1` when
  scaling above 3 replicas.
* **Prefer `max(...)` pressure metrics over average CPU:** Existing live actors
  stay pinned to their original pod on scale-up, diluting average CPU across
  newly added proxy pods. KEDA / External Metrics can scale on
  `max(godo_pressure_score{dimension="composite"}) >= 0.65` from `:7001/metrics`.
  `godo_resident_actors` and `godo_local_turns_total` are also exported for
  observability and skew dashboards.
* **Do not fail `/ready` to shed load:** Failing `/ready` only removes the pod
  from the Kubernetes `Service`, while `cluster.Router` still discovers it via
  `meta/nodes/`. Instead, `godo` uses a closed-loop pressure ladder:
  * `BandAbundant` (`< 0.50`) / `BandElevated` (`0.50–0.75`): normal placement
    and gentle Tier-1 demotions.
  * `BandScarce` / `BandCritical` (`>= 0.75`): rejects new cold placements and
    handoffs (`epoch == 0`) with `FailedPrecondition` (`RequestNotDelivered`) and
    trailer `x-node-saturated: 1`. Callers record a short saturation TTL (`10s`)
    and try the next healthy peer. When all eligible peers are saturated,
    foreground cold requests return overload and best-effort handoffs are
    skipped. Warm owned actors (`epoch != 0`) continue unaffected.
* **Optional abundance eviction override:** Non-static eviction policies keep
  idle actors resident for `60m` when abundant. Set `EVICTION_ABUNDANT_EVICT_AGE_S`
  (e.g., `300–900`) only if you want faster idle shedding on cost-sensitive
  scale-up clusters.
