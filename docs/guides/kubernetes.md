# Kubernetes deployment

For rollout order, alarms, telemetry and incident response, see
[operations](../operations/operations.md). For the reproducible kind test suites, see
[testing](testing.md).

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
  takeover. An immutable `<boot>.draining` marker updates cached membership
  through LIST. A failed cold forward refreshes the heartbeat and skips that
  candidate on retry unless the manifest names an owner.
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

* Every pod accepts HTTP, gRPC and WebSocket clients. A live owner stays pinned; cold
  placement uses rendezvous hashing among compatible peers. Routes cache
  for 30 seconds (up to 16,384 entries). Peer RPCs use TLS 1.3 mutual authentication and one
  pooled control connection per boot ID plus four lazy stream connections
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

### Graceful shutdown and handoff

* SIGTERM fails readiness and allows 15 seconds for endpoint propagation.
  Peer unary calls continue during the five-second stagger of stream
  disconnects and public shutdown. The node then announces drain.
  The manager drains peer calls already enqueued and releases actors
  hottest first (up to 32 in parallel). RPCs still resolving ownership
  can fail before enqueue. Each successor limits handoff restores to two,
  leaving room for a foreground cold restore under the default disk budget.
  After waiting, the successor checks admission and ownership before a
  normal claim. The handoff RPC stops waiting after five seconds. A shared
  restore retains its slot until activation succeeds or cleanup finishes,
  even if the RPC times out. Handoff is best effort; a racing claimant can win.
  An unreleased actor still needs a full unchanged-heartbeat observation.
  `minReadySeconds: 25` spaces successive replacements to allow for
  endpoint withdrawal and ordinary handoffs; it cannot bound a slow restore.
