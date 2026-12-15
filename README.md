# Go Durable Objects

`godo` serves SQLite counters, [resumable chat rooms](docs/streams.md),
[collaborative documents](examples/editor/) and [ACP sessions](examples/agents/)
backed by Cloudflare R2. For volatile local
development, use `-local`; stopping the process loses all state in this mode.
See [alarms and operations](docs/operations.md) for rollout gates, telemetry,
incident response and the reproducible kind chat soak.

Use the Go version in `go.mod`, a C compiler, and `protoc`. The Go protobuf
plugins are pinned as Go tools. Generate with `./scripts/proto.sh` after
editing the contract; `./scripts/verify.sh` checks generated files, formatting,
module tidiness, vet, race tests, and the build. `./scripts/test-r2.sh`
requires Node 24 and npm. It exercises the signed adapter against a temporary
Miniflare bucket on loopback using fixture credentials, including invalid
signature rejection, startup probe, restart, replay, snapshot publication,
retention, deletion and offline SQLite export. `./scripts/test-integration.sh`
requires Docker and runs the testcontainers S3Mock suite for both legacy and
PITR storage formats: probes, conditional writes, recovery, alarms, streams,
export and deletion.
`./scripts/test-rollback.sh` also needs the merged #7 commit in local Git
history. It builds that version to seed a bucket and reopen it after a canary.

```sh
CGO_ENABLED=1 go run ./cmd/godo -local
```

Open [Beacon](http://127.0.0.1:8080/chat/) in two browser windows to chat.
The [browser example](examples/chat/) includes a disconnect/replay exercise,
distributed setup and a three-worker Chromium test. The
[Node upstream example](examples/chat-upstream/) serves the same Beacon client
from a separate stateless service that calls godo over HTTP and WebSocket.

Open [Folio](http://127.0.0.1:8080/editor/) to co-edit Markdown. Try a
sample request, post it, then review the local agent's changes and apply
them. The [editor guide](examples/editor/) includes the agent API, conflict
recovery and a three-worker owner-loss test.

Run `go run ./cmd/acp -demo` against the local server to watch two agent
sessions exchange a message and replay the recipient's transcript. The
[ACP guide](examples/agents/) covers stdio clients, cancellation, optional
external runners and the three-worker sender crash test.

In a second terminal, repeat the first request to replay the original result:

```sh
curl -X POST -H 'Idempotency-Key: first' http://127.0.0.1:8080/v1/actors/counter/demo/increment
curl -X POST http://127.0.0.1:8080/v1/actors/counter/demo/get
```

HTTP accepts raw payload bytes and an optional `X-Request-Timeout-Ms`.
[`ActorService.Invoke`](proto/actor/v1/actor.proto) is available on
`127.0.0.1:9090` via plaintext gRPC. Use bidirectional `ActorService.Stream`
or `GET /v1/actors/chatroom/{room}/ws` for subscriptions.
Public and peer unary gRPC allow 8 MiB per serialized message, including the
envelope and metadata. A Go client receiving more than 4 MiB must set
`grpc.MaxCallRecvMsgSize(actor.DefaultMaxBytes)`. The actor's combined
budget for requests, results and captured changes still applies.

## R2 mode

Set `BUCKET_URL=r2://bucket-name/cluster`, `R2_ENDPOINT` to the account's
HTTPS S3 endpoint (`https://<account-id>.r2.cloudflarestorage.com`), and
provide `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` with object read, list
and write permissions. Run `CGO_ENABLED=1 go run ./cmd/godo` without flags.
Use one exclusive prefix per cluster. The runtime appends `v1/` and checks
the full encoded keys against R2's 1,024-byte limit. Startup writes a unique
probe under `meta/probes/` and verifies LIST, readback, conditional create,
update and tombstone semantics before opening listeners.

* `LEASE_TTL_S` defaults to 20 (15–60). Each process renews its random boot
  ID's heartbeat every TTL/6 on a separate transport. A released actor can be
  claimed immediately. After a crash, retries on the same contender must span
  a full local monotonic TTL with a fresh, unchanged heartbeat GET. A missing
  heartbeat fails closed. Expiry fences the process. Use the same TTL
  throughout the cluster. Peer routing requires the multi-replica deployment.
  Failed releases retry independently with 5s attempts and up to 10s backoff.
  At 256 outstanding retries, another failed release stops lease renewal so
  peers can recover ownership.
* `GROUP_COMMIT_WINDOW_MS` defaults to 0 (0–20). Only the conditional PUT of
  `leader.json` commits a batch. Reads validate the generation, owner, epoch,
  schema and head against this record. Each delta costs two additional
  create-only PUTs: raw LTX and a SHA-256-bound link to its predecessor. The
  first batch is a snapshot. Recovery follows these links, never LIST order.
  [R2 limits concurrent writes per key](https://developers.cloudflare.com/r2/platform/limits/);
  explicit 429s get two bounded retries with backoff and jitter. Timeouts
  require [conditional reconciliation](https://developers.cloudflare.com/r2/api/s3/conditional-operations/).
  A lost response is successful only with positive evidence of that operation.
* Keep **both metadata and history** out of lifecycle expiry. Never delete
  manifests or heartbeat records. Back up the prefix independently. Logical
  `Publisher.DeleteAll` takes a token from `Publisher.Generation`; retry only
  with that same token. The next activation creates a fresh generation.
  Idempotency and recovery points do not cross deletion.

### Offline export and retention

**Roll out readers first.** Leave `PITR_ENABLED` unset or `0` while any #7
binary can serve the prefix. This preserves legacy encoding and its 65,536
batch limit. Once all readers support the format, set `PITR_ENABLED=1`
(`durable.Config.EnablePITR` for embedders). Set it on fresh clusters too.
Existing legacy histories upgrade atomically with the next committed write,
including any required replacement snapshot. Reads, maintenance and exact
retries alone do not upgrade them. New actors created with PITR enabled use
the new format from their baseline. Disabling the gate does not downgrade
converted histories: those actors require compatible readers thereafter.

Use the same bucket settings and read credentials, even with all pods stopped:

```sh
go build -o doctl ./cmd/doctl
./doctl export counter demo -o latest.sqlite
./doctl export counter demo --at-txid 2 -o first.sqlite
./doctl export counter demo --at-time 2026-12-14T02:05:06.123Z -o prior.sqlite
```

`doctl` reads the manifest, follows exact hash-bound references and checks
the LTX positions, SQLite `user_version` and `integrity_check`. It runs no
migrations, probes or claims. Output includes the idempotency and stream
tables. Use a fresh destination on a filesystem supporting hard links.
An existing file or SQLite sidecar, missing history, tombstone or generation
change fails the export.

* TXIDs are decimal and scoped to the current generation. Only published
  batch ends are valid, including the initial runtime baseline. A grouped
  write cannot be split. The latest head remains available even after years
  of inactivity. Historical TXIDs have a seven-day window.
* `--at-time` selects the last boundary **confirmed by** the RFC3339 time
  within the last seven days, including a still-current value written before
  the window. Each new-format batch costs one extra create-only `.ack` PUT
  after the publication CAS. Its timestamp records observation of success,
  not the exact instant the store applied the CAS. During a delayed reply
  the preceding confirmed state can be returned. Missing or damaged evidence
  fails time selection and prevents advancing collection through that gap.
  Cold strong reads need only the verified head and ownership guard. A
  retry can repair a missing receipt using a later observation. Repair is
  mandatory before advancing the head or compacting it. **At 512 deltas
  or the byte barrier, an `.ack` outage can also block an exact mutation
  retry**: required compaction precedes the idempotency lookup. Strong reads
  can still validate. Restore receipt access and retry the original key.
  Use TXIDs for
  pre-upgrade history.
* Keep R2 hosts' UTC clocks within **one second**. Time selection adds one
  second to the post-CAS observation. Exporters (both time and historical
  TXID) and collectors subtract one second from their local seven-day
  cutoff to allow for a fast clock. These guarantees assume that
  bound; ownership, CAS and exact TXID matching are independent of UTC.
* `COMPACTION_RATIO` defaults to 1 (1–4). Every two seconds up to 32 workers
  check whether the encoded tail reaches both 128 KiB and the ratio times
  the snapshot size. Compaction streams a private, folded LTX page image,
  reads back the new snapshot and index and moves the snapshot pointer by
  manifest CAS. A new tail can commit during upload. No compaction input is
  discovered by LIST or taken from the live SQLite file.
* With delete permission on immutable actor data, collection runs after one
  hour and daily thereafter. LIST supplies candidates only. Keep the newest
  verified snapshot at or before the window start and every necessary delta
  since then. Keep live-generation predecessor receipts for ambiguous
  outcomes. A tombstone retires its generation immediately; subsequent
  passes can collect late uploads. Exact-key deletes may repeat. Collection
  is best effort: unproven orphans, receipts, interrupted scans, soft deletes
  and independent backups have **no physical erasure deadline**.

### Current bounds

The command admits 256 resident actors, 128 outstanding requests per actor,
8 MiB per actor and 128 MiB total request/result/captured data, with a 5s
mailbox wait and 30s pending batch deadline. These are admission budgets, not
RSS limits. There are at most 16 simultaneous publications and four restores
per publisher. Batches are limited to 16 MiB, compacted snapshots to
1,152 MiB including framing and index, metadata objects to 16 KiB, and
SQLite to 1 GiB per actor. Recovery streams each signed R2 object through the
LTX decoder into a temporary file, checking its hash and intermediate position
before advancing. The final file is hard-linked in place only at the exact head.
The publication and SQLite trackers each retain one checksum per database
page (2 MiB of checksums each at the actor limit).

With PITR enabled, before accepting another batch at 512 deltas or 240 MiB, the
publisher requires successful compaction, bounding new tails to 512 deltas
and less than 256 MiB. When one more batch could reach either bound, the
actor drains the in-flight group and validates leading reads separately.
Required maintenance then has its own activation timeout before the first
write starts the pending clock. Batch numbers continue across snapshots. Activation
reads one snapshot and one link and LTX per trailing delta. Historical export
skips older segments via one index per crossed snapshot. Legacy uncompacted
chains of up to 65,536 batches may still take hours on first restore. The command
allows 6h for cold activation (`actor.Options.ActivationTimeout` defaults to
15 minutes when embedding). A caller may time out while the shared restore continues;
retry with backoff. Shutdown allows 30s for pending activations to drain.

### Working-copy cache

* `IDLE_DB_CLOSE_DELAY_S` defaults to 15 (5–300). The turn loop closes a quiet
  handle at its published position; a lazy reopen checks the local checksum.
  `MAX_OPEN_DBS_PER_POD` defaults to 2,500 (500–10,000); the current resident
  and disk budgets can bind sooner. Handle pressure requests an LRU close
  without dropping the session. A missing or corrupt idle copy fails the
  request; retry to activate from the manifest.
* Twice the handle delay, resident pressure or disk pressure triggers eviction.
  Only idle actors qualify; streams, queued calls, turns, publication and callbacks pin
  them. Admission stops under the same lock as victim selection. Retry 429/503
  with backoff and the original key during reclamation. Each actor retains
  its slot until release and local cleanup; eviction never deletes bucket data.
* On a **dedicated 10 GiB disk**, reserve up to 7 GiB, targeting 5 GiB after
  pressure. A durable cold open first reserves 2 GiB plus bootstrap overhead
  for restore and the private image. On open and after WAL truncation, reserve the
  DB plus up to 32 MiB growth, a full rewrite in the WAL, and 32 MiB for the
  prior WAL prefix, frame headers, SHM and bootstrap. `max_page_count` enforces
  the granted DB ceiling. Dirty pages stay in memory until commit; keep turns
  small. Charge an additional half of this working set for the folded image
  (one descriptor per resident actor). Idle close charges two checkpointed
  file sizes. Snapshot staging reserves at most 2 GiB separately across
  the publisher. These conservative reservations can
  reject concurrent restores long before actual disk usage reaches 7 GiB.
  Embedders can set `Options.DiskHigh`, `DiskLow`, `MaxOpenDBs`, `IdleDBClose`
  and `IdleEvict`; reserve at least 3 GiB + 48 MiB for a maximum-size durable actor.

## Single replica on Kubernetes

Build `docker build -t godo:single .` and load the image on the node (or
substitute the published image in [deploy/single.yaml](deploy/single.yaml)).
Create a `godo-r2` Secret in the same namespace containing the four R2 settings
above, then `kubectl apply -f deploy/single.yaml`. The container runs `-pod`
as a non-root user, exposes plaintext HTTP and gRPC via a ClusterIP, and
checks `:7000/ready` after the signed probe and lease registration. Restrict
access to trusted clients. SIGTERM makes the pod unready and drains accepted
work before releasing ownership. `Recreate` intentionally incurs downtime;
use the separate multi-replica manifest to scale out.

The pod exclusively owns `/data/godo-cache` on a disk-backed `emptyDir`.
Every `-pod` boot removes that subtree before accepting work, even when
Kubernetes preserves the volume across a crash. A replacement starts empty.
Both paths recover on demand using a fresh boot identity. Outside pod mode,
the CLI binds loopback and creates temporary directories in `TMPDIR`.

### Reproduce the failure test without cloud credentials

Run `./scripts/test-kind.sh single` with Linux, Docker, kind v0.33.0,
kubectl 1.37, Python 3, OpenSSL and GNU coreutils. The PR workflow runs the
same full test. The script builds both images, creates a uniquely named kind
cluster with a dedicated kubeconfig, and binds a random loopback port. An
independent Miniflare pod serves signed HTTPS with fresh fixture credentials
and a per-run certificate. Its lifetime spans both application failures.

The host client records 10,000 acknowledged increments under stable keys.
For each fault the fixture holds a successful hot-actor manifest PUT response
**after** Miniflare commits it. Without a pending mutation the barrier times
out and the driver refuses to inject the fault. The driver observes the
held connection closing independently of replacement readiness. It requires
the matching CAS and the affected key's first request to disconnect within
eight seconds, before the S3 timeout. That request must have completed its
send before the fault; a timeout or failed reconnect cannot count as proof.
It verifies SIGKILL against the exact prior container ID and restart count,
forced pod replacement, volume markers, stale cache removal, pressure
rejection, and disk reclamation across 96 cold actors. After eviction it checks the
counter **before** retrying any acknowledged write, replays all 10,000 keys
against the independent ledger, then checks the counter again. Disconnections
and retryable errors are expected; this tests correctness, not availability
or real R2 performance. The fixture logs diagnostics on failure and removes
the disposable cluster, image tags, keys and ledger on exit.

## Multiple replicas

Start a **new** deployment with [deploy/multi.yaml](deploy/multi.yaml),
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
* Every pod accepts HTTP, gRPC and WebSocket clients. A live owner stays pinned; cold
  placement uses rendezvous hashing among compatible peers. Routes cache
  for five seconds. Peer RPCs use TLS 1.3 mutual authentication and one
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

### Distributed verification

Run `./scripts/test-kind.sh multi`, `./scripts/test-kind.sh mixed` and
`./scripts/test-kind.sh rolling` with the single-suite prerequisites plus
Go and the Git history for merged PR #14. All run in disposable
three-worker kind clusters with signed Miniflare on the control plane.
`rolling` builds #14 (`ffa7edc`) from `git archive` and this checkout
separately. It rolls the Deployment forward and back at counter schema 1.
Every outgoing boot owns a test counter. A fixed-rate host client sends
increments and strong reads through one NodePort Service until the replaced
boots have released their actors and exited. A single transport, status
or deadline failure, a traffic gap or any SQLite receipt mismatch fails
the run. There are no client retries. This tests one compatible pair,
not arbitrary upgrades, persistent client connections or schema downgrades.

The mixed driver creates a separate canary Deployment from the rendered
stable template with a disjoint selector. They share the Service and bucket
but use different migration sets in the same image. This failure suite
allows retries and checks that migrated state requires a capable owner.
The fixture holds two conditional creates until both requests reach storage,
observes successful PUTs for fault targeting, and rejects signed GETs and
PUTs separately on a test actor's manifest. The PUT test requires successful
GETs during interruption and verifies recovery with the same mutation key.
Only the host's successful client responses populate the expected ledger.
The driver checks every key, contiguous results, and the counter before
and after replay. `multi` verifies public DNS, balanced unary calls and
four live room broadcasts across all three pod IPs on one gRPC ClientConn.
It checks five peer sockets per proxy and drives gRPC and WebSocket streams through
targeted owner and proxy failures and drain, checking payloads and sequences
from an independent host ledger. It checks release, epoch, successor and
unchanged head for ten counters before sending traffic after drain.
It also kills a second boot after its takeover CAS, with the signed
snapshot GET held after one byte. A third boot must claim the next epoch,
restore the unchanged head, replay every original result and match the
exported SQLite receipts byte for byte before retrying the interrupted key.
It requires a published replacement snapshot
before killing the owner and compares historical and current `doctl` exports
against the ledger after failover. See the [implementation plan](docs/implementation-plan.md)
for observed counts and scope.

`go test ./durable -run TestDistributedSimulation` runs 50 deterministic
seeds of 1,000 steps across three processes and eight actors per seed.
It uses virtual time, the production lease/claim/publication code, native
SQLite and real LTX restores. Data PUTs inject 8% pre-apply 503, 4% lost
response and 4% post-apply 503; control faults pause renewals separately.
Checks include stale CAS and read rejection, committed checksums, SQLite
history prefixes and version fencing. After a fleet restart, the production
routers must rediscover compatible owners and restore all eight actors
through a simulated unary transport that drops requests and committed replies.
Due alarms are scheduled with ledger writes. The simulation removes a seeded
subset of hints before recovery and checks 400 committed deliveries through
the production scanner and simulated RPC. Kind exercises the actual transport;
a frozen Docker
worker is not an AZ outage. No production R2, SLA or failover bound is implied.

## Embedding

See [`counter()`](cmd/godo/main.go) for an `actor.Registry`. A namespace
provides ordered SQL migrations and named handlers. Keep the registry
immutable. Empty generations start at schema zero. Until the first mutation
commits, reads preview the migrations in a transaction that rolls back;
keep initialization deterministic. Use `turn.SQL` only during the handler,
for CPU and local SQLite work. The runtime owns transactions and the `_do_`
tables. A handler error
rolls back its turn; a panic or `turn.Abort()` also evicts the incarnation.
Use `turn.AfterCommit` for best-effort I/O outside the turn loop. The runtime
snapshots the result before callbacks and reports callback failures separately
to `Options.OnEffectError`. A replay returns the original result without
repeating callbacks. Persist an outbox in the transaction if delivery must
survive cancellation or crashes.

Mutations require a key unique within the actor. A successful key, request
fingerprint (including method, payload and metadata) and response are retained
in the same SQLite transaction **for the actor generation's lifetime**. This
uses database space; there is no time-based pruning yet. Reusing a key for a
different request returns HTTP 409 / gRPC `AlreadyExists`. Retry an unknown
outcome with the identical request and key. Admission overload is HTTP 429 /
`ResourceExhausted`; avoid immediate retries.

`actor.NewManager` needs an explicit `actor.Publisher`. Its session must fence
strong reads, atomically publish a batch against the expected head, and restore
only committed history on activation. Use `durable.Open` as in
[`cmd/godo`](cmd/godo/main.go), watch `Publisher.Done()` and close the manager
before the publisher. `actor.NewVolatile` provides an in-memory alternative
for local testing. See the [design](docs/go-durable-objects-proposal.md) for the
deployment roadmap.
