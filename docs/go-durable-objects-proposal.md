# Technical Proposal: Distributed Durable Objects Service in Go on Kubernetes

Follow-up RFC: [Reduce publication costs on R2, Amazon S3 and Azure Blob Storage](object-storage-cost-proposal.md). It keeps §§3.1 and 15.2 as the default, revisits §10 pricing and proposes [opt-in write-behind](object-storage-cost-proposal.md#optional-write-behind) as an exception to §1's exclusion of lossy acknowledgements.

**Status:** Draft RFC (v2 — Hardened & Simplified)  
**Target Stack:** Go 1.24+, SQLite (WAL + `superfly/ltx` v3), Kubernetes (`Deployment`), S3 / R2 / Azure Blob Storage, gRPC + REST  
**Design Principle:** Maximum simplicity and provable reliability — zero-control-plane object-storage consensus + per-actor SQLite + LTX v3, aligned with Cloudflare Durable Objects semantics without unnecessary distributed machinery.

---

## 1. Executive Summary & Goals

This proposal specifies a **self-hosted, multi-replica Go service** on Kubernetes providing **Cloudflare Durable Objects semantics**:

- **Single-threaded stateful actors** identified by `(namespace, actor_id)`.
- **Private SQLite database per actor** (plus an optional synchronous KV convenience layer on top of SQLite) with microsecond-fast local turns.
- **Zero-control-plane clustering:** One object-storage bucket with conditional writes acts as both the consensus/coordination plane and the immutable LTX WAL/snapshot store — **no Raft, etcd, ZooKeeper, or `StatefulSet`/PVCs**.
- **Polyglot ingress:** External services call actors via **gRPC** (unary + bidirectional streaming) or **REST/HTTP + WebSockets**; any pod can accept a request and transparently forward it to the actor's leader.

### Core Guarantees
1. **Single-Writer Exclusivity:** At most one pod at a time can commit and acknowledge writes for a given `(namespace, actor_id)`.
2. **Zero Acknowledged Data Loss:** No response, error message, stream frame, or outbound side-effect is released until the actor's LTX commit is durably uploaded to object storage *and* `leader.json` is re-verified (independent of wall-clock skew).
3. **Bounded Failover & Clean Rolling Deploys:** Rolling deploys hand off actors in milliseconds with staggered stream reconnects; hard pod crashes recover automatically once the node lease expires (`LEASE_TTL_S`, default `20s`).

### Explicit Non-Goals (Protecting Simplicity & Isolation)
- **No cross-actor distributed ACID transactions:** Each actor is an independent consistency boundary.
- **No cross-DO multiplexed WAL (`pod_wal_batch`):** Mixing thousands of actors into shared pod WAL files destroys per-actor isolation — breaking simple takeover restore, offline `.sqlite` export, per-actor PITR, and `DeleteAll()`. Explicitly excluded.
- **No peer-replicated WAL, async lossy mode, or automatic hot-node shedding in core architecture:** Standardize on **one** provably safe per-actor LTX durability path (+ `GROUP_COMMIT_WINDOW_MS`). Use high-transaction storage tiers (Azure Premium Block Blob ZRS, Cloudflare R2, or AWS S3 Express One Zone + async DR snapshots) as the zero-code lever above ~300–500 WPS. Peer-replicated WAL remains a deferred future option only if sub-5ms write latency at >1,000 WPS is strictly required later.
- **No live migration of active TCP/gRPC/WebSocket streams across pods:** Streams disconnect cleanly with staggered backoff and clients reconnect.

---

## 2. System Architecture

```mermaid
flowchart TB
    Ext["External Services (gRPC / REST / WS)"] --> LB["K8s Ingress / L7 Load Balancer"]
    LB --> PodA["Go Pod A (10.0.1.10)"]
    LB --> PodB["Go Pod B (10.0.1.11)"]

    subgraph PodADetail["Go Pod A (Stateless Deployment + emptyDir)"]
        API["External Ingress (gRPC 9090 + REST 8080)"]
        Router["Route Cache + Rendezvous Placement + Proxy 7000"]
        Mgr["ActorManager (singleflight + Lifecycle + StreamHub)"]
        Turn["Actor Turn Goroutine (Microsecond SQLite Only)"]
        Tail["Pure-Go Post-Commit WAL Tail Reader + LTX Uploader"]
        Lease["Isolated Lease Keeper + Two-Tier Fence Watchdog"]
        Alarms["16-Shard Alarm Scanner (Rendezvous Owned)"]
        API --> Router
        Router --> Mgr
        Mgr --> Turn
        Turn --> Tail
    end

    PodA --> API
    PodB -->|"Internal gRPC Forward (Port 7000, mTLS or HMAC)"| Router

    Tail -->|"Immutable LTX v3 Logs and Snapshots (data/)"| Bucket[("Object Storage (S3 / R2 / Azure Blob)")]
    Mgr -->|"CAS leader.json + Post-Upload Epoch Verify (meta/)"| Bucket
    Lease -->|"O(N) Lease Renew and LIST (meta/nodes/)"| Bucket
    Alarms -->|"LIST Owned Shards (meta/alarms/00..0f/)"| Bucket
```

---

## 3. Object Storage as Consensus & Durability Plane

### 3.1 R2-first `Store` contract & startup probe

**R2 implementation decision (supersedes conflicting draft text, together with §15.2).** [R2 conditional writes](https://developers.cloudflare.com/r2/api/s3/conditional-operations/) support atomic `PutObject` with `If-None-Match: *` or `If-Match: <ETag>`; the [compatibility matrix](https://developers.cloudflare.com/r2/api/s3/api/) does not guarantee conditional `DeleteObject`. Use **only conditional PUT** for consensus. A failed condition is `412`; do not treat arbitrary `409` responses as conflicts. Never check then delete.

- Every mutable transition includes a fresh ID **in the body**. ETags may repeat for identical bytes (ABA); even returning to the same logical state must change the bytes. Retry one transition with the same ID and bytes.
- For takeover, observe an unchanged owner heartbeat for a full TTL on a local monotonic clock, then recheck it with a fresh GET. Restart observation on change. Explicit release permits immediate takeover. Neither HTTP `Date`, wall-clock expiry nor LIST timestamps establish safety (§§4, 9). Strong reads validate the authoritative generation, owner, epoch and committed head; takeover and commit CAS that same manifest. A post-upload GET alone is not a commit (§6.4).
- Publish tombstones by CAS and retain ownership history. Physical data GC is separate and restricted to **proven unreachable immutable keys**, excluding live and retained PITR dependencies. Never apply age-based expiry to live data.

```go
type Store interface {
    Get(ctx context.Context, key string) (body []byte, version string, err error)
    PutIfAbsent(ctx context.Context, key string, body []byte) (version string, applied bool, err error)
    PutIfMatch(ctx context.Context, key string, body []byte, version string) (newVersion string, applied bool, err error)
    List(ctx context.Context, prefix string) ([]ObjectMeta, error) // includes Key, Size, LastModified
}
```

**Mandatory before readiness:** Use a fresh disposable `meta/probes/<node_id>/<nonce>` on every attempt. Create, LIST the exact key, reject duplicate creation, and GET the original body and version. CAS an update, then CAS a tombstone. After **each** CAS reject an update guarded by the previous version and verify the exact current body and version by GET. All three successful writes must return distinct, nonempty versions.

### 3.2 Bucket Key Layout: Ephemeral `meta/` vs. Immutable `data/`
For `r2://bucket/prefix`, encode actor IDs as unpadded Base64URL. Before claiming an actor, check its longest possible data key, including the prefix, against R2's 1,024-byte limit.

```text
<prefix>/v1/
  meta/
    nodes/<node_id>.json                                      # Pod lease & advertise address (no TTL rule)
    do/<ns_hash>/<actor_id>/leader.json                       # Leadership + epoch + schema_version (no TTL rule)
    alarms/<shard_00..0f>/<asc_at_ms>/<ns_hash>/<actor_id>    # 16-shard time-ordered alarm wake index
  data/
    do/<ns_hash>/<actor_id>/<generation>/log/<desc_epoch>/<asc_seq>-<op_id>.ltx
    do/<ns_hash>/<actor_id>/<generation>/snapshot/<desc_epoch>/<desc_frame>-<op_id>.ltx
```

- **`<ns_hash>`:** Base64URL (no-pad) of first 16 bytes of `SHA256("go-do-ns-v1\0" + namespace)`.
- **Lexicographic Encoding (`asc` / `desc`):** Length-prefixed hex (`asc(v)` / bitwise-inverted `desc(v)`) so `LIST` naturally returns newest epochs, newest snapshots, and earliest due alarms first.
- **Bucket hygiene:** Disable object versioning and soft delete on `<prefix>/v1/meta/` (leases overwrite every few seconds), and set an incomplete-multipart-upload abort lifecycle rule (e.g., 1 day).

### 3.3 Ambiguous Write Resolution (`PutIfSettled`)
If a conditional `PUT` times out or drops after sending (`ErrOutcomeUnknown`), execute `GET <key>`:
- Body matches ours -> succeeded (return current version).
- Another writer may have superseded our commit -> preserve `ErrOutcomeUnknown` until resolved against durable history.
- Guarded version unchanged -> retry up to 3 times with backoff.

---

## 4. Node Membership, $O(N)$ Discovery & Two-Tier Self-Fencing

### 4.1 Node Lease Record (`meta/nodes/<node_id>.json`)
Every pod generates a fresh 128-bit random hex `node_id` at boot so restarted pods join immediately without waiting for old leases to expire.

```go
type NodeRecord struct {
    NodeID           string `json:"node_id"`            // 32-char random hex, fresh per process
    Address          string `json:"address"`            // Pod IP:7000 (immutable for node_id lifetime)
    ExpiresMs        int64  `json:"expires_ms"`         // Unix ms expiry (now + LEASE_TTL_S)
    Instance         uint64 `json:"instance"`           // Random per-process nonce
    Draining         bool   `json:"draining"`           // True after SIGTERM drain starts
    MaxSchemaVersion uint32 `json:"max_schema_version"` // Highest actor SQLite schema supported
    BinaryVersion    string `json:"binary_version"`     // Build/release version for rollout preference
    WriteSeq         uint64 `json:"write_seq"`          // Monotonic counter ensuring unique ETags
}
```

### 4.2 $O(N)$ Lease Discovery (Eliminating $O(N^2)$ `GET` Churn)
Periodic `LIST` + `N × GET` scales quadratically as the fleet grows. Because `node_id -> Address` is immutable for the lifetime of a pod process:
- Each pod runs `LIST meta/nodes/` once every `PeerListInterval` (`LEASE_TTL_S / 6`).
- **New `node_id` seen in `LIST`:** Fetch `GET meta/nodes/<id>.json` **once** and cache `(Address, MaxSchemaVersion, BinaryVersion)` permanently for that `node_id`.
- **Liveness tracking without `GET`:** Use each object's `LastModified` timestamp returned directly by `LIST` as a fast liveness indicator (`now - LastModified <= LEASE_TTL_S`).
- **Eager `draining` propagation:** Draining pods attach `x-node-draining: 1` on internal gRPC response trailers/headers so peers stop routing new work immediately.
- **Authoritative on-demand `GET`:** Call `GET meta/nodes/<target>.json` **only** on failed forward or before claiming a dead leader's actor in `leader.json`.
- **Result:** Discovery drops from $O(N^2)$ `GET`s to **$O(N)$ `LIST`s** (`1 LIST` per pod per interval).

### 4.3 Derived Timing & Two-Tier Self-Fencing (Safe Under Go GC & K8s CFS)
Operators configure **only `LEASE_TTL_S`** (default `20s`); all safety intervals are derived internally so split-brain misconfiguration is impossible:

| Derived Timing | Formula (Default at `LEASE_TTL_S = 20s`) | Purpose |
| :--- | :--- | :--- |
| `RenewInterval` & `PeerListInterval` | `LEASE_TTL_S / 6` (`~3.3s`) | Lease renewal & `LIST meta/nodes/` cadence |
| `RenewTimeout` | `min(4s, LEASE_TTL_S / 5)` (`4s`) | Bound per renewal round (hedged retry at `1.5s`) |
| `MaxClockSkew` | Fixed `2s` | Max allowed drift vs. bucket HTTP `Date` header |
| `SafetyMargin` | `2 * MaxClockSkew` (`4s`) | Covers peers whose clocks are up to `2s` ahead |
| **Tier 1: Soft Local-Read Fence** | `remaining < SafetyMargin + 2s` (`< 6s`) | Stops serving zero-S3 local reads in userspace (falls back to `GET leader.json` or rejects with retryable error) |
| **Tier 2: Hard Process Fence** | `remaining <= SafetyMargin + 1s` (`<= 5s`) | Independent watchdog calls **`os.Exit(1)`** a full `1s` before `SafetyMargin` — protecting against Go GC pauses and K8s CPU CFS throttling |
| `StallTimeout` | `3 * LEASE_TTL_S` (`60s`) | Runtime scheduler/deadlock watchdog |

- **Isolation in Go:** The Lease Keeper runs in a dedicated goroutine with its own **isolated `http.Transport`** (never shared with actor WAL uploads).
- **Hard Self-Fence triggers (`os.Exit(1)`):** (1) clock skew vs. bucket `Date` > `2s`, (2) lease renewal fails with remaining validity `<= RenewTimeout + SafetyMargin + 1s`, (3) `meta/nodes/<node_id>.json` missing or `Instance` mismatch, or (4) runtime scheduler stall >= `StallTimeout`.

---

## 5. Leadership, Placement, Schema Safety & Epoch Fencing

### 5.1 `leader.json` State Machine (with `schema_version` Fencing)
```go
type LeaderRecord struct {
    Node          string `json:"node"`           // Leading node_id, or "" when gracefully released
    Epoch         uint64 `json:"epoch"`          // Monotonic leadership epoch (= log session)
    From          uint64 `json:"from"`           // Last opened epoch; recovering while From != Epoch
    SchemaVersion uint32 `json:"schema_version"` // Highest SQLite PRAGMA user_version committed
    HasData       bool   `json:"has_data"`       // False if actor never persisted writes (for phantom cleanup)
}
```

- **Fresh Actor Fast Path:** When `leader.json` is absent, create `{ Node: me, Epoch: 1, From: 1, SchemaVersion: pod.MaxSchemaVersion, HasData: false }` in a single `PutIfAbsent`.
- **Rolling-Deploy Version Fence:** Before claiming or taking over an actor, check `record.SchemaVersion`:
  - If `record.SchemaVersion > pod.MaxSchemaVersion` (e.g., a `v1` pod sees an actor already migrated by a `v2` pod during `maxSurge: 1`): **refuse takeover**, select a healthy peer with `peer.MaxSchemaVersion >= record.SchemaVersion`, and forward the request there!
  - Checking `schema_version` in `leader.json` avoids downloading/restoring incompatible LTX snapshots on old pods.
- **Takeover & Epoch Opening:** Allowed when `record.Node == ""` or `record.Node`'s lease expired (verified via on-demand `GET meta/nodes/<node>.json`). Claimant CAS-writes `{ Node: me, Epoch: prev.Epoch + 1, From: prev.From, SchemaVersion: max(prev.SchemaVersion, pod.MaxSchemaVersion) }`, restores LTX from `From`, runs any fast DDL migrations inside `InputGate`, uploads the frame-0 baseline LTX snapshot for `Epoch`, and CAS-writes `From = Epoch`.
  - If a claimant crashes mid-restore before `From = Epoch` commits, the next claimant bumps to `Epoch + 2` keeping `From = old_epoch`, cleanly ignoring partial artifacts in `Epoch + 1`.

### 5.2 Preferred-Owner Placement (Eliminating Cold-Start CAS Stampedes)
- **Cold / Released Placement:** When a pod has no cached route and `leader.json` is absent or `Node == ""`, it computes:
  ```text
  preferredOwner = rendezvousHash(actorKey, healthyNonDrainingPeersMatchingSchema)
  ```
  If `preferredOwner != self`, it forwards the request to `preferredOwner` so **only one pod** issues the conditional `PUT` on `leader.json` instead of N pods racing CAS. (Brief membership divergence during the peer-list window is still 100% safe because `leader.json` CAS guarantees one winner.)
- **Optional Ingress Optimization:** Configure Envoy/Ingress consistent hashing on `x-actor-id` / URL path to land 95%+ of requests directly on `preferredOwner`, eliminating even the first internal hop.
- **Route Cache:** For a known owner, cache `(ns, actor_id) -> { node_id, address, epoch, read_at }`. A pod IP is a dial address, not an identity: Kubernetes may assign it to a different process. Validate the cached destination on every forward (§7.3), without a separate probe or bucket read. Refresh lazily after `5s` or immediately on `WrongNode`, `ActorMoved`, or connection failure.

---

## 6. Actor Runtime, SQLite Storage & LTX Durability Proofs

### 6.1 Decoupled Actor Turn Loop, `OutputGate`, `InputGate` & Overload Protection

A critical performance and correctness pitfall is blocking the single actor goroutine on `OutputGate.Wait()` (which stalls the actor for the full 30–100 ms bucket RTT, capping single-actor throughput at ~10–30 RPS, preventing group commit, and risking Actor A <-> Actor B deadlocks). **We strictly decouple the turn loop from durability waiting:**

- **Actor Lifecycle State Machine (`ActorManager`):**
  - States: `Loading -> Active -> Draining -> Broken/Evicted`.
  - Cold activation uses **`singleflight`** keyed by `(ns, actor_id)` so N simultaneous cold requests perform exactly one `leader.json` claim + LTX restore.
- **Microsecond-Fast Actor Turn Goroutine:**
  - Processes one bounded mailbox request at a time — **strictly CPU + local SQLite only** (never waits on bucket uploads or external network I/O!).
  - Every mutating turn is wrapped by the runtime in `BEGIN IMMEDIATE ... COMMIT` (auto-rollback on error/panic; raw user `BEGIN`/`COMMIT`/`SAVEPOINT` statements are disallowed).
  - On commit, the post-commit WAL tail reader captures the delta into the actor's LTX upload queue, increments `latestSeq`, and the turn goroutine **immediately returns `(resp, targetSeq)` to the caller's request goroutine** (`targetSeq = latestSeq` for both mutations and reads!).
- **Caller-Side `OutputGate.Wait()` (Preserving Strict Linearizability):**
  - The **request goroutine** (not the actor turn goroutine!) blocks on `outputGate.Wait(ctx, targetSeq)` before writing *any* response, error, or stream frame to the wire.
  - While Request 1's caller waits on `seq=1`, the actor turn goroutine can already process Request 2 (`seq=2`) speculatively against local SQLite — allowing multiple concurrent writes to **coalesce into one group-commit LTX upload**!
  - If uploading `seq=1` fails durability, `OutputGate.Break(err)` fails **every** waiting caller at `seq >= 1`, transitions the actor to `Broken`, closes SQLite, discards uncommitted local state, and evicts the instance so the next request cleanly restores from the bucket.
- **Outbound Network Calls (`ActorContext`):**
  - Because Go does not intercept JS-style `await`, outbound HTTP/gRPC calls (`ActorContext.HTTP()`, `ActorContext.CallActor()`) must execute **outside** the turn goroutine: the request handler finishes its pre-call turn (waiting on `OutputGate` so no uncommitted state leaks to the remote peer), performs the network call on the request goroutine, and re-enters `actor.Turn(...)` with an optimistic row-version check if state mutation follows.
- **Per-Actor `InputGate` (Initialization & Schema Migrations):**
  - Runs once on actor open (before user turns are dequeued) with a hard `30s` timeout. Executes fast, append-only DDL migrations driven by SQLite's native `PRAGMA user_version`, followed by `PRAGMA optimize`.
  - Breaking schema changes **must** follow expand-and-contract; heavy row backfills run incrementally via **Alarms** with a persisted cursor (never inside `InputGate`).
- **Overload Protection & `ctx.Abort()`:**
  - Each actor mailbox is bounded by `(maxCount, maxBytes, maxWaitTime)`. Overflow rejects immediately with `codes.ResourceExhausted` / HTTP `429` tagged `Overloaded=true`; internal proxies **never** auto-retry `Overloaded` errors.
  - Any unhandled panic inside a turn or explicit `ctx.Abort()` rolls back the active SQLite transaction, breaks unacked `OutputGate` waiters, discards in-memory state, and evicts the actor cleanly with no user shutdown hooks.
- **Optional Synchronous KV Layer (`ctx.Storage.KV`):**
  - Provide a thin convenience API (`Get`, `Put`, `Delete`, `List`) backed by a reserved internal SQLite table (`_do_kv (key TEXT PRIMARY KEY, value BLOB)`). It shares the exact same transaction, `OutputGate`, and LTX stream with zero extra storage backend.

### 6.2 Simplified SQLite WAL Capture: Post-Commit Pure-Go Tail Reader

**SQLite Pragmas (applied on open):**
```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;       -- Local emptyDir is ephemeral; bucket is durability boundary
PRAGMA wal_autocheckpoint = 0;     -- App controls checkpoints so WAL never truncates mid-capture
PRAGMA busy_timeout = 0;           -- Single writer per DB; lock contention is a bug
PRAGMA cache_size = -128;          -- 128 KiB per open DB (NOT SQLite's 2 MB default!)
PRAGMA foreign_keys = ON;
```

**WAL Capture Trade-off Evaluation:**

| Approach | How It Works | Trade-offs | Recommendation |
| :--- | :--- | :--- | :--- |
| **A. Custom SQLite VFS (`xWrite` shim)** | Intercepts raw WAL file writes inside C/WASM SQLite VFS (like `workerd`'s `WalReportingDirectory`). | Complex & error-prone in Go: handles rolled-back overwritten offsets, WAL salts, `-shm` interactions, and `arm64` CGO C shim maintenance. | **Not recommended** for Go |
| **B. Post-Commit Pure-Go WAL Tail Reader (Litestream style)** | Right after `tx.Commit()` succeeds inside the single-writer turn, ~120 lines of pure Go `pread` newly committed frames from `lastWalOffset` in `db.sqlite-wal` (validating `salt1/salt2`, frame checksums, and commit frame `dbSize > 0`), encode LTX v3 via `superfly/ltx`, and advance `lastWalOffset`. | Zero C VFS shim; rolled-back transactions are naturally ignored (never read); works identically across **any** Go SQLite driver (`ncruces/go-sqlite3`, `mattn/go-sqlite3`, `modernc.org/sqlite`). | **Recommended** |

- **Safe Local Checkpointing:** Run `PRAGMA wal_checkpoint(TRUNCATE)` **only** after the LTX upload + `GET leader.json` durability proof has succeeded for all WAL frames AND local `-wal` exceeds `8 MiB`, resetting `lastWalOffset` cleanly.
- **O(1) Rolling Checksum State:** Maintain `pageChecksums []ltx.Checksum` (8 bytes/page = just 2 KB for a 1 MB DB) initialized once on open/restore via `ltx.ChecksumPages` and updated in O(1) per dirty page during tail capture.

### 6.3 Wire & Snapshot Format: LTX (`github.com/superfly/ltx` v3)
- **Header (100B):** `LTX1`, `Flags`, `PageSize`, `Commit`, `MinTXID`, `MaxTXID`, `Timestamp`, `PreApplyChecksum`, WAL metadata, `NodeID`.
- **Page Block:** Dirty pages in strictly ascending `Pgno` order, each `Pgno (4B) + Flags (2B) + CompressedSize (4B) + LZ4-block payload`.
- **Page Index (~1%):** Sorted varint `(pgno, offset, size)` triples enabling future HTTP Range lazy reads.
- **Trailer (16B):** `PostApplyChecksum` (O(1) rolling XOR CRC-64-ISO skipping SQLite's 1 GiB lock page) + `FileChecksum` (CRC-64-ISO).
- **Unified Snapshots & Streaming Compaction:** Snapshots are simply compacted LTX files with `MinTXID = 1`. `ltx.NewCompactor` merges `K` contiguous LTX files in **O(1) RAM** (1 page buffer per input, `SetRetainPageIndex(false)`).

### 6.4 Decoupled Turn Loop & Clock-Independent Durability Proof Sequence

```mermaid
sequenceDiagram
    participant Caller as Request Goroutine
    participant Turn as Actor Turn Goroutine
    participant Upload as LTX Uploader Goroutine
    participant Gate as OutputGate
    participant S3 as Object Store

    Caller->>Turn: Enqueue request to bounded mailbox
    Turn->>Turn: BEGIN IMMEDIATE + handler SQL + COMMIT (microseconds)
    Turn->>Upload: Pure-Go WAL tail read enqueues LTX pages (seq N)
    Turn-->>Caller: Return (resp, targetSeq=N) immediately
    Note over Turn: Turn goroutine is FREE for Request N+1 (group commit!)
    Caller->>Gate: Wait(ctx, targetSeq=N)
    Upload->>S3: PUT data/do/ns/id/log/desc_E/asc_N.ltx (coalesced batch)
    S3-->>Upload: 200 OK (t1)
    Upload->>S3: GET meta/do/ns/id/leader.json (t2 after t1)
    S3-->>Upload: node=PodA, epoch=E
    Upload->>Gate: MarkAcked(seq=N)
    Gate-->>Caller: Unblock Wait(N)
    Caller-->>Caller: Write gRPC / REST / Stream response to wire
```

**Why this proof does NOT depend on clocks:** Batch `B` finishes uploading at `t1`; `GET leader.json` completes at `t2 > t1` and still sees `epoch == E`. Any takeover to `E+1` must CAS `leader.json` to `E+1` *before* listing `log/<E>/` to restore, so any takeover linearizes at `t3 > t2 > t1` and **must** observe `B`. If a takeover occurred before `t2`, `GET leader.json` sees `E' > E` -> `OutputGate.Break()` -> actor resets without acknowledging.

### 6.5 Compaction, PITR, Deletion (`DeleteAll`), Phantom Hygiene & Offline Export
- **Local-Cache Size-Ratio Compaction:** Runs every `2s` (bounded to 32 workers) when `logBytesSinceSnapshot >= max(128 KiB, COMPACTION_RATIO * snapshotBytes)`. Fold published LTX pages in `emptyDir` (**no bucket `LIST` or `GET` for compaction inputs**). Upload a unique snapshot and history index under `data/do/<ns>/<actor>/<generation>/snapshot/`, verify both by readback, then CAS the manifest without rolling back a newer tail. Bound replay independently of the ratio.
- **PITR:** Retain published batch boundaries, including the baseline and deltas required at the start of the recovery window (§15.2). Use post-CAS confirmation receipts, never pre-CAS timestamps, for time selection and reclamation. Deploy compatible readers before enabling new-format writes; a read-only canary must leave legacy actors rollback-safe. See the [rollout and clock bounds](r2.md#offline-export-and-retention).
- **Actor deletion and release:** `DeleteAll()` CAS-publishes a tombstone before acknowledgement; recreate under a new generation. Release even empty actors by manifest CAS, preserving fencing history.
- **Offline Export CLI (`doctl export`):** A standalone CLI (`doctl export <ns> <actor_id> [--at-time <rfc3339> | --at-txid <n>] -o out.sqlite`) reads directly from `data/do/<ns>/<actor>/`, compacts snapshot + trailing LTX logs via `superfly/ltx`, and writes a local `.sqlite` file **without waking any live pod**.
- **Active-Stream Leadership Preservation, Hibernation Helpers & Ordered Post-`OutputGate` Broadcasts:**
  - **Never expire leadership while `activeStreams > 0`.** Idle eviction (`IDLE_DB_CLOSE_DELAY_S`, default `15s`) closes *only* the SQLite handle (+3 FDs + 128 KiB cache) and reopens it lazily on the next stream message.
  - `StreamHub` keeps lightweight per-stream state in Go RAM: `AcceptStream(conn, tags)`, `GetStreams(tag)`, per-stream metadata attachments, and `SetAutoResponse(ping, pong)` (handled directly at the connection layer without opening SQLite or touching the actor turn goroutine).
  - **Ordered Post-`OutputGate` Broadcast Dispatcher (`BroadcastDispatcher`):** Durable broadcasts (e.g., chat messages) must never be pushed directly from the turn goroutine (risks "ghost messages" if the pod crashes before LTX upload) and must never be pushed independently from concurrent caller goroutines after group-commit wakeups (risks delivering `seq=N+1` before `seq=N`). Instead, turns call `ctx.EmitBroadcast(event)` into a per-actor ordered queue tagged with `targetSeq`; a single lightweight `BroadcastDispatcher` goroutine waits on `outputGate.Wait(ctx, targetSeq)` and fans out to `StreamHub.GetStreams(tag)` strictly in commit order.
  - **Ephemeral vs. Durable Broadcasts:** Non-durable presence/typing events (`ephemeral.broadcast`) bypass SQLite and object storage entirely via `StreamHub` (`$0` blob API cost, `<1ms` latency).
  - **Slow-Consumer Protection:** Each stream uses a bounded non-blocking outbound buffer (e.g., 64 frames). If full, `StreamHub` drops the slow stream cleanly so the client reconnects and catches up from SQLite using monotonic `after_seq`.

### 6.6 Distributed Alarms (SQLite Source of Truth + 16-Shard Time Index)
Replacing per-pod `alarms/<node_id>/...` with a **fixed 16-shard time index** eliminates orphan adoption across crashes and rolling deploys:

- **Source of Truth (`_do_meta` table in actor SQLite):** Stores `(alarm_at_ms, retry_count, indexed_hint_key)` atomically with user SQL writes (`SetAlarm`, `GetAlarm`, `DeleteAlarm`, `DeleteAll`).
- **16-Shard Wake Index:** `meta/alarms/<shard_00..0f>/<asc_at_ms>/<ns_hash>/<actor_id>`, where `shard = fnv1a(ns_hash || actor_id) & 0x0f`.
  - Moving an alarm **earlier** writes the hint synchronously before commit (write-ahead; never late); moving **later** or deleting removes the old hint asynchronously.
  - Each healthy non-draining pod scans only the shards it owns via existing rendezvous hashing (`16 LIST`s fleet-wide every `5–10s`, $O(1)$ regardless of pod count) and fires due entries via normal internal RPC `TriggerAlarm(ns, actor_id)` (which also deletes stale hint keys if `_do_meta.alarm_at_ms` no longer matches).
- **Cloudflare-Compatible Semantics:**
  - **1 alarm per actor** (multiplex multiple schedules in user SQL tables via `MIN(due_at)`).
  - **At-least-once delivery**, **single-flight execution** per actor (duplicate shard triggers while running are dropped), **`15m` wall-time cap** (external I/O runs outside the turn loop via `ActorContext`).
  - **Exponential backoff retries** on failure (`2s, 4s, 8s, 16s, 32s, 64s` — up to 6 retries), passing `AlarmInfo{RetryCount, IsRetry}` to the handler.

---

### 6.7 Local SQLite lifecycle: activation, eviction, and recovery

**One database per actor does not mean one file per actor on every pod.** Only the serving pod needs a working copy, in its disk-backed `/data` `emptyDir`. On first access, `ActorManager` coalesces concurrent opens, claims the actor, and either creates an empty database for a new generation or restores the snapshot and contiguous batches referenced by its committed manifest (§15.2). A missing local file is a cache miss, **not** evidence of a new actor. Local SQLite `COMMIT` alone never authorizes a success response.

| Action | When it is safe | What is reclaimed |
|---|---|---|
| **Close the SQLite handle** | After `IDLE_DB_CLOSE_DELAY_S` (default 15s), or under the open-handle LRU limit, once no turn or WAL reader is using it and committed frames have been captured. A quiet room can keep its live streams and ownership. | Connection, SQLite page cache and file descriptors. The database **remains on disk** and reopens lazily. |
| **Evict the actor from the pod** | After an idle grace period or under cache pressure: atomically stop admitting work to this instance and recheck that its mailbox is empty, no request/turn or local background task is in flight, no streams remain, and no commit, response or output depends on this instance. If a request raced the idle check, serve it or reroute it; never silently drop it. | Once the committed state is recoverable, conditionally release ownership, close remaining handles, remove **only this local incarnation’s directory**, and drop its runtime entry. The next request reactivates the actor. Never delete the durable manifest, snapshot or log as part of local eviction. |

An empty mailbox alone does not mean idle: A waiting for `CallActor(B)` is still handling a request. For durable asynchronous sends, persist A’s outbound message with A’s state change, and have B deduplicate its ID in the transaction applying the effect. A pending send or future alarm need not pin A **only if a recoverable wake-up or scan can find it after eviction without new traffic to A**. The node lease detects failed owners; it is not an actor idle timer.

**Bound the working set before accepting work:**

- **Disk:** Track SQLite, WAL/SHM, cached LTX and restore/compaction temporary bytes. Reserve space before growth or restore and enforce a maximum actor size. Evict least-recently-used *eligible* actors by bytes. For the example 10 GiB volume, starting eviction at 7 GiB and reclaiming to 5 GiB leaves headroom; validate thresholds against the largest supported restore. Configure Kubernetes `ephemeral-storage` requests and limits. `emptyDir.sizeLimit` is a last boundary, not a cleanup policy.
- **Memory:** Bound resident actors, open DB handles, pending commit and mailbox bytes, stream buffers and concurrent restores per pod. The 128 KiB SQLite cache setting is not a total memory cap. Stream large snapshots to disk rather than materializing them via `Get() []byte`. If no safe victim or reservation is available, reject/defer new work; never discard pending writes to make room.

| Failure | Recovery behavior |
|---|---|
| Container/process restarts **inside the same pod** | Kubernetes [`emptyDir`](https://kubernetes.io/docs/concepts/storage/volumes/#emptydir) survives a container crash. The restarted process has a fresh node identity; a surviving file may contain speculative state. For v1, discard the previous process’s local cache at startup and recover ownership and committed state through the normal activation path. |
| Pod replaced or killed | A replacement pod gets a new `emptyDir`. Graceful shutdown drains and releases actors; after abrupt loss, a survivor fences the old owner and restores each actor **on demand**, not the whole pod’s cache at once. |
| Node dies | Assume every local copy on that node is gone. The same recovery path applies. Surviving nodes need disk, memory and restore capacity; recovery time includes detection, claim, download and replay. Under §15.2, acknowledged mutations survive provided their manifest and referenced data survive. A lost reply is an unknown outcome: retry with the same idempotency key. |

**Acceptance tests:** Cycle through more cold actors than fit locally and verify disk bytes and resident entries fall after eviction. Fill the cache with busy actors and verify backpressure instead of unsafe deletion. Race a request with eviction; then restart the container with stale files present and replace the pod with an empty volume. In both cases, recover the same acknowledged history from the bucket.

---

## 7. External & Inter-Pod API Design (gRPC & REST)

### 7.1 External gRPC Contract (`proto/actor/v1/actor.proto`)
```protobuf
syntax = "proto3";
package actor.v1;

service ActorService {
  rpc Invoke(InvokeRequest) returns (InvokeResponse);
  rpc Stream(stream StreamMessage) returns (stream StreamMessage);
}

message InvokeRequest {
  string namespace = 1;
  string actor_id = 2;
  string method = 3;
  bytes payload = 4;
  string idempotency_key = 5;
  map<string, string> metadata = 6;
}

message InvokeResponse {
  bytes payload = 1;
  map<string, string> metadata = 2;
}

message StreamMessage {
  string namespace = 1; // required on first frame
  string actor_id = 2;  // required on first frame
  string type = 3;
  bytes payload = 4;
}
```
Optional typed domain `.proto` services can route through a shared gRPC interceptor reading `x-actor-namespace` and `x-actor-id` metadata headers.

### 7.2 REST / HTTP & WebSocket API (Port 8080)
- `POST /v1/actors/{namespace}/{actor_id}/{method}` (`Idempotency-Key`, `X-Request-Timeout-Ms`).
- `GET /v1/actors/{namespace}/{actor_id}/ws` — WebSocket upgrade backed by `StreamHub`; on leader migration closes with `1012 Service Restart` so clients reconnect with jittered backoff.
- Always drain/bound response bodies so unread bodies never stall graceful handoffs.

### 7.3 Inter-Pod Forwarding, Transparent Stream Proxying & Sharded Connection Pool (Port 7000)

Any DO pod can receive an external `Invoke`, `Stream`, or WebSocket request for an actor currently owned by a different pod. Internal port `:7000` (protected by K8s `NetworkPolicy` + **mTLS** or HMAC-SHA256 v2 token with 30s clock window + 60s nonce replay cache) exposes:

```protobuf
service InternalActorService {
  rpc ForwardInvoke(InvokeRequest) returns (InvokeResponse);
  rpc ForwardStream(stream StreamMessage) returns (stream StreamMessage);
}
```

**Reused pod IPs: verify the destination before dispatch.** With a limited Kubernetes IP pool, a successful connection to A’s cached IP may now reach B. Use internal gRPC metadata on both `ForwardInvoke` and `ForwardStream`; do not trust or forward client-supplied values:

- Send `x-expected-node-id` from the chosen route. The receiving pod compares it with its **own process-boot `node_id`** on every call or stream open, including on pooled connections. Reject a missing ID; return `WrongNode` on mismatch **before** actor activation, mailbox enqueue, or stream registration. This routing check is in addition to peer authentication, not a replacement for it.
- For a known owner, also send `x-expected-epoch`. Admit work only on the matching owned actor epoch; otherwise return `ActorMoved` before dispatch. For cold preferred-owner placement there is no known epoch: check the node ID, then claim or resolve ownership under §5 before serving. Neither check replaces the commit fence in §15.2.
- On `WrongNode`, invalidate the stale route and retire the connection pool for the **expected node ID**, not all connections to that IP. Reread the actor manifest and resolve its owner via `meta/nodes/<node_id>.json`. If the manifest still names A, do not substitute B merely because it answered: reroute on release, or verify A’s lease expired and win the conditional takeover. Apply bounded backoff rather than repeatedly dialing the known-wrong endpoint.

**Acceptance test:** C caches `room-42 → (A, IP X, epoch 7)`. Kill A and assign X to B with a fresh node ID. C’s stale unary and stream forwards must receive `WrongNode`; B must execute zero turns and register zero streams. After a valid takeover to epoch 8, a refreshed route succeeds; a forward addressed to the correct node but epoch 7 still gets `ActorMoved`.

- **Transparent `ForwardStream` Proxy:** When a non-leader pod receives `ActorService.Stream()` (or a WebSocket upgrade at `/v1/actors/{ns}/{id}/ws`), it reads the first frame `(namespace, actor_id)`, resolves the leader via `Router.ResolveOwner` (`RouteCache` -> `leader.json` -> `preferredOwner` rendezvous hash), and pipes frames bidirectionally over `InternalActorService.ForwardStream` to the leader (enforcing `x-forwarded-hops <= 2` loop protection).
  - On the leader, direct and proxied streams are indistinguishable inside `StreamHub` and both keep leadership alive (`activeStreams > 0`).
  - If a **proxy pod** crashes or drains (`SIGTERM`), only streams routed through that proxy disconnect (`codes.Unavailable` / WS `1012`) and reconnect via `after_seq`; the actor on the leader pod is completely untouched.
- **Why NOT a Single Inter-Pod HTTP/2 Connection (`map[nodeID]*grpc.ClientConn`):**
  A single `*grpc.ClientConn` in `grpc-go` dialing a single pod IP opens **1 TCP connection** and hits 4 bottlenecks when carrying mixed unary RPCs and long-lived proxied streams:
  1. **Default `MaxConcurrentStreams = 100`:** `grpc-go` servers default to 100 concurrent HTTP/2 streams per connection. Even a modest burst of proxied streams stalls all `ForwardInvoke` calls unless raised explicitly.
  2. **TCP & HTTP/2 Flow-Control HoL Blocking:** One large unary payload or heavy broadcast fan-out saturating the shared connection window (`InitialConnWindowSize`) or triggering a TCP retransmit stalls every other actor sharing that socket.
  3. **Single `loopyWriter` Serialization:** `grpc-go` runs 1 writer goroutine per TCP connection, saturating around ~30k–60k small frames/sec (plus TLS encryption on a single core).
  4. **Slow Dead-Socket Detection:** Without explicit gRPC keepalives, half-open TCP sockets after a peer `SIGKILL` can hang until OS TCP retries expire.
- **Recommended Sharded Inter-Pod Pool (`1` Control/Unary + `K = 4` Stream Conns per Peer):**
  - Maintain **`1` dedicated unary/control `*grpc.ClientConn`** (`ForwardInvoke`, `TriggerAlarm`) plus **`K = 4` actor-sharded stream `*grpc.ClientConn`s** (`pool[nodeID].streams[fnv1a(actorKey) % 4]`) per live peer.
  - **Tuning:** Set `grpc.MaxConcurrentStreams(10000)` per conn (`40,000` concurrent proxied streams per peer pair), `InitialConnWindowSize(16 MiB)`, `InitialWindowSize(1 MiB)`, and aggressive keepalives (`Time: 15s`, `Timeout: 5s`, `PermitWithoutStream: true`) with matching server `EnforcementPolicy`.
  - **Why this hits the sweet spot:** Heavy broadcast fan-out can **never** starve `ForwardInvoke` or `TriggerAlarm`, per-actor stream ordering is preserved via deterministic actor hashing, parallel TLS/HTTP2 writers scale across CPU cores, and FD overhead remains tiny (e.g., `5 peers × 5 conns = 25 TCP sockets` in a 6-pod cluster; `245` sockets even at 50 pods).
- **Error Classification Matrix (Unary `ForwardInvoke`):**

| Error Tag | Meaning | Internal Proxy Auto-Retry? |
| :--- | :--- | :--- |
| `RequestNotDelivered` / `WrongNode` / `ActorMoved` | Confirmed not dispatched (e.g., dial failed before send, or receiver rejected identity/epoch before enqueue). A connection drop **after send** is ambiguous, not evidence of non-delivery. | **Yes** (up to 4 retries with jittered backoff `0-500ms..2-4s`, unary buffered payloads only) |
| `Overloaded` (`429` / `ResourceExhausted`) | Actor mailbox full or wait time exceeded | **NEVER** (prevents retry storms) |
| `RequestDelivered` / ambiguous drop | Leader crashed or dropped after turn started | **Only if method registered `Retryable: true`** (read-only/idempotent); otherwise return `codes.Aborted` / `503` so caller retries with `Idempotency-Key` |

### 7.4 External Service Integration & Multi-Replica Broadcast Pattern (e.g., Chat Service)

External microservices (such as a stateless `chat-service` terminating browser WebSockets/REST) do **not** need Redis Pub/Sub, Kafka, or cluster-topology awareness to broadcast room updates across replicas:

- **Gateway-Multiplexed Streams:** Each `chat-service` pod opens **1** `ActorService.Stream()` per active room it currently serves (even if 500 local browser users are viewing that room), tracks monotonic `lastSeq`, and fans incoming `message.created` events out to all local WebSocket clients. Writes go through `ActorService.Invoke("chatroom", roomID, "send_message", payload, idempotencyKey)`.
- **Gapless Failover (`after_seq`):** On DO leader rolling deploy, crash, or proxy restart (`codes.Unavailable`), `chat-service` reconnects with jittered backoff and sends `subscribe { after_seq: lastSeq }`. The leader registers the stream in `StreamHub` *before* querying `SELECT * FROM messages WHERE seq > ?` (preventing gaps between replay and live frames; clients deduplicate by `seq`).
- **Avoid Kubernetes gRPC L4 Pinning:** Never dial a standard K8s `ClusterIP` Service directly from `grpc-go` — `kube-proxy` load-balances TCP connections at L4, pinning all HTTP/2 traffic from a `chat-service` pod onto one single DO pod. Use either:
  1. **K8s Headless Service (`clusterIP: None`) + `grpc-go` `round_robin` LB** (simple, no service mesh), or
  2. **Envoy / Gateway API L7 Consistent Hashing on `x-actor-id`** (aligns with `rendezvousHash` so 95%+ of `Invoke` and `Stream` calls land directly on the leader with zero proxy hops).

```mermaid
flowchart TB
    U1["User A (Browser WS)"] --> CS1["Chat Service Pod 1"]
    U2["User B (Browser WS)"] --> CS2["Chat Service Pod 2"]

    CS1 -->|"Invoke send_message"| LB["Envoy L7 Hash or Headless gRPC LB"]
    CS1 <-->|"1 Multiplexed Stream per Room"| LB
    CS2 <-->|"1 Multiplexed Stream per Room"| LB

    LB -->|"Unary lands on non-leader"| PodB["DO Pod B (Non-Leader)"]
    LB <-->|"Stream lands on leader"| PodA["DO Pod A (Leader for room-42)"]
    LB <-->|"Stream lands on non-leader"| PodC["DO Pod C (Non-Leader)"]

    PodB -->|"Port 7000 Control Conn (ForwardInvoke)"| PodA
    PodC <-->|"Port 7000 Sharded Stream Conn (ForwardStream)"| PodA

    PodA -->|"SQLite Turn + LTX PUT + GET leader.json"| Bucket[("Object Storage")]
    PodA -.->|"Post-OutputGate Ordered Broadcast"| CS1
    PodA -.->|"Ordered Broadcast via Pod C Proxy"| PodC
```

---

## 8. Kubernetes Deployment & Graceful Shutdown

### 8.1 Recommended Kubernetes Topology
- **Workload:** `Deployment` (`replicas >= 3`, `maxSurge: 1`, `maxUnavailable: 0`, `minReadySeconds: 10`), `PodDisruptionBudget` (`maxUnavailable: 1`), `podAntiAffinity` + multi-AZ `topologySpreadConstraints`.
- **Storage:** `emptyDir: { sizeLimit: 10Gi }` at `/data`.
- **Identity:** EKS Pod Identity (`aws-sdk-go-v2`) or AKS Workload Identity (`azidentity`), scoped strictly to `<prefix>/v1/`.
- **Probes:** `readinessProbe` on `GET :7000/ready` every `2s` (`200` iff startup probe passed, lease held, and not draining; else `503`).

### 8.2 Graceful `SIGTERM` Handoff & Staggered Stream Disconnect

```mermaid
flowchart LR
    SIGTERM["1. Receive SIGTERM"] --> Unready["2. /ready returns 503"]
    Unready --> Delay["3. Serve normally during LB drain (15-20s)"]
    Delay --> Announce["4. Renew lease draining=true + send x-node-draining header"]
    Announce --> Stagger["5. Stagger local and proxied stream closes over 5-15s (WS 1012 / gRPC UNAVAILABLE)"]
    Stagger --> Handoff["6. Hand off actors hottest-first to newer-schema peers (32 concurrent)"]
    Handoff --> Flush["7. Flush LTX + CAS leader.json node=empty"]
    Flush --> Check{"All actors cleanly released?"}
    Check -->|"Yes"| Dereg["8a. Deregister lease (expires_ms=0) for instant peer takeover"]
    Check -->|"No"| KeepLease["8b. Keep lease active so peers wait for TTL expiry (safe)"]
    Dereg --> Exit["9. Close listeners and exit 0"]
    KeepLease --> Exit
```

- Set `terminationGracePeriodSeconds` > `SHUTDOWN_DELAY + STOP_TIMEOUT + 15s` (e.g., `60s`).
- During step 6, choose successors via rendezvous hashing filtered to peers with **`MaxSchemaVersion >= self.MaxSchemaVersion`** (preferring newer `BinaryVersion` during rolling deploys) so actors flow forward onto new pods and never bounce backward.

---

## 9. Failure Scenarios & Rebalancing

### 9.1 Failure Matrix
| Scenario | System Behavior | Data Loss | Recovery Time |
| :--- | :--- | :--- | :--- |
| **Hard pod crash / OOMKill** | Lease remains valid until `ExpiresMs`; peers fail forwarded calls to dead pod. | **Zero acknowledged loss** (unacked local WAL discarded). | **<= `LEASE_TTL_S` (20s)**; next request claims `Epoch+1` and restores LTX. |
| **Rolling deploy (`SIGTERM`)** | LB drains, streams close staggered (5–15s), actors hand off hottest-first to newer-version pods, `leader.json` cleared, lease deregistered. | **Zero loss.** | **Milliseconds** (clients reconnect with jitter). |
| **Network partition (isolated from bucket)** | Tier 1 soft-fences local reads at `< 6s`; Tier 2 hard-fences via `os.Exit(1)` at `<= 5s` (`1s` before `SafetyMargin`). | **Zero split-brain, zero acknowledged loss.** | K8s restarts pod with fresh `node_id`; old actors failover after TTL (`<= 20s`). |
| **Clock skew > 2s** | Detected via bucket HTTP `Date` header; immediate `os.Exit(1)`. | **Safe** (write proof is clock-independent; read fence has `SafetyMargin + 2s`). | Restarts once NTP stabilizes. |
| **Crash mid-takeover** | `leader.json` retains `From = old_epoch` (`From != Epoch`). | **Zero loss** (partial `Epoch+1` artifacts ignored). | Next claimant bumps to `Epoch+2` and restores from `old_epoch`. |
| **Handler panic / `ctx.Abort()`** | Active SQLite tx rolled back, unacked `OutputGate` broken, actor evicted cleanly. | **Zero corrupted state.** | Immediate on next request. |
| **Actor mailbox overload** | Rejects with `429` / `ResourceExhausted` (`Overloaded=true`); proxy does not retry. | **Zero loss.** | Immediate once backlog drains. |
| **Hot single actor** | Single-threaded per actor; saturates at 1 core / bucket write RTT. | N/A | **Application-level sharding** (split actor key). |

### 9.2 Hot-Node Rebalancing
Actors stay pinned to their leader to avoid cold restores and stream drops. When a pod runs hot (or after scaling out replicas), send **`SIGTERM`** (or roll the `Deployment`): hottest actors hand off first and redistribute evenly via rendezvous hashing. Automatic voluntary shedding is intentionally omitted to avoid thrashing complexity.

---

## 10. Cost Model, Scaling Economics & Safe Tuning Knobs

In this architecture, **storage bytes are negligible** (~`$0.02/GB-mo`; 100k DOs × 100 KB LZ4 LTX = 10 GB = `$0.23/mo`). Monthly spend is driven by:
1. **Object-store `PUT` requests** — scales with **writes/second (WPS)**, *not* total online DOs.
2. **Pod RAM & FDs** — scales with **simultaneously open SQLite DBs and live streams**.

*(In-region pricing baseline: AWS S3 Standard & Azure Blob Hot LRS = **`$5.00 / 1M` PUT/LIST**, **`$0.40 / 1M` GET**, `DELETE` free. Cloudflare R2 = `$4.50 / $0.36`, zero egress. Azure Premium Block Blob ZRS = **`~$2.33 / $0.19`**. AWS S3 Express One Zone = **`$1.13 / $0.03`**, `$0.11/GB-mo`.)*

### 10.1 Detailed Computation: 100,000 Online DOs @ 1,000 RPS (`2.592B req/mo`)
- **Fleet:** 6 pods × (4 vCPU / 16 GB RAM, 3 AZs): 100k idle streams ≈ 2.5 GB RAM; ~10k open SQLite DBs (`cache_size=-128`) ≈ 3.5 GB RAM + ~5k FDs/pod; ~167 RPS/pod (< 0.5 vCPU).
- **Compute:** `$900/mo` x86 on-demand → **`~$450/mo`** ARM64 (Graviton / Azure `Dps_v5`) + 1-yr Savings Plan.
- **O(N) Leases (6 pods @ 3.3s) + 16-Shard Alarms (5s) + 10 GB Storage:** `~$52` (leases) + `~$41` (alarms) + `$0.23` ≈ **`~$93/mo`**.
- **Sync LTX Commit Cost (`RPO = 0`, S3 Std / Azure Hot):** `1 PUT ($5.00/M) + 1 GET ($0.40/M) + ~15% compaction ($0.75/M)` = **`$6.15 / 1M commits`**. Reads cost **`$0`** in blob APIs.

| Traffic Mix at 1,000 RPS | Writes/sec (`Writes/mo`) | Compute (On-Demand) | Leases + Alarms + Storage | Blob Write APIs (`$6.15/M`) | **Baseline Total / mo** |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **95% Read / 5% Write** | 50 WPS (`130M`) | `$900` | `$93` | `$797` | **`~$1,790 / mo`** |
| **80% Read / 20% Write** | 200 WPS (`518M`) | `$900` | `$93` | `$3,188` | **`~$4,181 / mo`** |
| **50% Read / 50% Write** | 500 WPS (`1.296B`) | `$900` | `$93` | `$7,970` | **`~$8,963 / mo`** |
| **0% Read / 100% Write** | 1,000 WPS (`2.592B`) | `$1,200` | `$110` | `$15,940` | **`~$17,250 / mo`** |

#### Zero-Code & Simple-Tuning Savings (100k DOs @ 1,000 RPS, 50% Writes = 500 WPS)
| Stack Configuration | Compute | Blob APIs + Storage | **Total / mo** | Write Latency |
| :--- | :--- | :--- | :--- | :--- |
| **Baseline:** S3 Standard / Azure Hot + x86 On-Demand | `$900` | `$8,063` | **`~$8,963 / mo`** | 30–100 ms |
| **Azure Optimized:** Azure Premium Block Blob ZRS (`$2.87/M` commit) + ARM64 Reserved | `$450` | `$3,770` | **`~$4,220 / mo`** *(53% off)* | 10–25 ms |
| **AWS Optimized:** S3 Express One Zone (`$1.33/M` commit) + ARM64 Reserved + S3 Std DR snapshots | `$450` | `$1,775` | **`~$2,225 / mo`** *(75% off)* | **2–5 ms** |
| **+ Bursty Group Commit (`20ms` window on hot DOs, 2.5× batching)** | `$450` | `$740–$1,540` | **`~$1,190–$1,990 / mo`** | 20–45 ms |

*(Note: Never skip `GET leader.json` to save money — `GET` is only 6.5% of commit cost while `PUT` is 81%. Also note the **sparse-write limit**: `GROUP_COMMIT_WINDOW_MS` coalesces bursts on hot DOs, not isolated 1/min writes across 100k DOs; for >1,000 sparse WPS, storage-tier upgrades are the clean zero-complexity lever, and peer-replicated LTX is only considered if even S3 Express/Azure Premium exceeds budget.)*

### 10.2 Six Safe User-Facing Configuration Knobs
To make split-brain misconfiguration impossible, all safety-critical timings (`RenewInterval`, `SafetyMargin`, soft/hard fencing thresholds, `PRAGMA cache_size = -128`, `COMPACTION_MIN_BYTES = 128 KiB`, `WAL_CHECKPOINT_THRESHOLD = 8 MiB`) are derived or fixed internally. Operators tune **only 6 safe knobs**:

| Parameter | Default | Safe Range | Cost / Performance Lever | Trade-off |
| :--- | :--- | :--- | :--- | :--- |
| **`BUCKET_URL`** | *(required)* | `r2://...` \| `s3://...` \| `az://...` | R2 first; provider-specific adapters required | S3 Express is single-AZ (pair with periodic async snapshot copy to S3 Std for DR) |
| **`LEASE_TTL_S`** | `20` | `15` – `60` | Internally derives `RenewInterval = TTL/6`, `PeerListInterval = TTL/6`, and two-tier fences; raising to `36–60s` cuts fixed lease costs **2×–3×** | Longer unavailability after hard pod crash (`SIGKILL`) |
| **`GROUP_COMMIT_WINDOW_MS`** | `0` | `0` – `20` | Coalesces concurrent/burst writes per actor into 1 LTX `PUT` (**2×–5×** fewer PUTs on hot DOs) | Adds up to `window` ms to write latency |
| **`IDLE_DB_CLOSE_DELAY_S`** | `15` | `5` – `300` | Closes idle SQLite handles (+3 FDs) while keeping live streams & leadership intact | Shorter delay adds ~0.2ms reopen latency on intermittent messages |
| **`MAX_OPEN_DBS_PER_POD`** | `2500` | `500` – `10000` | Hard LRU ceiling on open SQLite RAM & FDs per pod | Too low causes DB open/close thrashing under high active-actor concurrency |
| **`COMPACTION_RATIO`** | `1.0` | `1.0` – `4.0` | Triggers compaction when `log >= ratio * snapshot`; raising cuts compaction PUTs **2×–4×** | Slightly longer cold takeover restore time |

### 10.3 Recommended Presets by Workload
| Workload Profile | Storage Tier | Recommended Knobs |
| :--- | :--- | :--- |
| **Read-Heavy SaaS / AI Agents** (100k DOs, 95% reads, 50 WPS) | S3 Standard / Azure Hot + ARM64 | `LEASE_TTL_S=36`, `GROUP_COMMIT_WINDOW_MS=0`, `IDLE_DB_CLOSE_DELAY_S=30`, `COMPACTION_RATIO=2.0` |
| **Bursty Hot Rooms / Games / Collab** (2k hot DOs, 500–2k WPS) | S3 Express One Zone / Azure Premium ZRS + ARM64 | `LEASE_TTL_S=20`, `GROUP_COMMIT_WINDOW_MS=15`, `IDLE_DB_CLOSE_DELAY_S=15`, `COMPACTION_RATIO=2.0` |
| **High-Write Sparse State** (100k DOs, 500–1.5k sparse WPS) | S3 Express One Zone (+ S3 Std DR) / Azure Premium ZRS + ARM64 | `LEASE_TTL_S=30`, `GROUP_COMMIT_WINDOW_MS=0`, `IDLE_DB_CLOSE_DELAY_S=10`, `MAX_OPEN_DBS_PER_POD=3000`, `COMPACTION_RATIO=3.0` |

---

## 11. Language Evaluation: Go vs. Rust

### 11.1 Cost & Subsystem Reality Check
At 100k online DOs / 1,000 RPS (50% writes), blob `PUT`s dominate (`$1,700–$8,000/mo` — identical in Go and Rust) while compute is only `$450–$900/mo` in Go. Rewriting in Rust trims compute by only `~$200–$400/mo` unless density reaches **500k+ concurrent streams** or **>10k complex SQL queries/sec/pod**.

| Subsystem | Go | Rust | Advantage |
| :--- | :--- | :--- | :--- |
| **SQLite + Post-Commit WAL Tail Reader** | Pure-Go tail reader eliminates custom C VFS entirely! Works cleanly on `ncruces/go-sqlite3` (WASM, zero-CGO) or `mattn/go-sqlite3` (native C speed). | Zero-cost C FFI (`rusqlite`) with no CGO thread-pinning penalty. | **Tie / Slight Rust** for heavy SQL CPU |
| **LTX v3 & Compaction** | **`github.com/superfly/ltx` is native Go** (official encoder, decoder, rolling XOR checksum, O(1)-RAM streaming compactor). | No equally complete official crate. | **Go** |
| **500k–5M+ Live Streams / GC** | ~15–30 KB/conn + GC heap scan on huge live maps (fine at 100k ≈ 3 GB, heavy at 1M+). | Stackless `tokio` futures (~2–6 KB/conn), zero GC, 3×–5× denser. | **Rust** |
| **Async DST** | Isolate pure state machines (`lease`, `leadership`, `handoff`) for deterministic seeds. | Native single-threaded async DST (`LocalPool`/`turmoil`/`madsim`) over real async code. | **Rust** |
| **gRPC + REST + Cloud SDKs** | Best-in-class (`grpc-go`, `grpc-gateway`/Connect, `aws-sdk-go-v2`, `azblob`), 2×–3× faster delivery for Go teams. | Mature (`tonic`, `axum`, `object_store`), steeper async ramp-up. | **Go** |

### 11.2 Two-Way Door Guarantee
Because all durable and wire boundaries are strictly **language-neutral** — JSON `meta/` records, standard **LTX v3 (`LTX1`)** `data/` files, and **gRPC `.proto`** contracts — starting in Go is a **two-way door**. If scale later crosses 500k+ live streams or heavy SQLite CPU limits, a Rust data-plane binary can be rolled out side-by-side in the same Kubernetes cluster reading the exact same bucket with zero data migration.

---

## 12. Verification & Deterministic Simulation Testing (DST)

Build a **Deterministic Simulation Test suite** in Go over pure state-machine packages (`cluster/logic`: leases, leadership, handoff, schema fencing, 16-shard alarms, LTX replay) with abstracted `Clock`, `Store`, and `Transport`:
- Seeded (`math/rand/v2`) fault-injecting in-memory `Store`: `8% FailBefore` (503), `4% OutcomeUnknown` (applies then returns timeout/412), `4% FailAfter` (applies then 503), random pod crashes, clock skew spikes, GC/CFS pause injection (testing Tier 1/Tier 2 fences), and mixed `v1`/`v2` schema rollouts.
- **Invariants verified across 1,000+ steps × 50+ seeds:**
  1. Zero commits acknowledged after `leader.json` advances to a higher epoch.
  2. Every takeover restores a SQLite DB byte-for-byte identical to or strictly ahead of the last acknowledged commit (verified via LTX `PostApplyChecksum`).
  3. No `v1` pod ever overwrites or corrupts a `v2`-migrated actor.
  4. Once faults clear, every actor and every due alarm makes forward progress.

---

## 13. Phased Implementation Roadmap (Simplified)

| Phase | Scope | Exit Criteria |
| :--- | :--- | :--- |
| **Phase 1: Single-Node Actor Core** | `ActorManager` (`singleflight` + lifecycle states), decoupled turn goroutine (`BEGIN IMMEDIATE ... COMMIT`), `InputGate` (`PRAGMA user_version` migrations), `OutputGate` (caller-side wait), pure-Go post-commit WAL tail reader -> `superfly/ltx`, bounded mailbox (`Overloaded`), `ctx.Abort()`, optional `_do_kv`, unary gRPC + REST APIs. | Local CRUD/counter/panic/overload tests pass; `OutputGate` blocks responses on simulated flush errors; >500 single-actor RPS under bursty group commit. |
| **Phase 2: Single-Cloud Consensus & Durability** | R2 `Store` adapter and probe (§3.1), `PutIfSettled`, isolated Lease Keeper, LTX upload + manifest CAS (§15.2), restore-on-takeover, `DeleteAll()` tombstone, `doctl export` CLI. | `SIGKILL` chaos test during continuous writes: 0 acknowledged writes lost across 10k ops; `doctl export` produces valid `.sqlite` offline. |
| **Phase 3: Multi-Pod K8s Cluster & DST** | Internal gRPC proxy (`:7000`) with sharded peer pool (`1` unary/control + `K=4` stream conns, `MaxConcurrentStreams=10000`, keepalives) + `ForwardInvoke`/`ForwardStream`, $O(N)$ lease discovery (`LastModified` + immutable cache), `preferredOwner` rendezvous placement, strict retry classification (`RequestNotDelivered` vs `Overloaded` vs `Retryable: true`), `SIGTERM` hottest-first + schema-aware handoff (draining both local and proxied streams), K8s manifests (`Deployment`, headless `Service`, `PDB`, `NetworkPolicy`, Workload Identity), Go DST suite. | Zero-error `v1 -> v2` rolling deploy under load; DST passes across 50+ seeds including simulated GC/CFS pauses. |
| **Phase 4: Streams, Alarms & Production Hardening** | Local-cache size-ratio LTX compaction + seven-day PITR with exact-key collection of permanently unreachable data (§15.2), 16-shard distributed alarms (`_do_meta` + exponential backoff), `StreamHub` (bidirectional gRPC/WebSocket streams, tags, attachments, ping/pong auto-response, idle SQLite eviction while preserving leadership, ordered post-`OutputGate` `BroadcastDispatcher`, ephemeral broadcasts, slow-consumer eviction, staggered `SIGTERM` closes), OpenTelemetry + Prometheus, optional second cloud adapter. | 24h soak test at target scale with bounded RAM/FDs/disk; PITR restore verified via `doctl export --at-txid`; multi-replica chat broadcast soak passes with zero ghost or missing messages across leader & proxy restarts. |

---

## 14. Open Decisions to Align On
1. **Primary Cloud Provider (Phase 2 First Adapter):** Start with **AWS S3 / S3 Express One Zone** or **Azure Blob / Azure Premium ZRS**?
2. **SQLite Go Driver:** Now that the custom VFS shim is eliminated (pure-Go post-commit WAL tail reader works on any driver), choose **`ncruces/go-sqlite3`** (zero-CGO, trivial `linux/arm64` cross-compile) vs. **`mattn/go-sqlite3`** (CGO, 2×–4× faster CPU-bound SQL)?
3. **Domain API Style:** Generic `Invoke(namespace, actor_id, method, bytes)` envelope vs. domain-specific typed `.proto` services routed via gRPC metadata headers (`x-actor-namespace`, `x-actor-id`)?
4. **Target Scale & Durability Budget:** Confirm expected peak WPS, read/write ratio, concurrent stream count, and whether S3 Express One Zone (single-AZ hot WAL + async multi-AZ S3 Standard snapshots) or Azure Premium ZRS fits your DR/compliance requirements.

---

## 15. Production design review and roadmap to 99.99% and 99.999%

**Decision proposed:** Start with one region, three availability zones, and one storage provider. Keep the per-actor transaction, ordered execution, and replayable room stream. Treat the guarantees in §§1 and 9 as design goals, **not an SLA**. Where they conflict, the production release criteria below take precedence. A lease timeout is not a recovery-time bound, and storage-provider durability is not actor durability.

### 15.1 What counts as available?

Measure **logical client operations**, outside the cluster. A good write returns the correct durable result within the original client deadline; a good strong read returns a value consistent with the committed actor history within its deadline. Report the two rates separately so reads cannot hide a write outage. Count service-caused timeouts, overload for in-quota traffic, deploys, and failed handoffs. A retry only rescues the operation if it finishes before the original deadline. For streams, measure time to reconnect **and replay through the last missing sequence**, not just time to open a socket.

| Monthly objective | Bad operations allowed per million | Full-outage equivalent over 30 days at uniform traffic | When to use it |
|---|---:|---:|---|
| 99.9% | 1,000 | 43 min 12 s | Pilot internal SLO; no customer SLA |
| 99.99% (four nines) | 100 | 4 min 19.2 s | Single-region, multi-AZ production target |
| 99.999% (five nines) | 10 | 25.92 s | Separate promotion decision; not a property of running three replicas |

Budget incidents by **traffic affected × time affected × incident traffic rate relative to the monthly mean**. Example: if an AZ serving one-third of writes is unavailable for 60 s at average load, that costs 20 full-outage-equivalent seconds: **7.7% of the four-nines budget but 77% of the five-nines budget**. At 3× average load, that same incident alone exceeds the five-nines budget. Use observed request counts for the actual SLI: hot actors and stream proxies need not be evenly distributed.

### 15.2 Required safety changes before promising durability

1. **Make `leader.json` the authoritative commit record (§§5–6).** Store the actor generation, owner/epoch, committed head and checksum, snapshot reference, and actual committed schema version. Upload a uniquely named batch with `PutIfAbsent`, then use `PutIfMatch` on the manifest to advance the expected head in the expected epoch. **The successful manifest update is the commit point.** Only then release responses and durable events. A successor claims ownership on that same record and restores only the referenced, contiguous history. A late upload becomes an orphan; it cannot overwrite a newer batch. On ambiguous results, reconcile using a unique operation ID and durable history; do not infer failure from a timeout or an empty `LIST`.
2. **Keep live data out of age-based expiry (§6.5).** A room can write 2 KiB, miss the 128 KiB compaction threshold, and then be idle beyond retention. Its only acknowledged log must not expire. Publish and verify a replacement snapshot before collecting superseded data; also retain the baseline and deltas needed at the start of the historical recovery window. Compaction uses only published batches. Promise PITR at retained batch boundaries, not every intermediate transaction lost to coalescing.
3. **Fence deletion and recreation (§6.5).** CAS-publish a tombstone before acknowledging logical deletion. Recreate under a fresh generation. Clean up only the deleted generation, never a live actor prefix. Do not discard the ownership history just because an actor appears empty. Document physical backup-erasure time separately.
4. **Fence reads; make retries safe (§§4, 6–7).** A paused process also pauses its watchdog. For v1, validate owner/epoch and the committed head on strong reads, and refuse the read when correctness cannot be established. Give mutations durable idempotency: write request key, fingerprint and result in the same actor transaction; document the retry window. Unknown means *possibly committed*. Persist messages and their sequence before broadcast; clients deduplicate and advance only a contiguous cursor. Use a transactional outbox and idempotent recipient where external effects must eventually happen.
5. **Bound speculative work and rollback risk (§§5–6).** Cap unacknowledged bytes, batch count and oldest pending age per actor and per pod—not just mailbox depth. Pin one SQLite driver and verify capture across checkpoints, truncation and idle close/reopen: [SQLite normally checkpoints on last close](https://sqlite.org/wal.html). Record migrated `user_version`, not the maximum supported by the binary. A canary that merely reads a room must not prevent rollback.

**Durability claim after validation:** RPO = 0 for *acknowledged mutations* under pod or node loss, and under loss of one AZ only when both the committed data and its manifest survive in the remaining zones. Do not claim a bounded regional RPO/RTO from this design. For corruption or operator deletion, keep independently protected backups of both data and manifest; the recovery point is the latest **verified restorable** copy, not the scheduled backup time.

### 15.3 Smallest deployment that can target four nines

| Deployment | Authoritative storage | Important limitation |
|---|---|---|
| AWS: EKS across three AZs, regional ingress | S3 Standard for batches **and** manifests | [S3 Standard](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-class-intro.html) is designed for 99.99% availability; [service credits](https://aws.amazon.com/s3/sla/) start below 99.9%. Neither is an end-to-end actor-write guarantee. S3 Express One Zone plus async copies cannot give zero RPO for AZ loss, and its [listings are not lexicographically ordered](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html). |
| Azure: AKS across three zones, zone-redundant ingress | Blob ZRS for batches **and** manifests in a supported region | [ZRS](https://learn.microsoft.com/en-us/azure/storage/common/storage-redundancy) replicates synchronously across zones. Microsoft lists at least 99.9% availability for hot-tier writes; zone durability does not establish four-nines write availability. |

- **Operate on two zones at peak.** Provision the surviving zones for peak load **plus recovery**, without waiting for autoscaling. After loss of one evenly loaded zone, each survivor carries 50% more steady traffic. Verify ingress, DNS, identity, and the storage network path from every zone. A PDB is not protection from an involuntary zone loss.
- **Isolate recovery.** Budget concurrency separately for live traffic, restores, and reconnects. Shed speculative work before exhausting disk, memory, or storage throughput. On a bucket brownout, stop serving operations that cannot be validated; do not restart the entire fleet and turn a short dependency outage into a cold-restore storm.
- **Bound failover work, not just failure detection.** Declare maximum actor size and maximum replay bytes/batches. Recover by exact keys from the committed head. Let a new epoch reference a verified previous baseline rather than requiring a full snapshot upload before the first turn. Graceful deploys explicitly flush, release and transfer ownership without waiting for lease expiry. Measure failure to **first successful client operation**, including routing, replay and backlog. A candidate test target is p99 under 60 s for a declared actor-size/load envelope, not a universal RTO.
- **Budget the synchronous storage path.** An illustrative four-nines budget per million writes is 40 deadline misses for blob upload + manifest CAS after bounded retries, 30 for routing/recovery, 20 for ingress/application failures and 10 reserve. Attribute each bad operation once; correlated failures are not independent. At average traffic, a five-minute regional write outage exhausts the whole four-nines write budget. More pods cannot fix this.
- **Keep v1 narrow.** For chat: one mutation API, one resumable stream per room/gateway, durable sequences, bounded queues. Defer distributed alarms unless needed; before enabling them, cover rescheduling later and repairing missing hints for idle actors. Defer a second adapter and connection sharding until measured: [grpc-go](https://github.com/grpc/grpc-go/blob/master/server.go) does not default to a server limit of 100 streams; [R2's documented conditional operations](https://developers.cloudflare.com/r2/api/s3/conditional-operations/) do not include `DeleteObject`. If private SQLite/export is not a requirement, benchmark a managed multi-AZ transactional database before building the WAL and restore machinery.

**Cost correction to §10:** At its S3 Standard rates, one immutable PUT + one manifest CAS PUT is **$10 per million batches**, versus $5.40 for PUT + GET, before compaction/retries. Charge retained history by bytes written: 500 batches/s at 4 KiB yields about **5.3 TB over 30 days**, before snapshots. Benchmark sparse writes separately from hot rooms; only writes to the same actor coalesce.

### 15.4 Road from four to five nines

**Do not start by adding another region. Start by deciding which outage the service must stay writable through.** Five nines permits only 10 failed writes per million. One 30-second write-path interruption at average load already exceeds a 30-day budget, regardless of the number of pods. A successful zone drill cannot establish availability during a regional storage outage.

| Requirement | Design decision and trade-off |
|---|---|
| **Same regional failure scope; a tighter statistical SLO** | Keep the single-region design only if measured storage, ingress, deploy and recovery misses **together** fit the 10-per-million budget with headroom. Remove deploy-induced misses first. If cold recovery dominates, prewarm the busiest actors in another zone from committed data; promotion still requires authoritative fencing. A warm cache improves recovery latency but cannot authorize writes during a blob outage. |
| **Writes must continue during a regional blob-service outage, while compute remains healthy** | Move the synchronous commit and ownership decision to an established quorum-backed store across zones that can serve independently of blob. Store the recoverable mutation itself there, not just a pointer to an unavailable blob. Archive to blob asynchronously. This changes the §1 non-goal and cost model: benchmark a managed transactional store before implementing peer-replicated WAL. Never acknowledge from a lone pod as a fallback. |
| **Writes must continue through loss of the entire region** | Provision another region with capacity, independent ingress and usable actor state. Decide regional RPO **before** choosing replication. Asynchronous standby has nonzero RPO and needs a safe way to fence the old owner. For zero acknowledged loss and automatic promotion during a partition, use an established cross-region consensus system whose data-bearing quorum and failure-domain placement survive the declared fault. The isolated minority must refuse writes. Budget WAN commit latency, routing and client reconnect time. Two independent writable buckets plus DNS failover do not provide this guarantee. |

### 15.5 Promotion gates

| Stage | Evidence needed to promote |
|---|---|
| **Pilot → four-nines internal SLO** | Keep an independent ledger of acknowledged operations. On the real backend, pause an owner past takeover, delay an old upload, drop the commit response, delete/recreate with uploads in flight, and restore an actor idle past retention. Require **no acknowledged write lost, stale-owner commit, or duplicate logical mutation** in these drills. Run both sparse and bursty workloads. |
| **Four-nines customer SLA** | At peak, remove the **busiest AZ** immediately after lease renewal. Keep it down through takeover and backlog drain. Verify surviving zones sustain peak load; compare restored state with the ledger and count client deadline misses separately for reads and writes. Set the allowance in advance (e.g., one AZ event ≤10% of the monthly budget). Also exercise rolling deploy/rollback, regional blob throttling, and backup restore into a clean environment. Require representative monthly SLI history with margin—not one successful soak test. |
| **Five-nines consideration** | Repeat the drills against the **10-per-million** budget, including shared dependencies, with representative traffic and end-to-end probes. Model incident frequency as well as impact: repeated individually acceptable failovers must still fit the month. If claiming region survival, isolate the active region under load, prove exclusive ownership and the declared RPO on promotion **and failback**, and measure client recovery. Publish the failure scope, deadlines and backup objectives; if evidence or fencing is insufficient, keep the four-nines commitment. |
