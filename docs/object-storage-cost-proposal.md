# RFC: Reduce godo publication costs on R2, Amazon S3 and Azure Blob Storage

**Revised draft for review · 2026-12-18 · Baseline: godo `f1118af` · Reference comparison: workerd `12d79f4`**

> **Implemented & validated (2026-12-19):** See [architecture-evolution-v1-to-v3.md](architecture-evolution-v1-to-v3.md) for the self-contained `v1 → v2 → v3` design evolution, `workerd` comparison, and full benchmark compendium; [cost-optimization-validation-report.md](cost-optimization-validation-report.md) for measured `kind` + Miniflare R2 benchmarks, cost reductions, `doctl` PITR export proofs, and write-behind durability checks; [performance-profiling-report.md](performance-profiling-report.md) for the `2 CPU / 4 GiB` stress & `pprof` report; and [adaptive-eviction-proposal.md](adaptive-eviction-proposal.md) for pressure-aware smart idle-actor eviction.

## 1. Decision

Keep one authoritative `leader.json` per actor and **make its conditional update do more work**:

1. **Carry a bounded journal in `leader.json`** using a canonical **JSON header + length-prefixed binary payload trailer** (avoiding JSON+base64's 33% bloat, with optional zstd compression on inline/packed payloads and a **64 KiB** trial budget). Move older entries into **single-object immutable `.seg` segments** (combining index metadata and packed LTX payloads) only when the journal fills past a minimum seal threshold.
2. **Piggyback PITR confirmation (`observed_ns`) onto the next manifest CAS** (or onto a seal, release, or takeover claim CAS, with a short idle debounce for the final write of a burst). This eliminates ~99% of separate `.ack` PUTs on active actors while preserving `godo`'s exact monotonic confirmed-by semantics.
3. **Ship high-ROI format-independent wins first:** eliminate the redundant warm admission `GET` in `router.localEpoch`, adopt `open_fresh` empty-actor creation (no eager `_do_requests` baseline on cold reads), parallelize independent pre-CAS uploads, fuse `PublishAndRelease` on drain/eviction, split advisory peer discovery (`meta/peers/`) from fail-closed heartbeats (`meta/nodes/`), and fix alarm scanning/repair (lexical early-stop `Walk`, 1–2 shards, daily namespace-scoped `RepairAlarms`, deferred postponement hints).

For a warm actor with room in the journal, an inline PITR batch needs **~1.06 PUTs and ~0.06 GETs amortized** (`$4.80/M` on R2, `$5.34/M` on S3, `$6.67/M` on Azure — slightly below `workerd`'s `$4.86 / $5.40 / $6.65` while retaining 7-day PITR and transactional `_do_requests` idempotency). External batches need one additional PUT. Sealing, claims, alarms, retries and snapshots cost extra. These are design targets, not measured production rates. Do not turn off PITR to hit a cost target.

**Optimize the bill, not the request count.** At the [example rates](#7-economics-break-even-tests-and-scenario-comparisons), avoiding one PUT or LIST page pays for **12.5 additional GETs** on R2 or S3, or **15.625 GETs** on Azure Hot ZRS. Retain verification reads. Introduce the journal only if it beats the optimized existing-format baseline on **total cost per distinct successful mutation** at the same durability, recovery and latency objectives. Implement one protocol with three adapters, one primary store per cluster. No external coordinator, shared multi-actor WAL or peer replication.

**R2 per-key throughput caveat:** Cloudflare R2 enforces roughly **one write per second to a single object key** (returning `429` above that rate; confirmed in `workerd`'s production cluster client). Rewriting `leader.json` sustains high per-actor durable commit frequencies on Amazon S3 and Azure Blob Storage, but on **R2** a single hot actor is bounded to ~1 durable publication group per second regardless of manifest encoding. Hot R2 actors needing higher write rates must batch more turns per group, opt into write-behind (`X >= 1s`), or promote an epoch-log hybrid (unique per-batch keys + periodic manifest checkpoints).

**Durable replies remain the default.** A service may opt selected namespaces into [write-behind](#optional-write-behind) with a crash-loss target of `X` seconds. This lets sequential callers share a publication without waiting for it, using lease-checked provisional replies (0 object-store RTTs) and an atomic `PublishAndRelease` CAS on clean drain. A successful graceful shutdown must persist all accepted writes in either mode.

### Changes to the [original proposal](go-durable-objects-proposal.md)

| Original sections | Proposed revision |
|---|---|
| §§1, 3, 5, 6.4, 15.2 | §§3.1 and 15.2 already override PUT-then-GET in §6.4. Keep manifest compare-and-swap (CAS) as the sole commit point. Permit a binary-framed CAS body to carry verified transaction bytes and piggybacked `observed_ns` confirmations; skip eager empty baselines via `open_fresh`. |
| §§1, 6.1, 8–9 | Relax the output gate only for explicitly provisional replies in opted-in namespaces (checked against the local monotonic lease) and optional lease-bounded reads. Keep single-writer fencing and the durable commit point. Require an atomic flush-and-release barrier before planned drain. |
| §§4, 5, 8, 9 | Keep monotonic heartbeat observation (`meta/nodes/`), epoch fencing, schema-aware routing and mTLS. Split sweepable advisory discovery (`meta/peers/`), skip warm admission `GET`s on resident owners, add passive HTTP `Date` clock-skew monitoring, and optimize handoff/dormancy. |
| §§6.1–6.3, 6.5–6.7, 7 | Keep serialized SQLite turns, pure-Go WAL tail capture, `superfly/ltx` v3, ordered output, idempotency (with optional bounded retention), offline export and independent alarm repair. Change storage layout (binary journal + single-`.seg` seals), batching policy, compaction floor and alarm/GC scheduling. |
| §§10–11 | Replace fixed multipliers, zero-cost reads and inferred capacity with counted operations, byte budgets, R2 per-key write limits and prices per provider. No language rewrite. |
| §§12–15 | Extend the existing fault simulations with `workerd`-style deterministic verdict scheduling, require real-provider conformance across R2/S3/Azure and use a reader-first format rollout. Keep availability objectives separate from durability. |

---

## 2. How godo works at a high level

`godo` implements Cloudflare-style **Durable Objects** in Go on Kubernetes with **zero external control plane**: no etcd, Raft cluster, ZooKeeper, or shared SQL database. The only shared infrastructure between stateless pods is a strongly consistent object store (Cloudflare R2, Amazon S3, or Azure Blob Storage) supporting conditional `PUT` (`If-None-Match: *` and `If-Match: <etag>`).

Each actor (`namespace`, `actor_id`) is a **single-writer SQLite database** that lives in local pod disk while active and persists its authoritative history to object storage.

```mermaid
flowchart LR
    C["Clients (HTTP / gRPC / WebSocket)"]
    IP["Ingress Pod (Router)"]

    subgraph OP["Owner Pod (Single Writer per Actor)"]
        direction TB
        M["Actor Manager (Mailbox & Concurrency Limits)"]
        TL["Serialized Turn Loop (actor/gate.go)"]
        SQL["Local SQLite DB (WAL mode, 1 conn)"]
        CAP["Pure-Go WAL Tail Capture + superfly/ltx Encoder"]
        OG["Output Gate (Events + Replies)"]
        LK["Lease Keeper (Isolated Control Client)"]
        M --> TL --> SQL --> CAP --> OG
    end

    subgraph OBJ["Primary Object Store (R2 / S3 / Azure)"]
        direction TB
        L["meta/do/{ns}/{actor}/leader.json (CAS Commit Point)"]
        D["data/do/{ns}/{actor}/{gen}/ (Snapshots, .seg, .ltx)"]
        N["meta/nodes/{boot}.json (Fail-Closed Heartbeats)"]
        P["meta/peers/{boot} (Advisory Discovery)"]
        A["meta/alarms/... (Wake Hints)"]
    end

    C --> IP
    IP -->|"mTLS gRPC forward (cached route / rendezvous)"| M
    CAP -->|"Conditional PUT (CAS)"| L
    CAP -->|"Immutable .seg / .ltx / hints"| D
    CAP -.->|"New or earlier wake hint"| A
    LK -.->|"Lease Renewal"| N
    IP -.->|"Peer Discovery (LIST)"| P
    OG -->|"Reply only after CAS proof"| C
```

### Core lifecycle & safety model

1. **Discovery & Routing (`internal/cluster/router.go`):** Pods publish heartbeats and discover live peers via object storage. Cold actors are placed deterministically via rendezvous hashing (respecting schema compatibility and draining flags). Warm calls route directly to the owning pod over mTLS gRPC.
2. **Claim & Fencing (`durable/publisher.go`, `durable/lease.go`):** To own an actor, a pod checks that no live owner holds it (two fresh local monotonic `GET`s of the old owner's heartbeat spanning a full `LeaseTTL`, avoiding UTC clock assumptions for ownership), then performs a conditional CAS on `leader.json` advancing `epoch` and writing its `owner` boot ID.
3. **Serialized SQLite Turns (`actor/turn.go`, `actor/gate.go`):** Every invocation runs inside one serialized `BEGIN IMMEDIATE` SQLite transaction (no external I/O allowed inside a turn). Mutations check and insert `(idempotency_key, sha256(request), response)` into `_do_requests` inside the **same** SQLite transaction, giving atomic request deduplication.
4. **Durability Gate (`durable/history.go`):** After SQLite commits locally, the changed pages are captured into an LTX v3 delta, grouped across queued turns if batching is enabled, and committed by conditional CAS on `leader.json`. The **output gate** holds replies, errors, dependent reads, WebSocket stream broadcasts, and `AfterCommit` callbacks until the store proves the CAS succeeded and the local lease is still valid.
5. **Recovery & Offline Export (`durable/history.go`, `durable/export.go`):** On failover or reacquisition, a successor reads `leader.json`, walks the exact SHA-256-bound history back to the covering snapshot (no `LIST` dependency), replays verified LTX files into a fresh local SQLite database, validates checksums, and resumes serving. `doctl` performs read-only offline SQLite exports at latest or any 7-day PITR boundary without claiming ownership.

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Ingress Router
    participant O as Owner Pod
    participant S as Object Store (R2/S3/Azure)
    participant N as Successor Pod

    Note over O,S: Warm Durable Mutation (Revised Protocol)
    C->>R: Mutate(key, idempotency_key, payload)
    R->>O: Forward via cached route (mTLS)
    O->>O: BEGIN IMMEDIATE -> check/insert _do_requests -> COMMIT
    O->>O: Capture WAL frames -> LTX v3 -> fold group
    O->>S: CAS PUT leader.json (inline LTX + prev observed_ns)
    S-->>O: 200 OK (new ETag)
    O->>O: Record observed_ns in memory and release Output Gate
    O-->>R: Response
    R-->>C: Response

    Note over O,N: Owner Crash & Failover
    O--xO: Process crashes
    C->>N: Next request (retry same idempotency_key)
    N->>S: GET leader.json + 2 monotonic heartbeat GETs (TTL)
    N->>S: CAS PUT leader.json (owner=N, epoch+1, stamp head observed_ns)
    N->>S: Fetch covering snapshot + .seg/.ltx chain (verified SHA-256)
    N->>N: Replay LTX into fresh SQLite DB and verify PostApplyChecksum
    N->>N: Lookup idempotency_key in _do_requests -> return stored response
    N-->>C: Exact deduplicated response (no double execution)
```

---

## 3. How Litestream works — and how godo leverages it

`godo` does **not** run the `litestream` daemon as a sidecar. Instead, it embeds **Litestream's core replication data format and Go library ([`github.com/superfly/ltx`](https://github.com/superfly/ltx) v0.5.3)** paired with `godo`'s own synchronous pure-Go SQLite WAL tail reader (`internal/sqlite/wal.go`) and CAS-fenced publisher (`durable/`). Understanding how Litestream works explains both why `ltx` fits `godo` so well and where `godo` intentionally diverges.

### How Litestream works

[Litestream](https://litestream.io/) is a standalone streaming replication engine for SQLite that continuously ships page-level changes from a single local SQLite database to object storage (S3, R2, GCS, Azure):

1. **SQLite WAL Mechanics:** In Write-Ahead Logging (`journal_mode=WAL`) mode, SQLite appends modified 4 KiB pages as 24-byte-header frames to `db.sqlite-wal` instead of modifying `db.sqlite` in place. A frame with `dbSize > 0` marks a transaction commit boundary; `db.sqlite-shm` (the WAL-index) stores two copies of `WalIndexHdr` recording the committed frame count (`mxFrame`), WAL generation salts (`salt1`/`salt2`), and cumulative checksum.
2. **Preventing Unreplicated Checkpoints:** Litestream opens a long-lived read transaction on SQLite so SQLite's own auto-checkpointing cannot overwrite WAL frames before Litestream has read them. Litestream takes over checkpointing itself once frames are safely captured.
3. **Shadow WAL & LTX Generation:** Litestream polls/monitors the WAL, copies newly committed frames into a local shadow WAL, deduplicates multiple writes to the same page number, and encodes them into immutable **LTX (Log Transaction) v3** files (`superfly/ltx`). Each LTX file contains:
   - A header with `PageSize`, `Commit` (final DB page count), `MinTXID..MaxTXID`, `PreApplyChecksum`, and timestamp.
   - Sorted, unique changed pages compressed individually with **LZ4** blocks.
   - A trailer with **`PostApplyChecksum`** — a 64-bit rolling XOR checksum over `(pgno, page_bytes)` across the *entire* database, allowing any reader to mathematically prove that applying LTX file $k$ to state $k-1$ produced the exact bit-for-bit expected database.
4. **Tiered Compaction & PITR Restore:** Litestream asynchronously uploads L0 LTX files to object storage, periodically compacts them into higher levels (L1, L2, L3) and full snapshots, and restores a database to any timestamp by downloading the latest covering snapshot and replaying contiguous LTX files up to the target TXID/time.

### Why `godo` cannot run vanilla Litestream as a sidecar

| Requirement | Vanilla Litestream | `godo` Durable Objects |
|---|---|---|
| **Durability boundary** | Asynchronous background polling — SQLite commits return to callers *before* upload completes (potential data loss on crash). | **Synchronous output gate** — replies are withheld until object-store CAS proves durability (unless explicitly opted into write-behind). |
| **Multi-writer fencing** | Assumes one exclusive local writer; concurrent writers on two pods will corrupt or race bucket state. | **Strict single-writer fencing** via conditional `leader.json` CAS + monotonic leases across pods. |
| **Density & lifecycle** | Designed for 1–tens of long-lived databases per host with persistent background goroutines. | Multiplexes **thousands of ephemeral actors per pod** (`MAX_OPEN_DBS_PER_POD = 2500`), dynamically claiming, idling, evicting, and handing off actors. |
| **Atomic metadata binding** | Replicates SQLite bytes only; has no awareness of actor epochs, schema versions, alarm hints, or settlement proofs. | Atomically binds LTX position, SHA-256 digest, schema version, and alarm hint inside one `leader.json` CAS transition. |

### How `godo` leverages Litestream's design and `superfly/ltx`

`godo` adopts Litestream's proven WAL-to-LTX page-replication pipeline while replacing the asynchronous daemon with a tight, synchronous, per-actor Go engine:

1. **Synchronous Pure-Go WAL Tail Capture ([internal/sqlite/db.go](../internal/sqlite/db.go#L113-L277), [internal/sqlite/wal.go](../internal/sqlite/wal.go#L44-L123)):**
   - `godo` opens each actor's SQLite DB with `PRAGMA journal_mode=WAL`, `PRAGMA wal_autocheckpoint=0`, `PRAGMA cache_spill=OFF`, `PRAGMA page_size=4096`, and `SetMaxOpenConns(1)`.
   - Because each actor serializes turns on a single connection, no background read-lock trick is needed. Right after `tx.Commit()` succeeds inside `DB.Turn()`, ~120 lines of pure Go read the two native-endian `WalIndexHdr` copies in `-shm`, validate `salt1/salt2` and cumulative WAL checksums, `pread` only the new committed frames from `-wal` (`t.size()..end.size()`), and keep the last frame per dirty page number. Rolled-back frames past `mxFrame` are ignored automatically; zero C VFS shims are needed.
   - `DB.Checkpoint()` runs `PRAGMA wal_checkpoint(TRUNCATE)` **only** after the manifest CAS has confirmed `durable == db.Pos()`, ensuring speculative frames are never truncated prematurely.
2. **Rolling Page Checksums & LTX v3 Encoding ([internal/ltxlog/tracker.go](../internal/ltxlog/tracker.go#L24-L159)):**
   - `ltxlog.Tracker` maintains the per-page `ltx.Checksum` slice (at most 2 MiB for a 1 GiB actor at 4 KiB pages) and the rolling XOR database checksum `sum`.
   - `Tracker.Encode()` uses `ltx.NewEncoder` to write a standard LTX v3 file for every committed turn with `PreApplyChecksum`, sorted LZ4-compressed pages, truncation handling, and `PostApplyChecksum`.
3. **In-Memory Group-Commit Compaction ([actor/gate.go](../actor/gate.go#L49-L61)):**
   - When multiple turns batch into one publication group, `batch.publish()` invokes `ltx.NewCompactor` to merge their LTX buffers in memory into a single LTX delta (`MinTXID..MaxTXID`), deduplicating pages dirtied multiple times within the group before upload.
4. **Verified Restore, Folded Compaction Images & Standard Tooling ([internal/ltxlog/restore.go](../internal/ltxlog/restore.go#L25-L149), [durable/compact.go](../durable/compact.go#L63-L87)):**
   - On restore, `ltx.NewDecoder` replays the snapshot and each contiguous delta while pre-checking LZ4 v3 block lengths (preventing malicious/damaged headers from allocating GiBs of RAM) and verifying every page and trailer `PostApplyChecksum`.
   - During live execution, `durable/compact.go` folds every *published* LTX batch into a private unlinked image file (`s.image`). Background compaction streams a full LTX snapshot from `s.image` via `Tracker.Snapshot()` — **never touching the live speculative SQLite file** — and every external `.ltx` file remains directly readable by standard `ltx` tools and `doctl`.

```mermaid
flowchart TD
    subgraph Turn["1. Serialized SQLite Turn (internal/sqlite)"]
        T1["BEGIN IMMEDIATE + Handler + _do_requests INSERT"]
        T2["tx.Commit() appends 4 KiB frames to db.sqlite-wal"]
        T3["Pure-Go tail.capture() reads -shm WalIndexHdr + new -wal frames"]
        T1 --> T2 --> T3
    end

    subgraph LTX["2. superfly/ltx Pipeline (internal/ltxlog & actor/gate)"]
        L1["Tracker.Encode(): rolling XOR checksum + LZ4 LTX v3 delta"]
        L2["Group Commit: ltx.NewCompactor() merges N turns into 1 LTX delta"]
        L3["Private folded image s.image (applied only from verified batches)"]
        L1 --> L2
        L2 --> L3
    end

    subgraph Store["3. CAS-Fenced Storage (durable/)"]
        S1["Inline in leader.json binary trailer (small batches)"]
        S2["External .ltx / sealed .seg (large or rolled-over batches)"]
        S3["Tracker.Snapshot() -> full LTX snapshot (compaction)"]
    end

    subgraph Recovery["4. Failover Restore & Offline Export (doctl)"]
        R1["Read leader.json -> resolve covering snapshot + .seg/.ltx chain"]
        R2["ltx.NewDecoder(): verify Pre/PostApplyChecksum + LZ4 bounds"]
        R3["Atomic os.Link() verified db.sqlite (no sidecars)"]
        R1 --> R2 --> R3
    end

    T3 --> L1
    L2 --> S1
    L2 --> S2
    L3 --> S3
    S1 --> R1
    S2 --> R1
    S3 --> R1
```

---

## 4. What costs money today and how `workerd` compares

Today's [publisher](../durable/history.go#L199-L309) uploads the `.ltx`, creates a SHA-256-bound predecessor `.json`, conditionally advances `leader.json`, then attempts a create-only `.ack` for PITR — **all serially**. A [warm routed invocation](../internal/cluster/router.go#L329-L361) also calls `pub.Owner` (`GET leader.json`) before enqueueing, even when the actor is already resident at that epoch. A [read-only group](../actor/gate.go#L31-L61) validates the manifest a second time before releasing results. An empty generation eagerly writes a [separate runtime baseline](../actor/turn.go#L106-L145) (`_do_requests` snapshot + CAS + `.ack`) even for a cold read.

| Current path | PUTs | GETs | Serial RTTs | Scope |
|---|---:|---:|---:|---|
| Warm routed mutation, legacy | 3 | 1 | 4 | One new delta, cached route |
| Warm routed mutation, PITR | 4 | 1 | 5 | Includes synchronous `.ack` attempt |
| Warm clean read or exact retry | 0 | 2 | 2 | `localEpoch` + `Validate`; healthy receipt |
| Cold brand-new actor first read | 4 | 3 | ~7 | Claim + eager `_do_requests` baseline + `.ack` + validates |
| Cold brand-new actor first mutation | 8 | 2–3 | ~11 | Eager baseline (4 PUTs) + first mutation (4 PUTs) |
| Released actor acquisition, `d` deltas | 1 | `2d + 3` | `2d + 4` | Claim, snapshot, `d` serial links, `d` serial deltas, final validation |
| Successful ordinary PITR compaction | 3 | 2 | 5 | Snapshot, index, both readbacks, manifest CAS |
| New or changed nonempty alarm hint | +1 | 0 | +1 | Pre-CAS write on every schedule change, including postponement |

**Check against the implementation:** A temporary counting wrapper over `storetest.Memory` (one local routed peer, native SQLite, single-row counter, sequential calls, no background compaction) measured: after route warmup, one new mutation produced 3 or 4 PUTs and 1 GET; ten sequential reads produced 20 GETs; an exact retry produced 2 GETs and 0 PUTs; reacquiring the released baseline plus 100 deltas returned TXID 101 with 203 GETs and 1 CAS. See [restore](../durable/history.go#L132-L186), [acquisition](../durable/publisher.go#L196-L269) and [snapshot staging](../durable/compact.go#L314-L332).

### What `workerd` (`12d79f4`) does differently — and why

Analyzing Cloudflare's self-hosted [workerd cluster implementation][wd-push] at `12d79f4` (including its multithreaded `SharedCluster`, `LeaderLimits`, and late-drain updates) reveals both clever optimizations worth adopting and fundamental trade-offs `godo` should keep or handle differently:

- **Why `workerd` avoids writing `leader.json` on commits:** [push][wd-push] writes a merged, gzipped batch to a fresh unique key `log/<desc-session>/<asc-end>` (**1 PUT**), then verifies `leader.json` still names its epoch (**1 GET**, [current_epoch][wd-epoch]). This isn't just about PUT count: `workerd`'s source explicitly documents that **R2 returns `429` above ~1 write/sec to one key** ([client.rs][wd-r2-429], [lease.rs][wd-r2-pause]) and **stalls writes ~5.5s every 5 minutes** ([lease.rs][wd-r2-stall]). Avoiding `leader.json` writes on the commit path removes R2's single-key write ceiling entirely.
- **What `workerd` trades away:** [Takeover][wd-take] relies on strongly consistent `LIST` to discover the tail of the last opened epoch (`from` in `leader.json`), downloads up to 16 files in parallel ([restore][wd-log]), and normally **uploads an inherited snapshot** before CAS-opening the new epoch (costing 3 PUTs + 2–4 LISTs + `d+2` GETs on cross-node failover). A valid prefix ending at batch 99 looks identical to batch 100 disappearing after acknowledgement — a hash chain detects interior gaps, not a missing final suffix without an authoritative head. `workerd` also provides no PITR history, no built-in request idempotency table, relies on wall-clock `expires_ms` (fenced via HTTP `Date` skew `<= 2s`), and its peer discovery loop reads every peer record every 3s ($O(N^2)$ GETs at large pod counts).
- **High-value patterns `godo` *should* borrow from `workerd`:**
  1. **`open_fresh` empty-actor creation** (no baseline snapshot upload for empty DBs),
  2. **Dormant local cache** (`DORMANT_MAX = 65,536` in `workerd`: 0 bucket ops on same-node wakeup),
  3. **Passive HTTP `Date`-header clock-skew monitoring** at 0 extra requests (protecting `godo`'s 1-second PITR UTC bound),
  4. **Hedged bucket requests** (`http::prompt` pattern) for lease renewals/discovery against 1-in-8,000 tail stalls,
  5. **Provider-aware 409/429 handling & `1s` contended settle pause on R2**,
  6. **Deferred alarm postponement** (only new/earlier wakes block commits),
  7. **Deterministic simulation testing (`dst.rs`)** controlling verdict ordering (`Apply`, `FailBefore`, `FailAfter`, `Unknown`) of every pending bucket operation.

| Alternative | Warm PITR PUTs / GETs per group | R2 single-actor ceiling | Decision |
|---|---:|---|---|
| Tune existing format only (with Stage 2 fixes) | 4 / 0 (or `4/k` batched) | ~1 group/s | **Ship first.** Huge wins on reads, cold starts, alarms, and batched hot actors. |
| Original draft: 16 KiB JSON+base64 journal + `.idx`/`.pak` + separate `.ack` | 2.25 / 1.25 | ~1 group/s | **Superseded.** Separate `.ack` doubles PUTs; base64 + `.idx`/`.pak` thrashes seals (~3 writes/seal) and leaks `.idx` metadata forever. |
| **Revised: 64 KiB binary-framed journal + single-`.seg` seal + piggybacked `observed_ns`** | **1.0625 / 0.0625** (external: 2.0625 / 0.0625) | ~1 group/s (S3/Azure: high) | **Target design.** Matches/beats `workerd`'s write cost *with* PITR and exact head; halves restore GETs and eliminates unbounded `.idx` growth. |
| Epoch-only log (unique keys + `GET leader.json`) | 1 / 1 (without equivalent PITR proof) | High (no 1/s/key wall) | **R2-specific fallback** only if single-actor durable commit frequency > 1 group/s on R2 cannot be served by batching or write-behind. |

---

## 5. One portable storage contract

Today [configuration](../internal/config/config.go#L78-L107) parses all three schemes, but [godo](../cmd/godo/main.go#L60-L66) and [doctl](../cmd/doctl/main.go#L82-L93) reject non-R2 URLs. [Open](../durable/publisher.go#L46-L74) and [Export](../durable/export.go#L133-L142) construct R2 clients directly.

**S3 and Azure below are required implementation targets, not current support.**

| Proposed profile | Client and endpoint | Conditions and listing |
|---|---|---|
| `r2://bucket/prefix` · R2 Standard | Signed S3 endpoint, region `auto`, path-style addressing | [Conditional PutObject][r2-cas] (`412` and concurrent `409`), `ListObjectsV2` with continuation tokens; use the [uncached API][r2-consistency]. |
| `s3://bucket/prefix` · Amazon S3 Standard, general purpose bucket | AWS SDK for Go v2, regional endpoint, SigV4, default credential chain including workload roles | [Conditional PutObject][s3-cas], [ListObjectsV2][s3-list] through `NextContinuationToken`; [single-key atomicity and consistent GET/LIST][s3-consistency]. |
| `az://container/prefix` · Azure GPv2 Hot, flat namespace, block blobs, ZRS where available | Azure SDK for Go (`blockblob.Client`), explicit storage account and primary Blob endpoint, Microsoft Entra workload identity | [Conditional Put Blob][az-cas] (`x-ms-blob-type: BlockBlob`); flat [List Blobs][az-list] until `NextMarker` is empty, even after a short page. [ETag concurrency and strong consistency][az-consistency]. |

Introduce one provider factory for both commands and embedders. Preserve existing R2 configuration and `-local` behavior. Give the publisher independent lease and data transports; give `doctl` only a read client, with no write probe, lease, maintenance or migration. Support streaming reads, seekable create-only snapshot uploads, paged prefix walks (with early-stop support), and exact-key immutable deletion in addition to the [core Store](../internal/store/store.go). Fail startup for missing required capabilities. Never fall back to a different provider on error.

**Rules every adapter must pass:**

- **Strict conditional versioning:** Create with `If-None-Match: *`; replace only with `If-Match` on the exact ETag obtained with that body. Return the successful write's ETag (normalizing Azure's unquoted `List Blobs` ETags vs. quoted `GET`/`PUT` ETags). Treat ETags as opaque, not checksums or globally unique versions. Every new mutable transition changes the body with a fresh nonce; retries reuse the same guard, bytes and nonce. Use one condition per write. No multi-key atomicity.
- **Exact status + service-code classification:** A definite failed condition on the first attempt is a rejection. R2 uses `412` and can return `409` on concurrent conditional writes to the same key (today's `r2.go` treats `409` as a hard error and must be fixed to re-resolve/settle properly). [S3][s3-put] can return `412`, `409 ConditionalRequestConflict`, or `404` on guarded replacement: re-resolve, never rebase a stale write. [Azure][az-errors] reports `409 BlobAlreadyExists` for creation and [`412 ConditionNotMet`][az-common] for replacement; distinguish both from lease (`LeaseIdMissing`), policy, and other errors. Match operation and service code, not just HTTP status. Only a confirmed object absence counts as missing; [S3 can return 403][s3-get] without list permission. Never treat permission failures as empty actors.
- **No hidden write retries & provider-aware settlement:** Disable SDK automatic write retries that hide earlier outcomes (`aws.NopRetryer{}` / Azure retry policy disabled on writes). Tune Go `http.Transport` `IdleConnTimeout` below provider idle keep-alive close to reduce spurious `io.EOF` ambiguities; any lost response, untrusted success without a valid version, or potentially applied failure enters [settlement](../internal/store/settle.go). Make `PutIfSettled`'s contention pause provider-aware (`~1s` on R2 to avoid re-triggering R2's 1/s/key limit, vs. `50–100ms` on S3/Azure). Retry explicit `429`/throttling only within the caller's budget with jitter. Keep control traffic isolated and trial bounded request hedging (`workerd`'s `http::prompt` pattern: resend after 1.0–1.5s while keeping attempt 1 in flight, tagging hedged guarded writes as `OutcomeUnknown` on refusal) on lease renewals and peer discovery to ride out R2's ~5.5s stalls and 1-in-8,000 tail spikes.
- **Passive clock-skew monitoring (0 extra requests):** Record `local_now - http_Date_header` on every bucket response (as in `workerd`'s `Client::clock_skew_ms`). Expose skew in telemetry and alert/fence before local UTC drift exceeds `clockError` (1s), protecting PITR time-boundary correctness on all three clouds without extra RPCs.
- **Mandatory startup probe:** Keep the [startup probe](../internal/store/probe.go) on a unique key: create, list (verifying both visibility and lexical ASCII ordering across two probe keys), reject duplicate, read back, update, tombstone, reject stale guards and verify bodies and versions. Probe the actual configured endpoint. Check every list page and reject malformed or looping tokens. Assume no atomic snapshot across multi-page listings.
- **Portable keys & single-request uploads:** Store protocol fields in the body, not provider metadata. Preflight every generated key including the prefix: [R2][r2-limits] and [S3][s3-keys] limit keys to 1,024 bytes; also enforce [Azure naming and segment rules][az-names]. Keep all generated path segments pure ASCII (base64url + lowercase hex) so UTF-8 byte order (S3/R2) and UTF-16 code-unit order (Azure) are guaranteed identical — required for lexical early-stop alarm walks. Use single-request PUTs for now: the 1,152 MiB snapshot cap fits [S3][s3-size], R2 and [Azure Put Blob][az-put] (5,000 MiB since API version `2019-12-12`). On Azure, call `blockblob.Client.Upload` directly — never `azblob.Client.UploadBuffer`/`UploadStream`, which silently stages uncommitted blocks.
- **Operational isolation:** One exclusive prefix, no external mutation or age expiry of live objects. Never delete `leader.json` or `meta/nodes/<boot>.json`. Versioning, soft delete and backups can retain bytes after logical deletion; cost them separately. No reads from secondary replicas, CDNs or asynchronous mirrors. S3 Express One Zone, hierarchical Azure accounts and arbitrary S3-compatible endpoints need separate qualification. [Azure ZRS][az-zrs] is not regional failover.

---

## 6. Revised journal format, single-object `.seg` seals and piggybacked PITR

Use a new **manifest encoding**, not a second ownership key. Preserve `<prefix>/v1/meta/do/<namespace-hash>/<actor-id>/leader.json` and its CAS history. The format discriminator is distinct from the actor schema, binary release, generation and bucket prefix. Keep raw external `.ltx` files, verified snapshots and standard LTX compatibility.

### Binary-framed manifest & single-object `.seg` layout

The original draft used a 16 KiB JSON manifest with base64-encoded inline LTX payloads and split every seal into two separate objects (`.idx` + `.pak`). The real counter trace in §7 showed that design seals every ~3 writes (spending 2 PUTs + 2 GETs per seal) and retains `.idx` files forever. The revised layout fixes all three bottlenecks:

1. **Binary-framed manifest (`leader.json` v2):** Encode the manifest as a canonical compact JSON header terminated by `\n` (keeping `leader.json` inspectable and preserving canonical byte equality checks) followed by an optional length-delimited binary payload section containing raw (or zstd-compressed) inline LTX bytes referenced by `(offset, length, sha256)` in the header descriptors. This eliminates the 33% base64 expansion penalty completely.
   - **Trial bounds:** **64 KiB** total manifest budget, up to **32 descriptors**, inline candidate cap up to **8–12 KiB** compressed, plus an **anti-thrash spill rule**: never trigger a seal with fewer than `min_seal_entries` (e.g., 4) committed inline entries just to fit one large delta; stage that large delta externally as a `.ltx` file instead.
2. **Single-object `.seg` seals (`seg/<desc-epoch>/<asc-end-txid>-<op-id>.seg`):** Merge the sealed index and payload pack into **one immutable `.seg` file**: `[magic + header_len][canonical JSON index of descriptors + prev_seg ref + range][concatenated inline LTX payloads]`, hash-bound by SHA-256 to its successor `.seg` or manifest.
   - Halves seal overhead (`2 PUTs + 2 GETs → 1 PUT + 1 GET`) and halves restore `GET`s per segment.
   - **Bounded settlement horizon (no unbounded metadata leak):** In `godo`, `session.committed()` ([history.go](../durable/history.go#L313-L326)) only runs synchronously during an ambiguous `Publish()` bounded by `MaxPendingAge` (seconds/minutes); idempotency replays always read `_do_requests` in SQLite. Rejecting `committed()` lookups older than the 7-day PITR retention floor (already unreachable under any valid `MaxPendingAge`) lets the collector delete an entire `.seg` file once a verified replacement snapshot covers **every** entry in it and all entries are older than the 7-day cutoff.
3. **Piggybacked PITR confirmation (`observed_ns`):**
   - Each batch descriptor carries `started_ns` (pre-CAS lower fence) and `observed_ns` (post-CAS upper bound, `0` when first committed).
   - Immediately after batch $k$'s CAS returns 200, the publisher records `observed_ns = max(started_ns, now)` in memory.
   - **Zero-PUT confirmation on active actors:** Batch $k+1$'s CAS, a `.seg` seal, a clean release CAS, or a successor's takeover claim CAS stamps `entry[k].observed_ns` directly into the manifest (enforcing `entry[k].observed_ns >= entry[k].started_ns` and `entry[k+1].started_ns > entry[k].observed_ns`).
   - **Idle-tail handling:** If a warm actor receives no subsequent write within a short idle debounce (e.g., `2s–5s`), it emits one lightweight `.ack` for the burst's final head — or `doctl` can conservatively accept `leader.json`'s HTTP `Last-Modified + clockError` when `Latest` matches the manifest's current `transition_id` (zero `.ack` objects ever).
   - This preserves `godo`'s exact PITR safety model (today's [history.go](../durable/history.go#L301-L307) already acknowledges the client if `.ack` fails and repairs on the next turn/takeover) while cutting warm PITR PUTs nearly in half.

```mermaid
flowchart LR
    M["leader.json (<= 64 KiB) - JSON header + inline LTX binary trailer [k..k+m]"]
    SEG2["seg/.../end-op2.seg - JSON index + packed LTX [j..k-1] (1 PUT, 1 GET)"]
    SEG1["seg/.../end-op1.seg - JSON index + packed LTX [i..j-1]"]
    EXT["log/.../tx-op.ltx - External raw LTX (large delta or spill)"]
    SNAP["snapshot/.../tx-op.ltx - Covering verified LTX snapshot"]

    M -->|"prev_seg sha256"| SEG2
    SEG2 -->|"prev_seg sha256"| SEG1
    SEG2 -.->|"external ref sha256"| EXT
    M -->|"snapshot ref"| SNAP
    SEG1 -->|"stops at snapshot boundary"| SNAP
```

| Record | Contents and lifetime |
|---|---|
| Manifest (`leader.json`) | Canonical JSON header (transition, generation, owner, epoch, tombstone, snapshot, latest, format tag, `prev_seg` reference, ordered open journal with `started_ns` & `observed_ns`, `alarm_due_ms` & `alarm_hint`) + length-delimited binary trailer for inline LTX payloads. Preserved across claim/release. |
| Batch descriptor | Actor/generation-bound operation ID, original epoch, batch number, LTX pre/post positions and TXID range, SHA-256, raw/compressed lengths, storage locator (inline offset, `.seg` offset, or external `.ltx` key), committed schema, alarm state, `started_ns`, and piggybacked `observed_ns`. Hash-bound to previous logical descriptor. |
| Sealed segment (`.seg`) | Single immutable object holding ordered descriptors (with `observed_ns` populated), `prev_seg` hash reference, covered range, and concatenated payload bytes for inline entries. Deleted atomically once covered by a verified snapshot older than the 7-day retention floor (or generation retired). |
| External `.ltx` | Raw standard LTX v3 file for large deltas (> inline cap) or anti-thrash spills; directly consumable by standard LTX tools. |
| Optional idle `.ack` | Create-only proof emitted only if an actor goes warm-idle without a follow-up write/release within the debounce window (never on hot consecutive writes). |

Extend the [canonical key parser](../internal/store/keys.go#L159-L193), size checks, collector and export together. Keep the **logical descriptor** independent of physical location: moving bytes from the manifest trailer into a `.seg` changes the segment digest, not the operation identity, previous logical hash, `observed_ns`, or snapshot source identity.

**Contract change:** [Session.Publish](../actor/actor.go#L103-L112) currently requires staging an immutable `.ltx` before advancing the head. Revise that contract before enabling inline writes: every committed byte must either be in the atomic manifest body or reachable by a verified immutable reference. Use immutable encoded values or deep copies when freezing manifests: adding slices invalidates Go struct equality (`==`) and shallow copies could mutate an outstanding CAS or snapshot. Compare canonical bytes and guard versions, including in settlement and release.

### Append, seal and piggybacked confirmation

1. Execute serialized turns and record the complete request fingerprint, result and durable events in the same SQLite transaction. Fold the group into a verified LTX delta via `ltx.NewCompactor` against the expected position. Only one publisher advances an incarnation. Never publish from speculative SQLite state after a failure.
2. Check lease, generation, owner, epoch, schema, replay limits and base head. Stamp the previous head's in-memory `observed_ns` into its open-journal descriptor (repairing via takeover/head observation first if missing). Start with descriptors-only; enable binary inlining separately. Measure the complete canonical manifest body (header + binary trailer + reserved headroom for snapshot/ownership fields).
3. If appending would exceed the manifest budget:
   - If the open journal has fewer than `min_seal_entries` (e.g., 4) committed entries and the new delta is what caused overflow, **spill the new delta externally** as a raw `.ltx` instead of sealing prematurely.
   - Otherwise, **seal the already-committed open journal** into one `.seg` object, read it back and verify ordering, hashes, offsets and ranges against the prior manifest. Stage the replacement `prev_seg` pointer in memory while keeping the old manifest authoritative. A seal does not publish a transaction or reset the snapshot replay barrier.
4. Inline the new LTX in the manifest binary trailer if eligible; otherwise stage a unique create-only raw `.ltx`. Stage any **new or earlier** alarm hint before CAS (deferring postponements via `(alarm_due_ms, alarm_hint)`). **Issue independent pre-CAS staging PUTs (`.seg`, external `.ltx`, alarm hint) and verification readbacks concurrently** to minimize p99 RTTs.
5. **One conditional manifest PUT** installs any `.seg` seal, stamps the prior batch's `observed_ns`, installs any staged compaction snapshot pointer, appends the new entry, and advances the exact head together (and optionally sets `owner = 0` atomically on `PublishAndRelease`). Check the original ETag and fresh transition ID. No separate CAS for rollover.
6. After positive proof, record the new head's `observed_ns` in memory (arming the optional idle debounce timer), check lease validity, broadcast durable events in order, and release gated outputs.

```mermaid
sequenceDiagram
    participant P as Actor Publisher
    participant S as Primary Object Store
    Note over P: Group folded to LTX v3 against head H (prior head has observed_ns in RAM)
    par Independent Pre-CAS Staging (only when needed)
        opt Journal full (>= min_seal_entries)
            P->>S: Create single .seg (index + packed inline LTX)
            P->>S: Read back & verify .seg
        end
    and
        opt Large delta or anti-thrash spill
            P->>S: Create external raw .ltx
        end
    and
        opt New or earlier alarm
            P->>S: Create alarm hint
        end
    end
    P->>S: 1 CAS PUT leader.json (seal + prev observed_ns + new entry + optional release)
    alt Applied or proven committed
        P->>P: Record new observed_ns in RAM and arm idle debounce
        P->>P: Check lease & release Output Gate (events + replies)
    else Unresolved or fenced
        P->>P: Stop incarnation & withhold speculative outputs
    end
```

### Safety and recovery obligations

| Race or failure | Required outcome |
|---|---|
| Takeover races publication | Both CAS the same version. If publication wins, claimant rereads head and stamps any `observed_ns == 0` in its claim CAS. If takeover wins, old guard fails. No mandatory baseline upload solely because the owner changed. |
| Reply lost, head later superseded | Find the exact operation and descriptor in the same generation's reachable open journal, `.seg` chain or legacy chain (within the bounded settlement horizon `<=` 7 days). A newer TXID, upload, or staged `.seg` alone is insufficient. If unproven return unknown. |
| Cleanup races a delayed PUT | Consume only the original guard or release the exact attempted transition as in [release](../durable/publisher.go#L386-L407). Never adopt a newer same-boot session's guard. |
| Crash before `observed_ns` persisted | Mutation stays committed. Strong reads and latest export use the verified head. Next write, seal, release, or successor claim CAS stamps `observed_ns = max(started_ns, now)` — never backdated. Block time selection across any entry still lacking `observed_ns`. |
| Missing or damaged `.seg` or `.ltx` | Fail any recovery that needs it. Do not truncate to a shorter prefix, prefer an orphan, or synthesize an empty database. |
| Compaction races a seal | Freeze a published source descriptor and snapshot predecessor. Verify replacement snapshot and index. Under the publication lock, recheck generation, epoch, source coverage and old snapshot. CAS only the snapshot update onto the current journal, preserving a newer tail. |
| Delete and recreate | CAS a tombstone using the original generation token. Strip inline user bytes from the tombstone, retain fencing identity, advance epoch and recreate under a fresh generation. |

**Restore, export & retention:** Resolve the target from `leader.json`. Walk the open journal and hash-bound `.seg` headers back to the covering snapshot; stop at the snapshot boundary. Verify predecessors, ranges and digests before allocation; prefetch known immutable `.seg`/`.ltx` objects concurrently under global byte, disk and concurrency limits; apply in order checking [LTX positions and checksums](../internal/ltxlog/restore.go#L65-L145). Keep 7-day PITR confirmed-by semantics and the 1-second UTC clock allowance (actively monitored via HTTP `Date` headers). Retain any `.seg` straddling the 7-day floor until a verified snapshot covers **every** entry in it and all entries precede `cutoff`. Preserve the hard [PITR replay barriers](../durable/compact.go#L148-L172) (512 deltas or 240 MiB logical LTX bytes) and the 16 MiB batch cap.

**Bounding `_do_requests` growth:** Today's `_do_requests` table retains every `(key, sha256(req), response)` for the entire lifetime of a generation. Because SHA-256 digests are incompressible and trigger B-tree page splits, long-lived actors experience growing LTX deltas (pushing small writes past the inline threshold) and larger snapshots. Add an optional per-namespace `IdempotencyWindow` (e.g., 24h–7d) with a monotonic high-water watermark stored in SQLite: expired receipts may be pruned in bounded chunks during turns, while any retry older than the watermark is rejected cleanly rather than silently re-executed.

---

## 7. Economics, break-even tests and scenario comparisons

Published example rates checked **2026-12-17**, USD per million ordinary small requests (marginal prices before free allowances, storage, transfer, encryption and compute):

| Profile | PUT | LIST page | GET | DELETE | Source |
|---|---:|---:|---:|---:|---|
| R2 Standard | 4.50 | 4.50 | 0.36 | 0.00 | [Class A and B][r2-price]; failed 412 PUTs can still be billed |
| S3 Standard, `us-east-1` | 5.00 | 5.00 | 0.40 | 0.00 | [AWS rate file][s3-price], `Requests-Tier1` and `Requests-Tier2` |
| Azure General Block Blob v2, Hot ZRS, `eastus` | 6.25 | 6.25 | 0.40 | 0.00 | [Retail query][az-price] and [operation categories][az-billing] |

**Decision rule for every optimization:** Compare total dollar spend at the target provider's rates, not raw request counts. One PUT or LIST page costs as much as **12.5 GETs on R2/S3** or **15.625 GETs on Azure**.

Let `N` be distinct committed mutations, `B` publication groups, `X` external `.ltx` uploads, `S` single-object `.seg` seals, `C` standalone idle `.ack` writes (`≈ 0` for active actors with piggybacked `observed_ns`), and `G` admission/route GETs (`≈ 0` for warm resident actors once `router.localEpoch` is skipped):

```text
current PUTs = 3B + C_every          revised PUTs = B + X + S + C_idle
current GETs = G_every               revised GETs = G_cold + S
USD per million mutations = (PUTs × PUT rate + GETs × GET rate) / N
```

For full workload comparisons (including retries, claims, releases, alarms, discovery, compaction, and GC):

```text
Δ request USD = (ΔPUT × PUT rate + ΔLIST × LIST rate + ΔGET × GET rate) / 1,000,000
Δ total USD   = Δ request USD + Δ other billed ops + Δ storage + Δ transfer + Δ compute
```

### Why the real 100-write counter trace thrashed at 16 KiB — and how the revision fixes it

In the local counter trace (keys `1..100`, single-row increment, empty result), encoded LTX v3 deltas ranged from **315 to 10,339 bytes**. Why did a 1-row counter increment hit 10 KiB? Because every mutation inserts an incompressible 32-byte SHA-256 fingerprint + key into `_do_requests`, triggering SQLite B-tree page splits (2–3 dirty 4 KiB pages compressed independently with LZ4).

Under the original 16 KiB JSON+base64 + split `.idx`/`.pak` model (reserving 4 KiB header, leaving 12 KiB for entries, paying +33% base64 and 2 PUTs + 2 GETs per seal):

| Original draft inline cap (16 KiB JSON+base64, `.idx`+`.pak`) | External | `.idx` | `.pak` | PITR PUTs / 100 | GETs / 100 | Restore GETs | R2 | S3 | Azure |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Off | 100 | 6 | 0 | 306 | 106 | 109 | $14.15 | $15.72 | $19.55 |
| 2 KiB | 54 | 11 | 9 | 274 | 120 | 77 | $12.76 | $14.18 | $17.61 |
| 3 KiB | 28 | 20 | 19 | 267 | 139 | 70 | $12.52 | $13.91 | $17.24 |
| 4 KiB | 2 | 32 | 32 | 266 | 164 | 69 | $12.56 | $13.96 | $17.28 |

At 3–4 KiB, sealing fired every **~3.1 writes**, spending 2 PUTs + 2 GETs to save ~3 external PUTs — nearly erasing the benefit of inlining. Moving to a **64 KiB binary-framed manifest** (no base64 expansion, ~200B/descriptor, optional zstd), **single-`.seg` seals** (1 PUT + 1 GET), **anti-thrash spill** (`min_seal_entries = 4`), **piggybacked `observed_ns`**, and **0 warm admission GETs** packs ~16 entries per seal across the same trace, dropping foreground PITR cost from **~$12.52/M** down to **~$4.80–$5.50/M** on R2 and restore GETs from **70** down to **~9–12**. Still verify against real chat/editor/incompressible traces before fixing defaults.

### Compaction break-even rule (fix the `128 KiB` floor)

An ordinary standalone PITR compaction costs 3 PUTs + 2 verification GETs, requiring **>= 40 avoided restore GETs on R2/S3 (49 on Azure)** to break even; sharing the manifest CAS with a mutation lowers that to **28 (R2/S3) / 34 (Azure)** (`floor(extra PUTs × PUT rate / GET rate + 2) + 1`).

Today's [compact.go](../durable/compact.go#L171) triggers discretionary compaction at `max(128 KiB, ratio * snapshotBytes)`. For a small actor with packed `.seg` files, 128 KiB is only **~3–5 restore GETs** — compacting 10× too early at a net loss. Gate discretionary compaction on **restore-object count** (e.g., `>= 32` `.seg`/external objects) or `max(1 MiB, ratio * snapshotBytes)`, separate from the hard 512-batch / 240 MiB replay barrier.

### Comprehensive Scenario Comparison: Current `godo` vs. Original Draft vs. Revised Proposal vs. `workerd` (`12d79f4`)

Latency assumes illustrative `1 RTT ≈ 30 ms` (same-region object storage). All `godo` durable columns include **7-day PITR + `_do_requests` idempotency**; `workerd` is **latest-state only**.

#### 1. Foreground Write, Read & Lifecycle Scenarios

| Scenario | Metric | Current `godo` (PITR) | Original Draft (16 KiB JSON, `.idx`+`.pak`, `.ack`) | **Revised Proposal** (64 KiB binary, `.seg`, piggybacked PITR, 0 warm GET) | `workerd` (`12d79f4`, no PITR) |
|---|---|---|---|---|---|
| **Warm single durable mutation** (1/group) | Ops / Latency / Throughput<br>**Cost/1M (R2 / S3 / Az)** | `4 PUT + 1 GET` · 5 RTT (~150 ms) · R2 ~1 grp/s<br>**$18.36 / $20.40 / $25.40** | `2.25 PUT + 1.25 GET` · 3 RTT (~90 ms; 5–7 seal)<br>**$10.58 / $11.75 / $14.56** | `1.0625 PUT + 0.0625 GET` · **1 RTT** (~30 ms; 3 seal) · R2 ~1 grp/s, S3/Az 30+/s<br>**$4.80 / $5.34 / $6.67** | `1 PUT + 1 GET` · 2 RTT (~60 ms) · No R2 1/s/key wall<br>**$4.86 / $5.40 / $6.65** |
| **Hot batched durable mutation** (5/group) | Ops / Latency<br>**Cost/1M (R2 / S3 / Az)** | `0.80 PUT + 1.00 GET` · 5 RTT + win<br>**$3.96 / $4.40 / $5.40** | `0.45 PUT + 1.05 GET` · 3 RTT + win<br>**$2.40 / $2.67 / $3.23** | `0.2125 PUT + 0.0125 GET` · **1 RTT + win**<br>**$0.96 / $1.07 / $1.33** | `0.20 PUT + 0.20 GET` · 2 RTT (natural batching)<br>**$0.97 / $1.08 / $1.33** |
| **Write-behind provisional** (`X=5s`, 40/flush) | Ops / Latency<br>**Cost/1M (R2 / S3 / Az)** | *Not supported* | `0.10 PUT + 2.00 GET` · 2 RTT (~60 ms) + flush pause<br>**$1.17 / $1.30 / $1.43** | `0.0516 PUT + 0.0016 GET` (ext) / `0.0266 + 0.0016` (inline) · **0 RTT (<1 ms)**<br>**$0.23 / $0.26 / $0.32** (*$0.12–$0.17* inline) | *Not supported* (always durable output gate) |
| **Warm clean reads** (1M sequential) | Ops / Latency<br>**Cost/1M (R2 / S3 / Az)** | `0 PUT + 2 GET` · 2 RTT (~60 ms)<br>**$0.72 / $0.80 / $0.80** | `0 PUT + 2 GET` · 2 RTT (~60 ms)<br>**$0.72 / $0.80 / $0.80** | **Strong:** `1 GET` · 1 RTT (**$0.36 / $0.40 / $0.40**)<br>**Opt-in lease-bounded:** `0 GET` · **0 RTT ($0.00)** | `0 PUT + 0 GET` · **0 RTT (<1 ms)**<br>**$0.00 / $0.00 / $0.00** |
| **Cold brand-new actor: 1st read** | Ops / Latency<br>**Cost/1M (R2 / S3 / Az)** | `4 PUT + 3 GET` · ~7 RTT (~210 ms)<br>**$19.08 / $21.20 / $26.20** | `3 PUT + 3 GET` · ~6 RTT (~180 ms)<br>**$14.58 / $16.20 / $19.95** | `0 PUT + 1 GET` (`Preview`) · **1 RTT (~30 ms)**<br>**$0.36 / $0.40 / $0.40** | `1 PUT + 1 GET` (`open_fresh`) · 2 RTT (~60 ms)<br>**$4.86 / $5.40 / $6.65** |
| **Cold brand-new actor: 1st mutation** | Ops / Latency<br>**Cost/1M (R2 / S3 / Az)** | `8 PUT + 2–3 GET` · ~11 RTT (~330 ms)<br>**$36.72 / $40.80 / $50.80** | `5 PUT + 2–3 GET` · ~8 RTT (~240 ms)<br>**$23.22 / $25.80 / $32.05** | `2 PUT + 1 GET` (folded batch 1) · **~3 RTT (~90 ms)**<br>**$9.36 / $10.40 / $12.90** | `2 PUT + 2 GET` · 4 RTT (~120 ms)<br>**$9.72 / $10.80 / $13.30** |
| **Cold restore** (snap + 100 small deltas) | Ops / Latency<br>**Cost/1M (R2 / S3 / Az)** | `1 PUT + 203 GET` · ~204 serial RTT (~6.1 s)<br>**$77.58 / $86.20 / $87.45** | `1 PUT + 70 GET` (3 KiB trace) · ~25 RTT (~750 ms)<br>**$29.70 / $33.00 / $34.25** | `1 PUT + 9 GET` (~6 `.seg` + 4 inline) · **~4–9 RTT (~120–270 ms)**<br>**$7.74 / $8.60 / $9.85** | **Cross-node:** `3 PUT + 4 LIST + 102 GET` · ~13 RTT (**$68.22 / $75.80 / $84.55**)<br>**Same-node dormant:** **0 ops ($0.00, <1 ms)** |
| **Idle fleet / month** (3 pods, 100k actors, 100 alarms) | Monthly background ops<br>**Bill/mo (R2 / S3 / Az)** | `2.33M PUT + 14.94M LIST + 4.324B GET`<br>**~$1,634 / $1,816 / $1,838** | `2.33M PUT + ~3–10.7M LIST + ~72M GET` (hourly)<br>**~$50–$85 / $56–$94 / $64–$112** | `2.33M PUT + 2.85M LIST + 3.0M GET` (daily scoped)<br>**~$24.39 / $27.10 / $33.58** | `2.59M PUT + 2.59M LIST + 7.78M GET` *(O(N²) GETs at large N)*<br>**~$26.11 / $29.01 / $35.49** |

#### 2. R2 Standard Cost-at-a-Glance (USD)

| Scenario | Current `godo` | Original Draft | **Revised Proposal** | `workerd` (`12d79f4`) |
|---|---:|---:|---:|---:|
| 1M warm durable mutations (1/group) | $18.36 | $10.58 | **$4.80** | $4.86 |
| 1M hot durable mutations (5/group) | $3.96 | $2.40 | **$0.96** | $0.97 |
| 1M write-behind mutations (40/flush) | N/A | $1.17 | **$0.12–$0.23** | N/A |
| 1M warm sequential reads | $0.72 | $0.72 | $0.36 (**$0.00** opt-in) | **$0.00** |
| 1M cold brand-new actor 1st reads | $19.08 | $14.58 | **$0.36** | $4.86 |
| 1M cold brand-new actor 1st writes | $36.72 | $23.22 | **$9.36** | $9.72 |
| 1M cold restores (snap + 100 deltas) | $77.58 | $29.70 | **$7.74** | $68.22 (**$0.00** dormant) |
| Idle 3-pod / 100k-actor fleet (per month) | $1,634 | $50–$85 | **$24.39** | $26.11 |

---

## 8. Improvements independent of the format

### Optional write-behind

**Proposed service configuration**, for example on a service with `telemetry` and `orders` namespaces:

```sh
WRITE_BEHIND_WINDOWS='{"telemetry":"5s","orders":"0s"}'
```

Expose the same duration as `actor.Definition.WriteBehindWindow` for Go services. Omitted or zero means **durable**: even with `GROUP_COMMIT_WINDOW_MS`, replies wait for publication. A positive `X` permits **provisional** replies after local SQLite commit. Use it for replaceable data such as sampled counters, not orders. Reject invalid durations, unknown namespaces and use with `-local`. Require matching policy on all serving peers; drain before a policy change. Clients cannot weaken the service policy per request.

**What can be lost.** A node crash during healthy operation can roll back the last `X` seconds of provisional writes. A read on that owner can see those writes and a read after failover can see an earlier value. Ownership, turn order and CAS fencing stay the same. Only the published prefix survives recovery, appears in offline export or contributes PITR boundaries. Never promote a leftover local database on restart.

`X` is a **publication deadline measured from the oldest unpublished local commit**, not a sleep between uploads. Check the deadline before every provisional reply, including after a pause. Stop admission on a missed deadline, alert and report the oldest unpublished age. Fencing or an unrecoverable local failure can also lose the unpublished suffix; fail closed rather than replaying it under another owner.

**Implementation rules:**

1. **Lease-checked provisional replies (0 object-store RTTs):** Separate local and published heads. Capture complete LTX bytes, fingerprint and result before replying. Check the live local monotonic lease (`p.Live()`) before releasing a provisional reply — **do not issue per-provisional-reply `GET leader.json` calls** (which added 60 ms latency and 62% of the bill without preventing post-check fencing loss). Mark provisional results (including dependent reads and retries) `provisional` across transports and forwarding outside the stored result. A lost key row can allow re-execution; callers must still retry with the same key and bytes.
2. **Deadline timer & bounded dirty-actor count:** Start a monotonic timer on the first dirty turn, reserving time within `X` for folding, staging, CAS and settlement. Later turns never reset the deadline. Flush early on byte, WAL, replay or pending-age pressure. Pin the actor and charge retained bytes independently of [caller lifetime](../actor/manager.go#L353-L360). Enforce a pod-wide **`MAX_DIRTY_ACTORS_PER_POD`** cap sized against Kubernetes `terminationGracePeriodSeconds` and upload concurrency so clean shutdown always fits within the drain budget.
3. **Pipelined flush & durable barriers:** Reuse [gate.go](../actor/gate.go#L109-L128)'s existing `flight`/`pending` overlap so new turns do **not** stall during a flush (pausing only for WAL checkpoints or write barriers). Keep migrations, alarm changes/delivery, stream events, outbox dispatch, `AfterCommit`, explicit `RequireDurable` methods, and strong reads behind the durable gate: flush the preceding prefix and validate/CAS before replying.
4. **Graceful shutdown via atomic `PublishAndRelease`:** On SIGTERM, application close, or idle eviction of a dirty actor, stop admission, finish accepted turns, and flush every dirty actor using **one atomic `PublishAndRelease` CAS** (`m.Latest = r; m.Owner = store.ID{}`). Combining flush and release into a single manifest CAS cuts shutdown `leader.json` PUTs in half and avoids R2's back-to-back same-key `429` throttle storm during rolling deploys. Keep lease renewal alive until proven; extend [drain](../actor/manager.go#L404-L442) to return errors visibly on timeout or unresolved CAS.

**Cost example:** With `X = 5s` (4s accumulation + 1s flush reserve) and 40 mutations per flush on the revised format, an external-delta flush costs `0.0516 PUT + 0.0016 GET` per mutation: **$0.23 on R2, $0.26 on S3, and $0.32 on Azure** per million (or **$0.12 / $0.13 / $0.17** if all 40 fit inline), with **<1 ms** local reply latency — versus $1.17–$1.43 in the original draft and $18.36–$25.40 for unbatched durable PITR. Report provisional replies separately from distinct published mutations; never count lost writes as savings.

### Other format-independent optimizations

1. **Count attempts at the transport + monitor clock skew.** Extend [telemetry](../internal/telemetry/telemetry.go) with request and byte counters by provider, operation, bounded purpose and outcome (counting SDK retries, every `LIST` page, `409`/`429` same-key throttles, group sizes, seal occupancy, restore bytes, and passive HTTP `Date` clock skew). No actor IDs, raw keys or secrets as labels. Reconcile with provider metering.
2. **Eliminate the redundant warm admission `GET` (+ optional lease-bounded reads).** In [router.go](../internal/cluster/router.go#L329-L361), check if the local `Manager` already holds the actor at `target.epoch` under a live lease before calling `pub.Owner`. For mutations, the manifest CAS already fences stale owners; for strong reads, `session.Validate` already reads the manifest. Fall back to `pub.Owner` only on cold placement (`epoch == 0`) or `ErrMoved`. This cuts warm mutation GETs `1 → 0` and warm clean read GETs `2 → 1` (`1/k` when concurrent). Optionally expose a per-method/namespace **lease-bounded read** (`0 GETs`, `<1 ms`, survives brief bucket blips like `workerd`) alongside default linearizable `Validate` reads.
3. **Adopt `open_fresh` empty-actor creation.** Stop publishing an empty `_do_requests` baseline in [turn.go](../actor/turn.go#L106-L145) during `Acquire`. Cold reads on an absent actor run `Preview` locally (**0 PUTs**); the first mutation creates `_do_requests`, runs migrations, and commits batch 1 in **one** publication (saving 3–4 PUTs per new actor).
4. **Batch hot actors & respect R2's 1/s/key limit.** Compare `GROUP_COMMIT_WINDOW_MS` across 0, 2, 5, 10, 20 ms on S3/Azure (and longer windows on R2 for single hot actors). Keep one transaction and idempotency key per mutation. Measure `429`s on `leader.json` during claim, commit, compaction and release under real R2 traffic.
5. **Share compaction CAS & align discretionary trigger with break-even.** Hold one verified compaction snapshot candidate briefly under the session lock and install it in the next mutation's CAS (rechecking generation, epoch, prior snapshot, source coverage and preserving later deltas; falling back to standalone CAS on a bounded timer, drain, or replay barrier). Raise the discretionary compaction floor from `128 KiB` to restore-object count `>= 32` (or `max(1 MiB, ratio * snapshotBytes)`).
6. **Limit activation churn (same-boot dormant cache).** Trial a bounded same-boot dormant cache (modeled on `workerd`'s `DORMANT_MAX`): close idle SQLite handles at a verified position while retaining ownership, resuming only on exact manifest/lease match and local checksum verification, and releasing cleanly via `PublishAndRelease` on pressure or drain.
7. **Parallelize independent I/O & coalesce cold routing.** Run independent pre-CAS staging PUTs and verification readbacks concurrently; prefetch verified restore `.seg`/`.ltx` objects in parallel under a byte budget; coalesce concurrent cold `Owner` lookups; refresh advisory routes off the request path; start bounded monotonic observations of suspected failed peers early while preserving the full two-GET TTL.
8. **Improve planned handoff.** During [planned drain](kubernetes.md#graceful-shutdown-and-handoff), let provably undispatched calls wait briefly for release within original deadlines, prioritize hottest actors first, use `PublishAndRelease`, and skip cold warmups for idle actors.
9. **Fix alarm scanning, postponement and repair cost (100×+ savings):**
   - **Lexical early-stop `Walk` + fewer shards:** In [alarm.go](../durable/alarm.go#L50-L54), stop walking as soon as `h.Millis > now.UnixMilli()` (safe across R2, S3 and Azure because `asc(atMillis)` is pure lowercase ASCII hex; verified by startup probe). Reduce default shards from 16 to **1–2** (1 page holds 1,000 due alarms!), cutting idle alarm `LIST`s from 8.29M/mo ($37.32) to **0.52M/mo ($2.33)**.
   - **Defer postponement hint writes:** Store `(alarm_due_ms, alarm_hint)` in `leader.json` with invariant `hint.Millis <= alarm_due_ms`. Only **new or earlier** alarms stage a pre-CAS hint; postponements cost **0 PUTs** (if the earlier hint fires, restage to `alarm_due_ms` then).
   - **Scope and slow `RepairAlarms`:** Walk only `"meta/do/" + nsHash + "/"` for namespaces with registered `Alarm` handlers, assign the pass to one peer via rendezvous hash, and default its backstop cadence to **daily** (configurable) rather than every 1 minute — cutting the 100k-actor bill from **$1,556/mo → ~$0.11–$1.09/mo** while preserving total-index-loss recovery.
10. **Bound membership discovery (`meta/peers/`) & stop redundant GC walks.** Keep `meta/nodes/<boot>.json` permanently undeleted so [lease.go](../durable/lease.go#L217-L234) always fails closed on missing heartbeats. Have `Discover()` list a separate advisory `meta/peers/<boot>` prefix whose expired entries *are* swept after `10 * TTL`, keeping discovery at 1 `LIST` page permanently. Assign the daily `collect()` walk to one healthy peer by rendezvous hash (partitioning by namespace-hash prefix only when scan duration warrants it).

---

## 9. State machines: existing vs. revised behaviors

The diagrams below contrast the **existing (`godo` today)** state transitions with the **revised** behavior after applying this RFC across five core lifecycles.

### 9.1 Actor lifecycle and residency

- **What changes:** Cold reads on absent actors no longer claim ownership or upload an eager `_do_requests` baseline (`PreviewRead` costs 0 PUTs). Empty claimed actors enter `ActiveUnmaterialized` and fold `_do_requests`, migrations, and batch 1 into their first mutation. Same-boot `DormantCache` keeps ownership across idle DB close for 0-op wakeup. Clean drain and eviction fuse flush and ownership release into one atomic `PublishAndRelease` CAS.

**Diagram 9.1a — Existing (`godo` today)**

```mermaid
stateDiagram-v2
    [*] --> Unowned
    state "Unowned" as Unowned
    state "Claiming (2 monotonic GETs + CAS leader.json)" as Claiming
    state "InitializingBaseline (eager _do_requests snapshot + CAS + .ack)" as InitializingBaseline
    state "Restoring (serial .json and .ltx chain + Validate)" as Restoring
    state "Active (SQLite open, single writer)" as Active
    state "IdleDBClosed (SQLite closed, ownership held)" as IdleDBClosed
    state "Releasing (standalone release CAS)" as Releasing
    state "Fenced (discard local files, retry release)" as Fenced
    state "Tombstoned (DeleteAll CAS)" as Tombstoned

    Unowned --> Claiming : first read or mutation
    Claiming --> InitializingBaseline : absent or deleted generation
    Claiming --> Restoring : existing generation
    Claiming --> Unowned : claim rejected or moved
    Claiming --> Fenced : claim OutcomeUnknown
    InitializingBaseline --> Active : baseline published
    InitializingBaseline --> Fenced : baseline error
    Restoring --> Active : Validate passes
    Restoring --> Fenced : corrupt or missing dependency
    Active --> IdleDBClosed : idle DB close delay
    IdleDBClosed --> Active : next call reopens DB
    Active --> Releasing : eviction or SIGTERM
    IdleDBClosed --> Releasing : eviction or SIGTERM
    Releasing --> Unowned : release CAS ok
    Releasing --> Fenced : release error
    Active --> Fenced : lease lost or CAS conflict
    Fenced --> Unowned : cleanup completes
    Active --> Tombstoned : DeleteAll CAS
    Unowned --> Tombstoned : DeleteAll CAS
    Tombstoned --> Claiming : recreate new generation
```

**Diagram 9.1b — Revised (`open_fresh`, dormant cache, atomic `PublishAndRelease`)**

```mermaid
stateDiagram-v2
    [*] --> Unowned
    state "Unowned" as Unowned
    state "PreviewRead (local SQLite Preview, 0 PUTs)" as PreviewRead
    state "Claiming (CAS leader.json, stamp missing observed_ns)" as Claiming
    state "ActiveUnmaterialized (empty actor, 0 baseline PUTs)" as ActiveUnmaterialized
    state "RestoringParallel (parallel .seg and .ltx prefetch)" as RestoringParallel
    state "Active (SQLite open, single writer)" as Active
    state "DormantCache (same-boot cache, DB closed, owner retained)" as DormantCache
    state "DrainingOrEvicting (atomic PublishAndRelease CAS)" as DrainingOrEvicting
    state "Fenced (discard local files, retry release)" as Fenced
    state "Tombstoned (inline user bytes stripped)" as Tombstoned

    Unowned --> PreviewRead : cold read on absent actor
    PreviewRead --> Unowned : read completes
    Unowned --> Claiming : mutation or existing actor
    Claiming --> ActiveUnmaterialized : absent or deleted generation
    Claiming --> RestoringParallel : existing generation
    Claiming --> Unowned : claim rejected or moved
    Claiming --> Fenced : claim OutcomeUnknown
    ActiveUnmaterialized --> PreviewRead : read-only call
    ActiveUnmaterialized --> Active : 1st mutation folds _do_requests + migrations + batch 1
    RestoringParallel --> Active : checksums and Validate pass
    RestoringParallel --> Fenced : corrupt or missing dependency
    Active --> DormantCache : idle close under live lease
    DormantCache --> Active : same-boot wake with exact manifest, lease, checksum
    DormantCache --> DrainingOrEvicting : pressure or drain
    Active --> DrainingOrEvicting : SIGTERM or eviction
    DrainingOrEvicting --> Unowned : PublishAndRelease CAS ok
    DrainingOrEvicting --> Fenced : CAS error or timeout
    Active --> Fenced : lease lost or CAS conflict
    Fenced --> Unowned : cleanup completes
    Active --> Tombstoned : DeleteAll CAS
    Unowned --> Tombstoned : DeleteAll CAS
    Tombstoned --> Claiming : recreate new generation
```

### 9.2 Publication, journal sealing and PITR confirmation

- **What changes:** Serial `.ltx` → `.json` → hint → CAS → `.ack` is replaced by a direct 1-RTT manifest CAS when inline bytes fit the 64 KiB binary trailer. On overflow, independent pre-CAS PUTs (single-object `.seg` seal or external `.ltx` spill, plus new/earlier alarm hints) run concurrently. PITR `observed_ns` is recorded in memory and piggybacked onto the next CAS (with a debounced `.ack` only if the actor goes warm-idle).

**Diagram 9.2a — Existing (`godo` today)**

```mermaid
stateDiagram-v2
    [*] --> Ready
    state "Ready (head H confirmed)" as Ready
    state "Speculating (SQLite turn + LTX encode)" as Speculating
    state "StagingLTX (PUT .ltx)" as StagingLTX
    state "StagingParent (PUT .json predecessor)" as StagingParent
    state "StagingHint (optional PUT alarm hint)" as StagingHint
    state "ManifestCAS (PUT leader.json)" as ManifestCAS
    state "Settling (GET leader.json + walk .json chain)" as Settling
    state "ProvenCommitted (reply once, stop session)" as ProvenCommitted
    state "ConfirmingPITR (sync PUT .ack)" as ConfirmingPITR
    state "OutputGateRelease (check lease, broadcast, reply)" as OutputGateRelease
    state "Checkpointing (WAL over 8 MiB)" as Checkpointing
    state "Fenced (stop incarnation)" as Fenced

    Ready --> Speculating : mutation admitted
    Speculating --> StagingLTX : group folded
    Speculating --> Fenced : SQLite or capture error
    StagingLTX --> StagingParent : LTX created
    StagingLTX --> Fenced : PUT error
    StagingParent --> StagingHint : new or changed alarm
    StagingParent --> ManifestCAS : alarm unchanged
    StagingHint --> ManifestCAS : hint created
    ManifestCAS --> ConfirmingPITR : CAS ok (PITR enabled)
    ManifestCAS --> OutputGateRelease : CAS ok (legacy)
    ManifestCAS --> Settling : OutcomeUnknown
    ManifestCAS --> Fenced : guard rejected
    Settling --> ProvenCommitted : exact op found
    Settling --> Fenced : unproven or missing
    ProvenCommitted --> [*]
    ConfirmingPITR --> OutputGateRelease : .ack ok or deferred
    OutputGateRelease --> Checkpointing : WAL over 8 MiB
    OutputGateRelease --> Ready : WAL within limit
    Checkpointing --> Ready : truncate ok
    Checkpointing --> Fenced : checkpoint error
    Fenced --> [*]
```

**Diagram 9.2b — Revised (64 KiB binary journal, single-`.seg` seal, piggybacked `observed_ns`, parallel staging)**

```mermaid
stateDiagram-v2
    [*] --> Ready
    state "Ready (head H confirmed, prior observed_ns in RAM)" as Ready
    state "Speculating (turn + ltx.Compactor fold)" as Speculating
    state "ParallelStagingSpill (concurrent external .ltx + optional hint)" as ParallelStagingSpill
    state "ParallelStagingSeal (concurrent .seg PUT + verify + optional .ltx/hint)" as ParallelStagingSeal
    state "ManifestCAS (1 CAS installs seal + prev observed_ns + entry + optional release)" as ManifestCAS
    state "Settling (walk open journal + .seg within 7d horizon)" as Settling
    state "ProvenCommitted (reply once, stop session)" as ProvenCommitted
    state "ObservedInRAM (record observed_ns, release Output Gate)" as ObservedInRAM
    state "IdleAckEmit (debounced .ack only if warm-idle)" as IdleAckEmit
    state "Checkpointing (WAL over 8 MiB)" as Checkpointing
    state "Fenced (stop incarnation)" as Fenced

    Ready --> Speculating : mutation admitted
    Speculating --> ManifestCAS : fits inline and no new hint
    Speculating --> ParallelStagingSpill : overflow with under min_seal_entries
    Speculating --> ParallelStagingSeal : overflow with at least min_seal_entries
    ParallelStagingSpill --> ManifestCAS : staging ok
    ParallelStagingSeal --> ManifestCAS : seal verified
    ParallelStagingSpill --> Fenced : staging error
    ParallelStagingSeal --> Fenced : seal or verify error
    ManifestCAS --> ObservedInRAM : CAS ok
    ManifestCAS --> Settling : OutcomeUnknown
    ManifestCAS --> Fenced : guard rejected
    Settling --> ProvenCommitted : exact op found in 7d horizon
    Settling --> Fenced : unproven or outside horizon
    ProvenCommitted --> [*]
    ObservedInRAM --> Checkpointing : WAL over 8 MiB
    ObservedInRAM --> Ready : WAL within limit
    ObservedInRAM --> IdleAckEmit : warm-idle timer expires
    IdleAckEmit --> Ready : .ack ok or deferred
    Checkpointing --> Ready : truncate ok
    Checkpointing --> Fenced : checkpoint error
    Fenced --> [*]
```

### 9.3 Write-behind / provisional mode (new opt-in vs. durable default)

Durable mode (`WriteBehindWindow == 0`, the default) never releases a reply until §9.2 `ManifestCAS` proves the write. Opt-in write-behind (`WriteBehindWindow = X > 0`) introduces the provisional state machine below.

- **What changes:** Provisional replies check only the local monotonic lease (0 object-store RTTs) while keeping `gate.go`'s `flight`/`pending` overlap during flushes. Stalling past `X` stops admission rather than silently extending crash-loss exposure, and graceful shutdown/eviction commits through an atomic `PublishAndRelease` CAS.

**Diagram 9.3 — Revised opt-in write-behind (`WriteBehindWindow = X > 0`)**

```mermaid
stateDiagram-v2
    [*] --> Clean
    state "Clean (local head equals published head)" as Clean
    state "DirtyAccumulating (monotonic timer X running, 0 RTT provisional replies)" as DirtyAccumulating
    state "PipelinedFlushing (flight/pending overlap via CAS)" as PipelinedFlushing
    state "AdmissionStopped (missed deadline X, alert oldest age)" as AdmissionStopped
    state "DrainBarrier (stop admission, finish turns, atomic PublishAndRelease)" as DrainBarrier
    state "CleanReleased (all accepted writes durable)" as CleanReleased
    state "DrainFailed (timeout or unresolved CAS, visible error)" as DrainFailed
    state "FencedSuffixLost (discard local DB, restore last CAS prefix)" as FencedSuffixLost

    Clean --> DirtyAccumulating : 1st provisional write under live lease
    DirtyAccumulating --> DirtyAccumulating : subsequent writes (timer not reset)
    DirtyAccumulating --> PipelinedFlushing : reserve window, byte/WAL pressure, or durable barrier
    PipelinedFlushing --> Clean : CAS ok and no pending writes
    PipelinedFlushing --> DirtyAccumulating : CAS ok and newer writes queued
    PipelinedFlushing --> AdmissionStopped : upload stalled past deadline X
    DirtyAccumulating --> AdmissionStopped : timer X expired before flush
    AdmissionStopped --> PipelinedFlushing : storage recovers
    AdmissionStopped --> FencedSuffixLost : lease lost or fatal error
    PipelinedFlushing --> FencedSuffixLost : CAS rejected or lease lost
    Clean --> DrainBarrier : SIGTERM, close, or eviction
    DirtyAccumulating --> DrainBarrier : SIGTERM, close, or eviction
    PipelinedFlushing --> DrainBarrier : SIGTERM, close, or eviction
    DrainBarrier --> CleanReleased : PublishAndRelease CAS ok
    DrainBarrier --> DrainFailed : drain timeout or unresolved CAS
    CleanReleased --> [*]
    DrainFailed --> [*]
    FencedSuffixLost --> [*]
```

### 9.4 Background compaction and alarm lifecycle

- **What changes (Compaction):** Discretionary compaction shifts from `max(128 KiB, ratio * snap)` with a mandatory standalone CAS to restore-object count `>= 32` (or `max(1 MiB, ratio * snap)`) with parallel staging and a candidate held in RAM to piggyback on the next mutation's CAS.
- **What changes (Alarms):** Pre-CAS hint writes happen only for new or earlier alarms. Postponements update `alarm_due_ms` in the manifest with 0 PUTs, scanning uses 1–2 shards with lexical early-stop `Walk`, and `RepairAlarms` runs daily scoped to alarm-enabled namespaces.

**Diagram 9.4a — Existing compaction (`godo` today)**

```mermaid
stateDiagram-v2
    [*] --> BelowThreshold
    state "BelowThreshold (log under max(128 KiB, ratio * snap))" as BelowThreshold
    state "Freezing (snapshot frozen boundary)" as Freezing
    state "StagingSerial (PUT snapshot, PUT .idx, 2 GET readbacks)" as StagingSerial
    state "StandaloneCAS (PUT leader.json snapshot pointer)" as StandaloneCAS
    state "Fenced (discard session)" as Fenced

    BelowThreshold --> Freezing : size threshold or 512/240 MiB barrier
    Freezing --> StagingSerial : image encoded
    StagingSerial --> StandaloneCAS : readbacks verified
    StagingSerial --> BelowThreshold : staging error
    StandaloneCAS --> BelowThreshold : CAS ok
    StandaloneCAS --> Fenced : CAS rejected or OutcomeUnknown
    Fenced --> [*]
```

**Diagram 9.4b — Revised compaction (shared CAS and object-count gate)**

```mermaid
stateDiagram-v2
    [*] --> BelowThreshold
    state "BelowThreshold (objects under 32 and log under max(1 MiB, ratio * snap))" as BelowThreshold
    state "Freezing (snapshot frozen boundary)" as Freezing
    state "StagingParallel (concurrent PUT + verify)" as StagingParallel
    state "CandidateStagedInRAM (awaiting next mutation CAS)" as CandidateStagedInRAM
    state "PiggybackedOnMutationCAS (0 extra CAS PUTs)" as PiggybackedOnMutationCAS
    state "StandaloneCASFallback (timer, drain, or 512/240 MiB barrier)" as StandaloneCASFallback
    state "CandidateDiscarded (superseded by newer state)" as CandidateDiscarded
    state "Fenced (discard session)" as Fenced

    BelowThreshold --> Freezing : 32+ objects, 1 MiB*ratio, or hard barrier
    Freezing --> StagingParallel : image encoded
    StagingParallel --> CandidateStagedInRAM : parallel verify ok
    StagingParallel --> BelowThreshold : staging error
    CandidateStagedInRAM --> PiggybackedOnMutationCAS : next mutation arrives
    CandidateStagedInRAM --> StandaloneCASFallback : timer, drain, or hard barrier
    CandidateStagedInRAM --> CandidateDiscarded : superseded or closed
    PiggybackedOnMutationCAS --> BelowThreshold : CAS ok
    PiggybackedOnMutationCAS --> Fenced : CAS rejected or OutcomeUnknown
    StandaloneCASFallback --> BelowThreshold : CAS ok
    StandaloneCASFallback --> Fenced : CAS rejected or OutcomeUnknown
    CandidateDiscarded --> BelowThreshold : ready for retry
    Fenced --> [*]
```

**Diagram 9.4c — Existing alarm lifecycle (`godo` today)**

```mermaid
stateDiagram-v2
    [*] --> NoAlarm
    state "NoAlarm" as NoAlarm
    state "StagingHint (PUT on every set, earlier, or postponed alarm)" as StagingHint
    state "ArmedGlobalPoll (16 shards every 5s, 1-min full meta/do repair)" as ArmedGlobalPoll
    state "DueDelivering (acquire exact hint and invoke Alarm)" as DueDelivering

    NoAlarm --> StagingHint : set alarm
    StagingHint --> ArmedGlobalPoll : manifest CAS ok
    ArmedGlobalPoll --> StagingHint : earlier or postponed alarm (async DELETE old)
    ArmedGlobalPoll --> DueDelivering : scan finds hint due
    DueDelivering --> NoAlarm : alarm cleared
    DueDelivering --> StagingHint : alarm rescheduled
```

**Diagram 9.4d — Revised alarm lifecycle (deferred postponement and scoped repair)**

```mermaid
stateDiagram-v2
    [*] --> NoAlarm
    state "NoAlarm" as NoAlarm
    state "StagingHint (PUT only on new or earlier alarm)" as StagingHint
    state "Armed (1-2 shards, lexical early-stop Walk, daily ns-scoped repair)" as Armed
    state "ArmedDeferred (alarm_due_ms = t2, keep hint t1, 0 PUTs)" as ArmedDeferred
    state "RestagingDeferredHint (stage t2, retire t1)" as RestagingDeferredHint
    state "DueDelivering (acquire exact hint and invoke Alarm)" as DueDelivering

    NoAlarm --> StagingHint : set alarm at t1
    StagingHint --> Armed : manifest CAS ok
    Armed --> StagingHint : earlier alarm (t0 under t1)
    Armed --> ArmedDeferred : postponed (t2 over t1, 0 PUTs)
    ArmedDeferred --> ArmedDeferred : postponed further (t3 over t2, 0 PUTs)
    ArmedDeferred --> RestagingDeferredHint : t1 fires before alarm_due_ms
    RestagingDeferredHint --> Armed : t2 hint staged and t1 retired
    Armed --> DueDelivering : now at or past alarm_due_ms
    DueDelivering --> NoAlarm : alarm cleared
    DueDelivering --> StagingHint : alarm rescheduled
```

### 9.5 Node membership, lease and peer discovery

- **What changes:** Startup probing also verifies lexical ASCII ordering across two probe keys. Lease renewals keep `meta/nodes/{boot}.json` immutable-lifetime (fail-closed) while publishing a separate sweepable `meta/peers/{boot}` entry so `Discover()` stays at 1 LIST page permanently. Every bucket response passively checks HTTP `Date` skew against `clockError` (1s), and control I/O may hedge stalled requests (`http::prompt`).

**Diagram 9.5a — Existing (`godo` today)**

```mermaid
stateDiagram-v2
    [*] --> Probing
    state "Probing (conditional-write startup probe)" as Probing
    state "Active (renew meta/nodes/{boot}.json every TTL/6, LIST meta/nodes/)" as Active
    state "Draining (create .draining + standalone actor releases)" as Draining
    state "StoppedOrFenced (meta/nodes/ retained forever, LIST pages grow)" as StoppedOrFenced

    Probing --> Active : probe ok and heartbeat created
    Active --> Active : renewal ok
    Active --> Draining : SIGTERM
    Active --> StoppedOrFenced : lease deadline or guard lost
    Draining --> StoppedOrFenced : drain completes or expires
    StoppedOrFenced --> [*]
```

**Diagram 9.5b — Revised (`meta/peers/` split, passive HTTP `Date` skew guard and hedged control I/O)**

```mermaid
stateDiagram-v2
    [*] --> Probing
    state "Probing (conditional writes + lexical ASCII order check)" as Probing
    state "Active (hedged renew meta/nodes/{boot}.json + advisory meta/peers/{boot})" as Active
    state "ClockSkewAlertOrFence (passive HTTP Date skew over 1s)" as ClockSkewAlertOrFence
    state "Draining (mark draining + hottest-first PublishAndRelease)" as Draining
    state "LeaseFenced (hard local deadline reached)" as LeaseFenced
    state "Stopped (meta/nodes retained forever, meta/peers swept after 10*TTL)" as Stopped

    Probing --> Active : probe ok and records created
    Active --> Active : renewal ok and skew within 1s
    Active --> ClockSkewAlertOrFence : abs skew over 1s
    ClockSkewAlertOrFence --> Active : skew recovers (alert-only mode)
    ClockSkewAlertOrFence --> LeaseFenced : strict fence mode
    Active --> Draining : SIGTERM
    Active --> LeaseFenced : hard deadline or guard lost
    Draining --> Stopped : drain completes
    Draining --> LeaseFenced : drain timeout or lease lost
    LeaseFenced --> Stopped : process exits
    Stopped --> [*]
```

---

## 10. Rollout and evidence required

| Stage | Deliverable | Gate before proceeding |
|---|---|---|
| 0 | Transport telemetry, passive HTTP `Date` skew metrics; extend [seeded simulation](testing.md#distributed-simulation) with [`workerd`-style verdict scheduling][wd-dst] of every pending `GET`/`LIST`/`PUT`/`DELETE` | Reproduce by seed and trace. Vary completion order of all ops and crash at each wait; verify against an independent acknowledged ledger. |
| 1 | Shared provider factory (`r2://`, `s3://`, `az://`) on existing format, fixing R2 `409`, provider-aware settle backoff, Azure `blockblob.Client.Upload`, and lexical-order startup probe | Pass live-cloud acceptance matrix below on isolated prefixes for all three providers. Report emulators separately. |
| 2 | Format-independent wins: skip warm admission `GET`, `open_fresh`, parallel pre-CAS/restore I/O, `meta/peers/` sweep, alarm early-stop/shard/repair/postponement fixes, shared compaction CAS + raised floor, rendezvous GC, dormancy & handoff | Measure one change at a time using §7 at matched load. Verify rollback, concurrent append, lost combined CAS, total alarm index loss, and R2 `429` behavior. |
| 2a | Opt-in write-behind (lease-checked provisional replies, pipelined flush, atomic `PublishAndRelease`, `MAX_DIRTY_ACTORS_PER_POD`) on existing format | Pass crash and clean-drain matrix below before enabling any namespace. Repeat after Stage 4. |
| 3 | Dual-format readers in server, collector, repair tools and `doctl` (supporting binary-framed manifest, `.seg` seals, and piggybacked `observed_ns`); writes unchanged | Golden bytes, max keys, legacy + PITR restore, exact retries, rollback after reads. Old binaries must reject unknown manifest versions without mutating or collecting dependencies. |
| 4 | Opt-in binary journal + `.seg` seals + piggybacked `observed_ns` on canary generations, then inline payloads | Pass seal, anti-thrash spill, missing `observed_ns` repair, corruption, migration and crash cases. Require lower total spend (including maintenance) and acceptable p99 latency, throttling and restore time per provider. |
| 5 | Broader rollout | Complete a 24-hour soak and full 7-day retention-window exercise (compaction, `.seg` GC, cold `doctl` export). Publish per-provider results. |

**Migration:** Deploy Stage 3 readers across all servers, maintenance jobs and `doctl` before enabling Stage 4 writes. Gate Stage 4 independently of `PITR_ENABLED`. Start with new canary generations; for existing PITR actors, anchor the first journal entry to the exact previous reference and snapshot lineage under the first new mutation's CAS. Never convert formats on reads, warmups or exact retries. Disabling the gate stops new conversions; roll back only to a dual-reader release that still writes converted actors. Never rewind a live manifest.

**Acceptance matrix for R2, S3 and Azure:**

- **Store semantics:** Race two creates and two guarded overwrites (one winner per guard). Exercise stale ETags, R2/S3 `409` concurrent conflicts, Azure `409 BlobAlreadyExists`, truncated responses, lost success followed by conflict, 1,024-byte key limits, multi-page listings, lexical ASCII sort order, token renewal, `429` throttling (specifically R2's ~1/s/key limit under hot-actor stress), and denial. Verify 1,152 MiB single-request `Put Blob`/`PutObject`, streaming readback, HTTP `Date` skew detection, and read-only offline export.
- **Protocol & PITR faults:** Pause old owner past takeover, lose a CAS reply, crash before/after `.seg` seal, crash between CAS and piggybacked `observed_ns` (verify successor claim CAS stamps non-backdated `observed_ns`), compact during append, delete/recreate with in-flight uploads, and corrupt/remove each dependency. Test both sides of the 7-day cutoff, clock allowance, idle heads older than retention, a `.seg` crossing the floor, and historical export concurrent with GC.
- **Invariants:** Zero lost durably acknowledged mutations, zero stale strong reads, zero duplicate committed effects on keyed retry (including watermark rejection if `IdempotencyWindow` is enabled), zero speculative events, zero incompatible schema takeovers, zero resurrections, and full progress after total alarm hint loss.
- **Write-behind:** Track provisional replies and proven publications separately. Crash before/after flush (idle single write and continuously busy actor). Stall uploads beyond `X` and verify admission stops and deadline misses surface. Verify `SIGTERM`, application close, eviction, and handoff execute `PublishAndRelease` cleanly and recover 100% of accepted writes on a fresh node; inject a drain timeout and require observable failure instead of clean exit.
- **Cost & latency benchmarks:** Run sparse single writes, hot concurrent bursts, read-heavy traffic, cold creates, cold restores, rollouts, and an idle 100k-actor alarm fleet across R2, S3 and Azure. Record per-purpose PUT/GET/LIST counts, bytes, USD per million distinct mutations, monthly idle bill, p50/p99 latency and failover time. Reject apparent savings caused by dropping work or deferring cleanup.

**Evidence boundary:** Baseline checkout `f1118af` passed `./scripts/verify.sh`, `./scripts/test-integration.sh` (S3Mock, legacy and PITR) and `./scripts/test-r2.sh` (Miniflare). All proposed format, adapter, alarm, membership, and write-behind changes are proposed work pending Stages 0–5.

[wd-push]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/leader.rs#L428-L450
[wd-take]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/leader.rs#L230-L397
[wd-epoch]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/leadership.rs#L481-L488
[wd-log]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/log.rs#L687-L799
[wd-dst]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/dst.rs#L5-L11
[wd-r2-429]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/client.rs#L740-L745
[wd-r2-pause]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/logic/lease.rs#L60-L63
[wd-r2-stall]: https://github.com/cloudflare/workerd/blob/12d79f4/src/workerd/server/cluster/logic/lease.rs#L23-L25
[r2-price]: https://developers.cloudflare.com/r2/pricing/
[r2-cas]: https://developers.cloudflare.com/r2/api/s3/conditional-operations/
[r2-consistency]: https://developers.cloudflare.com/r2/reference/consistency/
[r2-limits]: https://developers.cloudflare.com/r2/platform/limits/
[s3-price]: https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/20261214230727/us-east-1/index.json
[s3-cas]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
[s3-consistency]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel
[s3-put]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
[s3-get]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
[s3-list]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
[s3-keys]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
[s3-size]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/upload-objects.html
[az-price]: https://prices.azure.com/api/retail/prices?%24filter=serviceName+eq+%27Storage%27+and+armRegionName+eq+%27eastus%27+and+productName+eq+%27General+Block+Blob+v2%27+and+skuName+eq+%27Hot+ZRS%27+and+priceType+eq+%27Consumption%27
[az-billing]: https://learn.microsoft.com/en-us/azure/storage/blobs/map-rest-apis-transaction-categories
[az-consistency]: https://learn.microsoft.com/en-us/azure/storage/blobs/concurrency-manage
[az-cas]: https://learn.microsoft.com/en-us/rest/api/storageservices/specifying-conditional-headers-for-blob-service-operations
[az-list]: https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs
[az-put]: https://learn.microsoft.com/en-us/rest/api/storageservices/put-blob
[az-names]: https://learn.microsoft.com/en-us/rest/api/storageservices/naming-and-referencing-containers--blobs--and-metadata
[az-errors]: https://learn.microsoft.com/en-us/rest/api/storageservices/blob-service-error-codes
[az-common]: https://learn.microsoft.com/en-us/rest/api/storageservices/common-rest-api-error-codes
[az-zrs]: https://learn.microsoft.com/en-us/azure/storage/common/storage-redundancy
