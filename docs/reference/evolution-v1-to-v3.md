# `godo` architecture evolution (v1 to v2 to v3), `workerd` comparison, and benchmark compendium

> [!IMPORTANT]
> **Historical reference.** This document records internal `v1` to `v2` to `v3` design milestones. Those names are unrelated to the `v0.1.x` Go module version, the `v1/` bucket prefix, or the `format: 2` manifest. Current behavior differs in these ways:
> - The v1 storage format and its flags (`JOURNAL_ENABLED`, `PITR_ENABLED`, `COMPACTION_SHARE_CAS`) are removed.
> - `ALARM_SHARDS` and `ALARM_REPAIR_INTERVAL_S` are removed. Alarms use fixed 16 shards with timers, and cleanup uses reminders (`meta/cleanup/`).
> - PITR uses `PITR_WINDOW_DAYS` (`0` to `30`) and defaults to `0` (newest version only), not 7 days.
> - `EVICTION_POLICY` accepts only `adaptive` (the default, called `cost_wtinylfu` here) and `static`. The other policies were removed.
>
> All follow-ups in [Section 6](#6-post-v3-follow-ups-completed) (including adaptive eviction and hot-path allocation fixes) are shipped.
> For current behavior, see [configuration.md](configuration.md) and [storage.md](../guides/storage.md). For current sizing, see [the `main @ e51b944` report](../../scripts/bench/sizing/results/2026-12-21-e51b944-report.md). The [PR #45 report](performance-benchmarks.md) and [eviction policy evaluation](../rfcs/eviction-policies-comparison.md) are also historical.

> **Status:** Historical technical reference · **Date:** 2026-12-19  
> **Self-contained guide:** This document provides all background, design rationale, safety invariants, Litestream/`superfly/ltx` mechanics, Cloudflare `workerd` (`12d79f4`) comparison, and measured benchmarks across local loopback, AWS S3, Cloudflare R2, brownout/blackout chaos, and 2-pod `2 CPU / 4 GiB` 1,000 RPS stress profiling.  
> **Related documents:** [architecture.md](../architecture.md) · [rfcs/adaptive-eviction.md](../rfcs/adaptive-eviction.md) · [guides/storage.md](../guides/storage.md) · [guides/testing.md](../guides/testing.md)

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Background & Architectural Foundations](#2-background--architectural-foundations)
   - [The Stateful Actor (Durable Object) Model](#21-the-stateful-actor-durable-object-model)
   - [High-Level `godo` System Architecture](#22-high-level-godo-system-architecture)
   - [How Litestream Works — and How `godo` Leverages `superfly/ltx`](#23-how-litestream-works--and-how-godo-leverages-superflyltx)
   - [Safety Invariants Preserved Across `v1 → v2 → v3`](#24-safety-invariants-preserved-across-v1--v2--v3)
3. [Design Evolution: `v1 → v2 → v3`](#3-design-evolution-v1--v2--v3)
   - [Version 1 — Baseline (`f1118af`): Correctness-First, 4-PUT Commits](#31-version-1--baseline-f1118af-correctness-first-4-put-commits)
   - [Version 2 — Object-Storage Cost & Latency Optimization](#32-version-2--object-storage-cost--latency-optimization)
   - [Version 3 — High-RPS & High-Density Pod Scaling](#33-version-3--high-rps--high-density-pod-scaling)
   - [Commit Path Comparison (`v1` vs `v2/v3`)](#34-commit-path-comparison-v1-vs-v2v3)
   - [Actor Residency & Eviction Evolution (`v1/v2` → `v3` → Proposed Adaptive)](#35-actor-residency--eviction-evolution-v1v2--v3--proposed-adaptive)
4. [Comparison with Cloudflare `workerd` (`12d79f4`)](#4-comparison-with-cloudflare-workerd-12d79f4)
   - [How `workerd` Manages Durable Object Storage](#41-how-workerd-manages-durable-object-storage)
   - [Architectural & Feature Matrix](#42-architectural--feature-matrix)
   - [Analytical Cost & Latency Comparison (per 1M Operations)](#43-analytical-cost--latency-comparison-per-1m-operations)
   - [What `godo` Adopted from `workerd` vs. Intentionally Rejected](#44-what-godo-adopted-from-workerd-vs-intentionally-rejected)
5. [Benchmark Methodology & Measured Results](#5-benchmark-methodology--measured-results)
   - [Test Suite Taxonomy & Setup (All 5 Layers)](#51-test-suite-taxonomy--setup-all-5-layers)
   - [Test Environment & Seeded Cloud Latency Profiles](#52-test-environment--seeded-cloud-latency-profiles)
   - [Suite 1 — Local Loopback (`kind` 3-Worker, `godo-bench-b91e5899d3c4`)](#53-suite-1--local-loopback-kind-3-worker-godo-bench-b91e5899d3c4)
   - [Suite 2 — Realistic Cloud Latency (`s3_same_region` & `r2_typical`)](#54-suite-2--realistic-cloud-latency-s3_same_region--r2_typical)
   - [Suite 3 — Brownout Chaos & Complete Blackout Resilience (`r2_typical`)](#55-suite-3--brownout-chaos--complete-blackout-resilience-r2_typical)
   - [Suite 4 — 2-Pod (`2 CPU / 4 GiB`), 1,000 RPS Stress Progression & `pprof`](#56-suite-4--2-pod-2-cpu--4-gib-1000-rps-stress-progression--pprof)
   - [Suite 5 — Functional, Integration & Zero-Downtime Rolling Verification](#57-suite-5--functional-integration--zero-downtime-rolling-verification)
   - [Reproducing These Benchmarks](#58-reproducing-these-benchmarks)
6. [Post-v3 Follow-Ups (Completed)](#6-post-v3-follow-ups-completed)

---

## 1. Executive Summary

`godo` is a Go runtime and server for **SQLite-backed durable actors (Durable Objects)** whose persistent state, ownership coordination, and point-in-time recovery (PITR) depend **only on object storage** (Cloudflare R2, AWS S3, or Azure Blob) — no external database, Raft cluster, or message broker required.

Over three architectural iterations we evolved `godo` from a correctness-first baseline (**v1**) to a cost-optimized single-PUT binary journal (**v2**) to a high-density, high-RPS pod runtime (**v3**):

- **v1 → v2 (Object-storage cost & latency):** Replaced the 4-PUT serial commit chain with a **64 KiB binary-framed `leader.json` manifest**, **single-object immutable `.seg` seals**, **piggybacked PITR `observed_ns`**, **`OpenFresh`** cold starts, **`LeaseBoundedReads`**, **early-stop alarm scanning**, and optional **write-behind (`X-Actor-Provisional: true`)**.
  - **Local loopback (`kind`, 3 pods):** Warm serial mutation PUTs dropped **4.05 → 1.05/op (−74.1%)**, R2 cost **$19.26 → $4.87/M (−74.7%)**, p50 **27.81 → 9.70 ms**, throughput **2.75×**. Hot batched mutations (8 workers, 10 ms window) dropped to **0.131 PUTs/op ($0.60/M R2)**. Warm clean reads dropped **1.075 → 0.075 GETs/op (−93.0%)** at **0.59 ms p50 (1,025 req/s)**. Idle fleet LISTs dropped **−69.1%**, alarm LISTs **−94.0%**.
  - **Simulated AWS S3 same-region:** Warm serial p50 **165.35 → 51.92 ms (−68.6%, 2.88× req/s)**; warm reads p50 **33.53 → 0.88 ms (−97.4%, 9.4× req/s)**.
  - **Simulated Cloudflare R2 typical:** Warm serial p50 **816.13 → 194.76 ms (−76.1%, 3.69× req/s, −82.8% cost)**; warm reads p50 **142.20 → 1.00 ms (−99.3%, 17.1× req/s)**.
  - **Chaos & outages:** Passed `8%` `503` + `5%` drop-after-apply brownouts (`24/24` unique commits & exact replays) and both `4s` (`< LEASE_TTL_S`) and `18s` (`> LEASE_TTL_S`) complete storage blackouts (`18/18` unique commits & exact replays, offline `doctl export` `PRAGMA integrity_check = ok`).
- **v2 → v3 (High-RPS scaling on `2 CPU / 4 GiB` pods):** Removed artificial route-cache and reservation ceilings exposed by 1,000 RPS Zipf stress tests (`30s` route cache TTL with `16,384` cap and cold-claim caching, configurable `ACTOR_GROWTH_RESERVE_MIB`, `ACTOR_RESTORE_RESERVE_MIB`, `MAX_ACTORS_PER_POD`).
  - **Target achieved for warm reads:** **`999.45 RPS` (`19,989/19,989`, `0.00%` errors, `0` `429`s, `10.6 ms` p50 / `11.4 ms` p95 / `47.8 ms` p99, `0.072` GETs/read, `$0.25/M` R2)** on 2 pods using only **`~9%` of 2 CPUs** and **`8.14 MB` Go heap**.
  - **Mixed 70/30 R/W (`5,000` Zipf actors, `1,106` unique hit):** **`269.40 RPS`** (**6.5×** vs v1's `41.59 RPS`), **`0` evictions**, **`6.08%` `429`** (down from `92.6%`), `16/16` exact idempotent replays passed.
  - **`pprof` insight:** CPU and heap are nowhere near saturated; **`~33%–41%` of `alloc_space`** is repeated `regexp` compilation and **`16.2%`** is `superfly/ltx.NewEncoder`. Under scarcity, static idle timers/reservations trigger `429` shedding — motivating the [Adaptive Eviction RFC](../rfcs/adaptive-eviction.md).
- **Versus Cloudflare `workerd` (`12d79f4`):** `godo` v2/v3 matches or beats `workerd`'s per-mutation cost (**$4.87/M** measured warm serial vs **$4.86/M** analytical; **$0.60/M** hot batched) and cuts cross-node cold restores nearly **9×** (**$7.74/M** vs **$68.22/M**), **while retaining** 7-day PITR (`doctl export`), authoritative manifest CAS fencing (suffix-loss proofs), and transactional `_do_requests` idempotency.

---

## 2. Background & Architectural Foundations

### 2.1 The Stateful Actor (Durable Object) Model

Traditional stateless microservices push all mutable state into a central database (Postgres, Spanner, DynamoDB), which simplifies horizontal pod scaling but couples latency, locking, and blast radius to a shared database cluster. The **Durable Object (virtual actor)** model inverts this:

- **One actor = one isolated SQLite database.** Each actor is addressed by `(namespace, id)` (e.g., `counter/demo`, `chatroom/lobby`, `doc/abc123`).
- **Single-threaded serialized execution.** At any moment at most one pod owns an actor, and all mutations to that actor execute sequentially inside serialized SQLite transactions (`BEGIN IMMEDIATE`). There are no cross-actor distributed transactions or row-lock deadlocks.
- **Scale-to-zero & dynamic placement.** Idle actors consume zero compute once evicted; cold actors are claimed on demand by any healthy pod in the cluster and restored from object storage.
- **Zero external coordination infra.** Pods discover peers, claim actor ownership, renew node leases, and persist history exclusively through object storage conditional writes (`If-None-Match: *` and `If-Match: <etag>`).

### 2.2 High-Level `godo` System Architecture

`godo` is structured as a library module plus separate application, integration and tool modules (see [compatibility](compatibility.md#modules)):

| Package / Binary | Responsibility |
| --- | --- |
| `actor/` | Actor lifecycle registry, serialized turn loop (`turn.go`), group-commit output gate (`gate.go`), disk/slot admission cache (`cache.go`), resumable WebSocket event streams, and alarms. |
| `durable/` | Object-storage publisher: node leases & peer discovery (`lease.go`), binary-framed manifest v2 + `.seg` journal (`history.go`, `journal.go`), background compaction (`compact.go`), PITR retention & offline export (`export.go`). |
| `internal/cluster/` | Consistent-hash / manifest-cached request router (`router.go`) with mTLS peer forwarding and warm handoff. |
| `internal/sqlite/` | CGO SQLite wrapper (`db.go`) + pure-Go WAL tail reader (`wal.go`) that extracts committed 4 KiB pages without C VFS hooks. |
| `internal/ltxlog/` | Rolling XOR checksum tracker, LZ4-compressed LTX v3 encoder (`tracker.go`), and bounds-checked decoder/restore (`restore.go`). |
| `internal/store/` | Portable `Store` contract with strict CAS, status/service-code classification, `PutIfSettled` recovery, and adapters for Cloudflare R2, AWS S3, and Azure Blob. |
| `examples/cmd/godo/` | HTTP (`:8080`), gRPC (`:9090`), WebSocket, peer mTLS, Prometheus metrics/pprof (`:7001`), and bundled examples entrypoint. |
| `cmd/doctl/` | Offline read-only CLI for exporting latest or historical (`--at-txid`, `--at-time`) actor SQLite snapshots directly from object storage. |

```mermaid
flowchart TB
    Client["Clients (HTTP :8080 / gRPC :9090 / WebSocket)"]

    subgraph Cluster["godo Stateless Pod Fleet (deploy/multi.yaml)"]
        direction LR
        subgraph PodA["Pod A"]
            RA["cluster.Router\n(route cache + mTLS)"]
            AA["actor.Manager\n(serialized turns, group commit, cache)"]
            SA["SQLite WAL\n+ pure-Go wal.go"]
            PA["durable.Publisher\n(leases, CAS, .seg journal, compact)"]
            RA --> AA --> SA --> PA
        end
        subgraph PodB["Pod B"]
            RB["cluster.Router\n(route cache + mTLS)"]
            AB["actor.Manager"]
            PB["durable.Publisher"]
            RB --> AB --> PB
        end
        RA <-->|"mTLS peer forward\n& warm handoff"| RB
    end

    subgraph Storage["Object Storage Only (R2 / S3 / Azure Blob)"]
        Meta["meta/nodes/* & meta/alarms/*\n(node leases + alarm hints)"]
        Head["actors/<ns>/<id>/leader.json\n(CAS head + inline LTX trailer)"]
        Data["*.seg / *.ltx / *.snap\n(immutable history + compaction)"]
    end

    Doctl["doctl export\n(offline read-only PITR CLI)"]

    Client --> RA
    Client --> RB
    PA -->|"Conditional PUT\nIf-Match / If-None-Match"| Head
    PA --> Data
    PA --> Meta
    PB --> Head
    PB --> Data
    PB --> Meta
    Doctl -.->|"Read-only GET/LIST"| Head
    Doctl -.-> Data
```

### 2.3 How Litestream Works — and How `godo` Leverages `superfly/ltx`

`godo` does **not** run the `litestream` daemon as a sidecar. Instead, it embeds Litestream's core replication format and Go library (**`github.com/superfly/ltx` v0.5.3**) paired with `godo`'s own synchronous pure-Go WAL reader and CAS-fenced publisher.

#### How vanilla Litestream works

[Litestream](https://litestream.io/) is a streaming SQLite replication engine that continuously ships page-level deltas to object storage:

1. **SQLite WAL mechanics:** In `journal_mode=WAL`, SQLite appends modified 4 KiB pages as 24-byte-header frames to `db.sqlite-wal` instead of overwriting `db.sqlite` in place. Frames with `dbSize > 0` mark commit boundaries. `db.sqlite-shm` holds two copies of `WalIndexHdr` recording the committed frame count (`mxFrame`), WAL salts (`salt1`/`salt2`), and cumulative checksum.
2. **Preventing unreplicated checkpoints:** Litestream holds a long-lived SQLite read transaction so SQLite's auto-checkpointing cannot overwrite WAL frames before replication captures them, then runs checkpoints itself once captured.
3. **Shadow WAL & LTX v3 encoding:** Litestream copies newly committed frames into a shadow WAL, deduplicates repeated writes to the same page number, and encodes immutable **LTX (Log Transaction) v3** files containing:
   - Header: `PageSize`, `Commit` (final DB page count), `MinTXID..MaxTXID`, `PreApplyChecksum`, and timestamp.
   - Sorted unique dirty pages, individually compressed with **LZ4**.
   - Trailer: **`PostApplyChecksum`**, a 64-bit rolling XOR checksum over `(pgno, page_bytes)` across the *entire* database, mathematically proving that applying LTX `k` to state `k-1` yields the exact bit-for-bit expected database.
4. **Tiered compaction & PITR restore:** Litestream asynchronously uploads L0 LTX files, compacts them into L1/L2/L3 and full snapshots, and restores to any timestamp by replaying a covering snapshot plus contiguous LTX deltas.

#### Why `godo` cannot run vanilla Litestream as a sidecar

| Requirement | Vanilla Litestream | `godo` Durable Objects |
| --- | --- | --- |
| **Durability boundary** | Asynchronous background polling; SQLite commits return *before* upload completes. | **Synchronous output gate** — replies wait until object-store CAS proves durability (unless explicitly opted into write-behind). |
| **Multi-writer fencing** | Assumes one exclusive local writer; two pods racing will corrupt the bucket. | **Strict single-writer fencing** via conditional `leader.json` CAS + monotonic node leases. |
| **Density & lifecycle** | 1–tens of long-lived DBs per host with persistent goroutines. | **Hundreds to thousands of ephemeral actors per pod** claimed, idled, evicted, and handed off dynamically. |
| **Atomic metadata binding** | Replicates SQLite bytes only. | Atomically binds LTX position, SHA-256 digest, schema version, and alarm hint inside one `leader.json` CAS. |

#### How `godo` embeds `superfly/ltx` directly

1. **Synchronous pure-Go WAL tail capture (`internal/sqlite/db.go`, `internal/sqlite/wal.go`):** Opens each actor SQLite DB with `journal_mode=WAL`, `wal_autocheckpoint=0`, `cache_spill=OFF`, `page_size=4096`, and `SetMaxOpenConns(1)`. Right after `tx.Commit()`, ~120 lines of pure Go validate both `WalIndexHdr` copies in `-shm`, `pread` only the newly committed frames from `-wal`, and keep the last frame per dirty page. Rolled-back frames past `mxFrame` are ignored automatically with zero C VFS shims. `PRAGMA wal_checkpoint(TRUNCATE)` runs **only** after the manifest CAS confirms durability.
2. **Rolling XOR checksum & LTX v3 encoding (`internal/ltxlog/tracker.go`):** Maintains the per-page `ltx.Checksum` slice (at most 2 MiB for a 1 GiB actor at 4 KiB pages) and rolling XOR sum, emitting standard LTX v3 buffers through the pooled encoder in `internal/ltxlog/encoder.go`.
3. **In-memory group-commit compaction (`actor/gate.go`):** When multiple turns batch into one publication group, `ltxlog.Compact` merges their LTX buffers in memory into a single delta (`MinTXID..MaxTXID`), deduplicating pages touched multiple times within the group before upload.
4. **Verified restore & folded compaction images (`internal/ltxlog/restore.go`, `durable/compact.go`):** On restore, `ltx.NewDecoder` validates LZ4 v3 block lengths (preventing corrupted headers from triggering huge allocations) and verifies every `PostApplyChecksum`. During live execution, `durable/compact.go` folds every *published* batch into a private unlinked image (`s.image`), so background compaction streams full snapshots via `Tracker.Snapshot()` without touching the live speculative SQLite file.

```mermaid
flowchart TB
    subgraph Turn["1. Serialized SQLite Turn"]
        direction LR
        T1["BEGIN IMMEDIATE<br/>Handler + _do_requests INSERT"] --> T2["tx.Commit()<br/>appends 4 KiB frames to -wal"]
        T2 --> T3["Pure-Go wal.go<br/>reads -shm + new -wal frames"]
    end

    subgraph LTX["2. superfly/ltx Pipeline"]
        direction LR
        L1["Tracker.Encode()<br/>LZ4 LTX v3 + rolling XOR"] --> L2["ltxlog.Compact()<br/>merge N turns -> 1 delta"]
        L2 --> L3["Folded s.image<br/>verified batches only"]
    end

    subgraph Store["3. CAS-Fenced Storage"]
        direction LR
        S1["Inline in leader.json<br/>small batches, 1 PUT"]
        S2["External .ltx / .seg seal<br/>large or rolled batches"]
        S3["Tracker.Snapshot()<br/>background compaction"]
    end

    subgraph Recovery["4. Restore & doctl Export"]
        direction LR
        R1["Read leader.json<br/>+ covering snap/.seg/.ltx"] --> R2["ltx.NewDecoder()<br/>verify checksums + LZ4 bounds"]
        R2 --> R3["Atomic os.Link()<br/>verified db.sqlite"]
    end

    T3 --> L1
    L2 --> S1
    L2 --> S2
    L3 --> S3
    S1 --> R1
    S2 --> R1
    S3 --> R1
```

### 2.4 Safety Invariants Preserved Across `v1 → v2 → v3`

Every optimization in this document preserves the following non-negotiable invariants:

- **Single-writer lease & manifest CAS:** Every actor ownership claim and durable commit advances `leader.json` with a strict conditional write (`If-None-Match: *` on creation, `If-Match: <etag>` on update). There is no multi-key atomicity; every mutable transition changes the body with a fresh nonce, and retries reuse the exact same guard, bytes, and nonce.
- **Generation fencing:** Each claim increments the actor's monotonic `epoch` (generation). Stale owners or delayed requests carrying an old epoch are rejected.
- **Transactional idempotency:** Mutation keys are scoped to one actor generation and bound to the complete request fingerprint in `_do_requests` inside the *same* SQLite transaction as handler state changes. Reusing a key with identical bytes replays the exact original response; reusing a key with different bytes returns HTTP `409` / gRPC `AlreadyExists`.
- **Ambiguous-outcome settlement:** SDK automatic write retries are disabled. Lost responses, `io.EOF`, or potentially applied errors enter `PutIfSettled` to determine whether the guarded write landed before retrying or failing closed.
- **Authoritative head / suffix-loss proof:** Because `leader.json` records the exact head TXID and digest (not just a listable prefix), a missing final acknowledged batch is detected rather than silently treated as an earlier valid state.
- **PITR retention and offline export:** `doctl export` reconstructs latest or historical (`--at-txid`, `--at-time`) SQLite files read-only using conservative `r2ClockError = 1s` UTC bounds. This design used a fixed 7-day window; current releases default to `PITR_WINDOW_DAYS=0` and accept `0` to `30`.
- **Local volatile separation:** `-local` (`actor.NewVolatile`) stays strictly isolated from durable object-storage behavior; durable-only features reject local mode explicitly.

---

## 3. Design Evolution: `v1 → v2 → v3`

### 3.1 Version 1 — Baseline (`f1118af`): Correctness-First, 4-PUT Commits

The original `godo` implementation proved the SQLite + LTX + object-storage-only model end-to-end, including multi-replica failover, rolling upgrades, and offline PITR. However, it paid heavy **per-operation object-storage amplification**:

1. **4 serial PUTs per unbatched PITR mutation:**
   - `PUT <seq>.ltx` (external page delta)
   - `PUT <seq>.json` (SHA-256-bound predecessor link)
   - `PUT leader.json` (`If-Match` CAS advance)
   - `PUT <seq>.ack` (create-only PITR confirmation timestamp)
   Plus `GET leader.json` route validation, totaling **5 serial RTTs** (~150 ms at 30 ms RTT; >800 ms on R2).
2. **Every warm clean read performed `Validate` GETs:** Even when the local pod held an active healthy lease, read-only groups executed `GET leader.json` (plus routed `pub.Owner`), costing **1–2 GETs per read**.
3. **Eager `_do_requests` baseline on cold empty actors:** Reading a brand-new absent actor triggered a claim, uploaded a baseline snapshot containing an empty `_do_requests` table, CAS'd `leader.json`, and wrote `.ack` — **4 PUTs just for a cold read**, and **8 PUTs for a cold first mutation**.
4. **Heavy background polling:** `16` alarm shards scanning every `2s` generated continuous `LIST` and `GET` traffic even on an idle cluster.
5. **High-density scaling bottlenecks (uncovered later in stress tests):**
   - `5s` route cache TTL + invalidating routes on `429 ErrOverloaded`.
   - Static worst-case disk reservations in `actor/cache.go`: `ltxlog.MaxPages * ltxlog.PageSize` = **1 GiB** (doubled to **2 GiB** by `withImage()`), capping a `7 GiB` `DiskHigh` pod to **`3` concurrent cold restores**.
   - Static `32 MiB` growth reserve (`144 MiB` per open actor with image) and fixed `MaxActors = 256`.
   - Fixed `IDLE_DB_CLOSE_DELAY_S` / `IdleEvict = 2 * IdleDBClose` timer regardless of pod resource abundance or scarcity.

### 3.2 Version 2 — Object-Storage Cost & Latency Optimization

Version 2 eliminated unnecessary round trips and object-storage operations while keeping **PITR history, CAS fencing, and `_do_requests` idempotency**. This design used a fixed 7-day PITR window; current releases default to `PITR_WINDOW_DAYS=0`.

1. **64 KiB binary-framed `leader.json` manifest (replacing 16 KiB JSON+base64 draft):**
   - Wire format: canonical JSON header line + `\n` + length-prefixed, optionally zstd-compressed LTX v3 payloads right inside `leader.json`.
   - **Why 16 KiB failed on the real counter trace:** In a 100-write counter trace, each mutation inserts an incompressible 32-byte SHA-256 fingerprint + key into `_do_requests`, causing SQLite B-tree page splits (encoded LTX deltas ranged **315 to 10,339 bytes**). An earlier 16 KiB JSON+base64 draft (with split `.idx` + `.pak` seals) paid +33% base64 overhead and fired a 2-PUT + 2-GET seal every **~3.1 writes**, nearly erasing the benefit of inlining (`$12.52/M` on R2 vs `$14.15/M` with inlining off).
   - Moving to a **64 KiB binary-framed manifest** (~200 B/descriptor, no base64, optional zstd) + **anti-thrash spill (`min_seal_entries = 4`)** packs **~16–32 entries** before sealing.
2. **Single-object immutable `.seg` seals:**
   - When the inline tail approaches 64 KiB (or hits entry limits), older inline payloads are sealed into **one** immutable `.seg` object (`"GSEG"` magic + JSON index + concatenated payloads) — **1 PUT + 1 GET** instead of separate `.idx` + `.pak` objects (which leaked unbounded `.idx` metadata forever and doubled restore GETs).
3. **Piggybacked PITR `observed_ns` + idle-only debounced `.ack`:**
   - Instead of writing a separate create-only `.ack` PUT after every mutation, the publisher records the previous CAS's observed timestamp (`observed_ns`) inside the *next* mutation's `leader.json` CAS. A standalone `.ack` is only written on idle debounce if no subsequent mutation arrives.
4. **`OpenFresh` (eliminating eager cold-read baseline PUTs):**
   - Empty generations defer creating the `_do_requests` baseline until the first mutation. Cold read on an absent actor drops from **4 PUTs → 1 PUT** (claim only); first write after cold read drops from **4 PUTs → 2 PUTs**.
5. **`LeaseBoundedReads`:**
   - Under an active local node lease (bounded by passive HTTP `Date`-header clock-skew monitoring, `r2ClockError = 1s`), warm clean reads skip `GET leader.json` entirely — dropping reads to **0 store GETs** on the hot path (~0.07 GETs/read amortized across initial route lookup).
6. **Opt-in `WriteBehindWindow` (`X-Actor-Provisional: true`):**
   - Configured per namespace (`WRITE_BEHIND_WINDOWS='{"counter":"2s"}'`; default `0s` = fully durable). Allows provisional replies after local SQLite commit checked against the live monotonic lease (`p.Live()`, **0 object-store RTTs**), flushing atomically on deadline, pressure, or `SIGTERM` via `PublishAndRelease`. The window is a flush target, not a hard loss bound: a crash can lose provisional writes since the last publication, and stalled or failed flushes can extend that beyond `X` seconds. Only the published prefix enters recovery or PITR.
7. **Parallel pre-CAS staging, early-stop alarm `Walk`, compaction break-even & multi-cloud factory:**
   - `ALARM_SHARDS=1` + `ALARM_REPAIR_INTERVAL_S=3600` (historical flags, now removed) cuts idle alarm LISTs by **94%** and pod goroutines by **42.9%**. Alarm shards are now fixed at 16, and delivery uses timers.
   - Compaction triggers use `COMPACTION_MIN_KIB` (default `1 MiB`), `COMPACTION_MIN_OBJECTS` (default `32`), and `COMPACTION_RATIO` times snapshot bytes; the earlier provider-specific GET break-even estimate was analytical rationale, not a shipped runtime rule.
   - Unified provider factory supporting `r2://`, `s3://`, and `az://` with strict status+code classification (handling R2 `409` on concurrent conditional writes, S3 `409 ConditionalRequestConflict`, Azure `409`/`412` and ETag normalization) and Prometheus metrics (`godo_store_requests_total`, `godo_store_bytes_total`, `godo_clock_skew_seconds`).

### 3.3 Version 3 — High-RPS & High-Density Pod Scaling

When we moved from single-actor microbenchmarks to a **2-pod (`2 CPU / 4 GiB`), 1,000 RPS stress test** under `s3_same_region` latency, **v2 topped out at ~41–218 RPS** with heavy `429` shedding. Profiling and trace inspection revealed four concrete runtime bottlenecks:

1. **Uniform `128`-actor / `128`-worker client ceiling:** The initial stress run capped both actors and concurrency at `128`, masking real Zipf multi-tenant working sets. Replaced with a pooled Go HTTP load generator ([`scripts/bench/loadgen/main.go`](../../scripts/bench/loadgen/main.go)) supporting `zipf`, `tiered`, and `uniform` distributions up to `5,000+` actors and `512+` workers, open-loop 1 ms pacing, separate read/write percentiles, and post-run replay verification.
2. **Route-cache churn (`5s` TTL + `429` invalidation loop):** Every `429 ErrOverloaded` cleared `r.routes[key]`, triggering a positive feedback loop (`429` → delete route → `~26 ms` `get:route` GET → more `429`s). Under `stress_warm_reads`, that caused **`18,423` `get:route` GETs (`7.19` GETs/read)**!
   - **Fix (`internal/cluster/router.go`, `actor/manager.go`):** Raised route cache TTL **`5s → 30s`**, cap **`4,096 → 16,384`** (later raised to **`65,536`**), added `actor.(*Manager).LocalEpoch(key)`, and refreshed `r.routes[key]` on successful local and remote calls (including cold local claims).
3. **Worst-case `2 GiB` restore & `32 MiB` growth reservations:** Inside `7 GiB` `DiskHigh`, reserving `2 GiB` per concurrent cold restore capped each pod to **`3` concurrent restores** (`6` across 2 pods).
   - **Fix (`internal/sqlite/db.go`, `actor/`, `internal/config/`):** Exposed backward-compatible flags (keeping defaults unchanged for `single.py` and `actor/cache_test.go`):
     - `ACTOR_GROWTH_RESERVE_MIB` (`2..32`, default `32`)
     - `ACTOR_RESTORE_RESERVE_MIB` (`4..1024`, default `0` auto: `1 GiB` in `static`, `16 MiB` in non-static)
     - `MAX_ACTORS_PER_POD` (`256..100000`, default `4096`; library `actor.Options` zero value remains `256`)
4. **Aggressive `IDLE_DB_CLOSE_DELAY_S=5` (`10s` eviction):** Evicting Zipf tail actors every 10s forced constant cold restores and `put_match:release` churn (`435–540` releases per 20s). Raising `IDLE_DB_CLOSE_DELAY_S=60` dropped releases to **`0`**.

**Result & discovery from live `pprof` on `2 CPU / 4 GiB` pods:**
- Warm reads hit **`999.45 RPS` (`0.00%` errors, `0` `429`s, `10.6 ms` p50, `$0.25/M` R2)** using only **`~9%` of 2 CPUs** and **`8.14 MB` Go heap**.
- Mixed 70/30 R/W (`5,000` Zipf actors, `1,106` unique hit) hit **`269.40 RPS` (`6.5×` vs v1, `0` evictions, `6.08%` `429`)**.
- **`pprof` hotspot discovery:** **`~33%–41%` of all `alloc_space`** is repeated **`regexp` compilation** (`~110 MB/8s` on reads, `~236 MB/8s` on mixed), followed by **`superfly/ltx.NewEncoder` (`16.2%`, `93.5 MB/8s`)**.
- **Resource model discovery:** Each open SQLite actor holds **`~5.4` FDs** and **`~2.4` goroutines** (`sql.DB.connectionOpener` = `20.2%` of goroutines). Closing the DB handle (**Warm Dormant**) drops FDs and `sql.DB` goroutines to **0** with **0 PUTs** — motivating the [Adaptive Eviction RFC](../rfcs/adaptive-eviction.md).

### 3.4 Commit Path Comparison (`v1` vs `v2/v3`)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Actor (godo)
    participant S as Object Store (R2/S3/Azure)

    Note over C,S: v1 Baseline — 4 serial PUTs + route/validate GETs (5 RTTs)
    C->>A: POST /increment (Idempotency-Key)
    A->>S: GET leader.json (route / owner check)
    A->>S: PUT seq.ltx (external delta)
    A->>S: PUT seq.json (parent link)
    A->>S: PUT leader.json (If-Match CAS)
    A->>S: PUT seq.ack (create-only PITR ack)
    A-->>C: 200 OK

    Note over C,S: v2 / v3 Optimized — 1 inline CAS PUT, piggybacked PITR (1 RTT)
    C->>A: POST /increment (Idempotency-Key)
    Note right of A: Warm route cached (30s TTL)
    A->>S: PUT leader.json (If-Match CAS + 64 KiB inline LTX + prev observed_ns)
    A-->>C: 200 OK
    Note over A,S: Only when inline tail fills: 1 background/rollover PUT *.seg (GSEG + JSON index + payloads)
```

### 3.5 Actor Residency & Eviction Evolution (`v1/v2` → `v3` → Proposed Adaptive)

```mermaid
stateDiagram-v2
    [*] --> Restoring: cold Invoke
    Restoring --> Hot: claim + restore OK
    Hot --> WarmDormant: demote DB (0 PUTs, 0 FDs)
    WarmDormant --> Hot: local reopen (~2-5 ms, 0 GETs)
    WarmDormant --> ColdReleasing: scarcity or long idle
    ColdReleasing --> Evicted: PublishAndRelease (1 PUT)
    Hot --> ColdReleasing: critical pressure / shutdown
    Evicted --> [*]
```

| Tier / Mechanism | `v1 / v2` (Static) | `v3` (Tuned Bounds) | Shipped Adaptive (`EVICTION_POLICY=adaptive`) |
| --- | --- | --- | --- |
| **Restore reservation** | Fixed `2 GiB` (`max 3` concurrent in `7 GiB`) | Configurable `ACTOR_RESTORE_RESERVE_MIB` (`4..1024`) | Two-stage: `max(16 MiB, last_known_size)` → actual + growth step |
| **Idle DB close & eviction** | Fixed `IDLE_DB_CLOSE_DELAY_S` / `2×` evict | Tuned `IDLE_DB_CLOSE_DELAY_S=60` | Dimension-routed pressure controller (`Abundant 10m/60m` → `Critical` immediate) |
| **Victim selection** | Pure FIFO/LRU (`a.last`) | Pure FIFO/LRU (`a.last`) | Hybrid W-TinyLFU + disk-pressure cost-density (`cost_wtinylfu`; originally proposed as GDSF in RFC) |

---

## 4. Comparison with Cloudflare `workerd` (`12d79f4`)

### 4.1 How `workerd` Manages Durable Object Storage

Cloudflare's self-hosted [`workerd` cluster implementation](https://github.com/cloudflare/workerd) (analyzed at commit `12d79f4`, `src/workerd/server/cluster/`) also backs per-actor SQLite databases with object storage (R2/S3). Its design makes a fundamentally different trade-off around R2's single-key rate limit:

- **Avoiding `leader.json` writes on commit:** On commit, `workerd` writes a merged, gzipped batch to a fresh unique key `log/<desc-session>/<asc-end>` (**1 PUT**), then confirms `leader.json` still names its epoch (**1 GET**). `workerd`'s source explicitly documents that **Cloudflare R2 returns `429` above ~1 write/sec to a single key** and **stalls writes ~5.5s roughly every 5 minutes**. Writing unique keys removes R2's single-key ceiling.
- **What `workerd` trades away:**
  - **Cross-node takeover requires `LIST` + inherited snapshot:** On failover, `workerd` issues strongly consistent `LIST` calls to discover the tail of the last epoch, downloads up to 16 files in parallel, and normally uploads an inherited snapshot before CAS-opening the new epoch (**3 PUTs + 2–4 LISTs + `d+2` GETs**).
  - **No authoritative head for suffix-loss proof:** A valid hash-chain prefix ending at batch 99 looks identical to batch 100 disappearing after acknowledgment; hash chains detect interior gaps, not a vanished tail.
  - **No 7-day PITR history chain** and **no built-in `_do_requests` transactional idempotency table**.
  - **Wall-clock lease fencing** (`expires_ms` guarded by HTTP `Date` skew `<= 2s`) and **$O(N^2)$ peer discovery GETs** (every pod reads every peer record every 3s).

### 4.2 Architectural & Feature Matrix

| Capability | `godo` v1 (Baseline) | `godo` v2/v3 (Durable) | `godo` v2/v3 (Write-Behind) | `workerd` (`12d79f4`) |
| --- | --- | --- | --- | --- |
| **Per-actor engine** | SQLite WAL + `superfly/ltx` | SQLite WAL + `superfly/ltx` | SQLite WAL + `superfly/ltx` | SQLite + gzipped batch log |
| **Commit write pattern** | 4 serial PUTs (`.ltx`, `.json`, `leader.json`, `.ack`) | **1 inline `leader.json` CAS PUT** + `.seg` seal | **0 PUTs** during window `X`; atomic flush | 1 unique-key `PUT` + 1 `GET leader.json` |
| **R2 ~1 write/s/key limit** | Applies (CAS `leader.json`) | Applies (mitigated by group commit) | Bypassed during window `X` | **Avoided** (unique keys per batch) |
| **Authoritative head / suffix-loss proof** | Yes (`leader.json` CAS) | **Yes** (`leader.json` CAS) | Published prefix only | No (latest-listable tail) |
| **7-day PITR & offline export** | Yes (`doctl export`) | **Yes** (`doctl export`) | Published prefix only | **No** (latest state only) |
| **Transactional idempotency** | Yes (`_do_requests`) | **Yes** (`_do_requests`) | Provisional until flushed | **No** (app-level) |
| **Warm clean read path** | 1–2 GETs (`Validate`) | **0 GETs** (`LeaseBoundedReads`) | **0 GETs** | **0 GETs** |
| **Cold brand-new actor 1st read** | 4 PUTs (eager baseline) | **1 PUT** (`OpenFresh` claim) | **1 PUT** | 1 PUT + 1 GET (`open_fresh`) |
| **Cross-node restore (100 deltas)** | 1 PUT + 203 serial GETs | **1 PUT + ~9 GETs** (`.seg` seals) | 1 PUT + ~9 GETs | 3 PUT + 4 LIST + 102 GET |
| **Same-node dormant wakeup** | Re-acquire if evicted | Tuned `IDLE_DB_CLOSE_DELAY_S` (*adaptive RFC next*) | Same | **0 ops** (`DORMANT_MAX = 65,536`) |
| **Peer discovery scaling** | `LIST meta/nodes/` | `LIST meta/nodes/` (linear) | Same | Read every peer record / 3s ($O(N^2)$) |
| **Write-behind / provisional mode** | No | No (always durable) | **Yes** (opt-in per namespace) | No (always durable gate) |
| **Multi-cloud support** | R2 only | **R2, AWS S3, Azure Blob** | **R2, AWS S3, Azure Blob** | S3/R2-compatible |

### 4.3 Analytical Cost & Latency Comparison (per 1M Operations)

List pricing used throughout this document:
- **Cloudflare R2 Standard:** `$4.50/M` Class A (`PUT`/`LIST`), `$0.36/M` Class B (`GET`)
- **AWS S3 Standard:** `$5.00/M` `PUT`/`LIST`, `$0.40/M` `GET`
- **Azure Blob Hot:** `$6.50/M` `PUT`, `$0.50/M` `GET`

Analytical latency assumes illustrative `1 RTT ≈ 30 ms` same-region object storage (see Section 5 for real measured numbers under loopback, `s3_same_region`, and `r2_typical`):

| Scenario | `godo` v1 (PITR) | Original 16 KiB Draft | `godo` v2/v3 Revised (PITR) | `workerd` (`12d79f4`, no PITR) |
| --- | --- | --- | --- | --- |
| **1M warm durable mutations (1/group)** | `4 PUT + 1 GET` · 5 RTT<br>**$18.36 R2** / $20.40 S3 / $26.50 Az | `2.25 PUT + 1.25 GET` · 3 RTT<br>**$10.58 R2** / $11.75 S3 / $15.25 Az | **`1.0625 PUT + 0.0625 GET` · 1 RTT**<br>**$4.80 R2** / $5.34 S3 / $6.94 Az | `1 PUT + 1 GET` · 2 RTT<br>**$4.86 R2** / $5.40 S3 / $7.00 Az |
| **1M hot durable mutations (5/group)** | `0.80 PUT + 1.00 GET` · 5 RTT+win<br>**$3.96 R2** / $4.40 S3 / $5.70 Az | `0.45 PUT + 1.05 GET` · 3 RTT+win<br>**$2.40 R2** / $2.67 S3 / $3.45 Az | **`0.2125 PUT + 0.0125 GET` · 1 RTT+win**<br>**$0.96 R2** / $1.07 S3 / $1.39 Az | `0.20 PUT + 0.20 GET` · 2 RTT<br>**$0.97 R2** / $1.08 S3 / $1.40 Az |
| **1M write-behind mutations (40/flush)** | N/A | `0.10 PUT + 2.00 GET` · 2 RTT<br>**$1.17 R2** | **`0.027–0.052 PUT` · 0 RTT (<1 ms)**<br>**$0.12–$0.23 R2** | N/A |
| **1M warm sequential reads** | `2 GET` · 2 RTT<br>**$0.72 R2** / $0.80 S3 / $1.00 Az | `2 GET` · 2 RTT<br>**$0.72 R2** | **Strong:** `1 GET` (**$0.36 R2**)<br>**Lease-bounded:** `0 GET` (**$0.00**) | **`0 GET` · 0 RTT (<1 ms)**<br>**$0.00** |
| **1M cold brand-new actor 1st reads** | `4 PUT + 3 GET` · ~7 RTT<br>**$19.08 R2** | `3 PUT + 3 GET` · ~6 RTT<br>**$14.58 R2** | **`0–1 PUT` (`OpenFresh`)**<br>**$0.36 R2** (`Preview`) / ~$4.86 (claim) | `1 PUT + 1 GET` (`open_fresh`)<br>**$4.86 R2** |
| **1M cold brand-new actor 1st writes** | `8 PUT + 2–3 GET` · ~11 RTT<br>**$36.72 R2** | `5 PUT + 2–3 GET` · ~8 RTT<br>**$23.22 R2** | **`2 PUT + 1 GET` · ~3 RTT**<br>**$9.36 R2** / $10.40 S3 / $13.50 Az | `2 PUT + 2 GET` · 4 RTT<br>**$9.72 R2** / $10.80 S3 / $14.00 Az |
| **1M cold restores (snap + 100 deltas)** | `1 PUT + 203 GET` · ~204 RTT<br>**$77.58 R2** | `1 PUT + 70 GET` · ~25 RTT<br>**$29.70 R2** | **`1 PUT + 9 GET` · ~4–9 RTT**<br>**$7.74 R2** / $8.60 S3 / $11.00 Az | Cross-node: `3 PUT + 4 LIST + 102 GET` (**$68.22 R2**)<br>Dormant: **$0.00** |
| **Idle 3-pod / 100k-actor fleet (per month)** | `2.33M PUT + 14.94M LIST + 4.324B GET`<br>**~$1,634 R2** | **~$50–$85 R2** | **`2.33M PUT + 2.85M LIST + 3.0M GET`**<br>**~$24.39 R2** / $27.10 S3 / $35.17 Az | `2.59M PUT + 2.59M LIST + 7.78M GET`<br>**~$26.11 R2** |

### 4.4 What `godo` Adopted from `workerd` vs. Intentionally Rejected

- **Adopted:**
  1. `OpenFresh` empty-actor creation (no baseline snapshot upload for empty DBs).
  2. Passive HTTP `Date`-header clock-skew monitoring at 0 extra RPCs (protects the 1s PITR UTC bound).
  3. Provider-aware `409`/`429` classification and a `100 ms` contended settle pause on R2 (vs `50 ms` on S3/Azure).
  4. Deferred alarm postponement (only new or earlier wakes block commits).
  5. Deterministic simulation testing (`durable/simulation_test.go`, `durable/dst_test.go`) with injected faults; reusable `Apply` / `FailBefore` / `FailAfter` / `Unknown` verdicts live in `storetest.FaultStore` (`internal/store/storetest/fault.go`).
  6. Dormant local caching (motivating `WarmDormant` in the [Adaptive Eviction RFC](../rfcs/adaptive-eviction.md)).
- **Intentionally kept different:**
  - `godo` retains authoritative `leader.json` CAS fencing (suffix-loss proof), 7-day PITR history chains, transactional `_do_requests` idempotency, and linear peer discovery (`LIST meta/nodes/`) instead of $O(N^2)$ polling.
  - Note: An epoch-only unique-key log remains a documented R2-specific fallback *only* if a workload requires single-actor durable commits > 1 group/s on R2 that cannot be served by group commit or write-behind.

---

## 5. Benchmark Methodology & Measured Results

### 5.1 Test Suite Taxonomy & Setup (All 5 Layers)

`godo` validates correctness, resilience, cost, and high-RPS scaling across **5 test layers**, orchestrated individually or through [`scripts/run-validation.sh`](../../scripts/run-validation.sh).

#### Layer 1 — Static Checks, Unit Tests, Race Coverage, DST & Fuzzing

- **Static & race suite (`scripts/verify.sh`, `scripts/coverage.sh`):** Runs `gofmt`, `go mod tidy`, protobuf drift check (`scripts/proto.sh`), `go vet`, `staticcheck`, `revive` (exported comment rules via `revive.toml`), `CGO_ENABLED=1 go test -race ./...`, a 60% statement coverage floor, and binary build. Supports `lint` and `test` stages separately.
- **Deterministic Simulation Tests (DST):** `go test ./durable -run TestDistributedSimulation` executes 50 seeded virtual-time scenarios (5 under `-short`) across 3 processes and 8 actors with injected faults (`8%` pre-apply `503`, `4%` lost response, `4%` post-apply `503`), lease renewal stalls, and removed alarm hints. `TestJournalV2DeterministicSimulation` separately runs four seeded v2 journal scenarios (60 steps each).
- **Fuzz targets:** `FuzzParseBucket` (`./internal/config`), `FuzzParseDataKey` (`./internal/store`), `FuzzCursorApply`, and `FuzzStreamFrameJSON` (`./actor`).
- **Benchmark harness & proxy unit tests:** `python3 -B -m unittest discover -s scripts/bench -v` (`scripts/bench/test_bench.py`) verifies config completeness, cost math, and regression thresholds; `node --test scripts/r2/netem.test.mjs` verifies deterministic log-normal latency sampling and blackout controls.

#### Layer 2 — Storage Adapter Integration Tests

- **`scripts/test-integration.sh`:** Runs Testcontainers S3Mock (R2 & S3 configs) and Azurite (`az://`) suites for the current v2 format (startup probes, conditional writes, recovery, alarms, streams, export, deletion).
- **`scripts/test-r2.sh`:** Runs a temporary loopback Miniflare R2 bucket (Node 24) to test SigV4 signing, invalid-signature rejection, restart recovery, snapshots, retention, and offline `doctl` export.

#### Layer 3 — Kubernetes (`kind`) Functional & Failure Tests (`scripts/test-kind.sh`)

Runs on disposable `kind` clusters with an in-cluster signed Miniflare R2 pod (`scripts/r2/barrier.mjs`). Beyond the 4 historical modes below, `test-kind.sh` now also includes `failover`, `chat`, `editor`, `agents`, `starter`, `soak`, and `fleet` ([testing guide](../guides/testing.md#distributed-verification)):

| Mode | Topology | What It Validates |
| --- | --- | --- |
| `single` | 1 pod (`deploy/single.yaml`) | 10,000 acknowledged increments + exact replays, `SIGKILL` & forced pod replacement while holding a committed manifest PUT response, and 96 cold actors disk reclamation / `429` backpressure. |
| `multi` | 3 workers / 3 pods (`deploy/multi.yaml`) | Concurrent conditional claims, warm handoffs, stale epoch rejection, gRPC/WebSocket streams through owner/proxy failures, mid-takeover `SIGKILL` recovery, remote alarms, and `doctl` export parity. |
| `mixed` | Stable + canary Deployments | Disjoint migration sets sharing one bucket; ensures migrated state routes only to schema-capable owners and survives targeted GET/PUT interruptions. |
| `rolling` | 3 pods (`d560705` ↔ current; historically `ad720a5` and `ffa7edc9`) | Zero-downtime forward upgrade and rollback under continuous traffic with **0** retries, **0** failures, and **0** traffic gaps. |

#### Layer 4 — Parameterized Benchmark, Cloud Latency & Resilience Suite (`scripts/bench/`)

Driven by `scripts/test-kind-bench.sh` / `scripts/bench/runner.py`, configured declaratively in [`scripts/bench/config.json`](../../scripts/bench/config.json), and compared against [`scripts/bench/baseline.json`](../../scripts/bench/baseline.json).

**How it runs:**
1. Provisions a `kind` cluster (`--replicas 3` default, or `2` for 2-pod stress) with optional resource limits (`--pod-cpu-limit`, `--pod-mem-limit`) and `PPROF_ENABLED=1`.
2. Places [`scripts/r2/netem.mjs`](../../scripts/r2/netem.mjs) in front of Miniflare R2 to inject seeded log-normal latency per S3 verb, tail spikes, `503`s, drop-after-apply faults, and full blackouts.
3. For each **mode** below, patches the `godo` Deployment env vars (feature flags + isolated bucket suffix), waits for rollout, executes the mode's **scenarios** (`scripts/bench/scenarios.py`), diffs Prometheus counters (`:7001/metrics`) before/after, and projects R2/S3/Azure USD per 1M ops.

| Mode | Historical Pod Env Flags (v1 flags since removed) | Scenarios Executed & Purpose |
| --- | --- | --- |
| `baseline` *(removed with v1)* | v1 defaults, `GROUP_COMMIT_WINDOW_MS=0` | `warm_single` (40 serial writes), `warm_reads` (40 sequential reads), `cold_open_fresh` (cold read + 1st write), `idle_fleet` (15s idle ops), `docker_stats`. |
| `baseline_batched` *(removed with v1)* | v1 defaults, `GROUP_COMMIT_WINDOW_MS=10` | `hot_batch` (8 workers × 20 writes to 1 hot actor), `pprof`. |
| `optimized` | v2 (`JOURNAL_INLINE=1`, `OPEN_FRESH=1`, `ALARM_SHARDS=1`, `ALARM_REPAIR_INTERVAL_S=3600`, `LEASE_BOUNDED_READS=1`, unbatched; historically also set removed `JOURNAL_ENABLED=1`) | Same as `baseline` **plus** `restore_and_pitr` (100 mutations → idle evict → cold `.seg` restore + offline `doctl export` at `latest`, `--at-txid 50`, `--at-time`). |
| `optimized_batched` | v2 + `GROUP_COMMIT_WINDOW_MS=10` | `hot_batch` + `pprof`. |
| `write_behind` | v2 + `WRITE_BEHIND_WINDOWS='{"counter":"2s"}'` | `write_behind` (`X-Actor-Provisional: true`, `0` buffering PUTs, `SIGTERM` and `SIGKILL` of the dirty owner), `docker_stats`. |
| `resilience` | v2 batched | `brownout_chaos` (4 workers, `8%` `503` + `10%` drop-after-apply, until both faults fire) and `outage_blackout` (`4s` short `< LEASE_TTL_S` + long `>= LEASE_TTL_S + 6s` full hangs; reads stop when the lease expires and pods self-fence/restart); verifies exact replays & `doctl` integrity. |
| `stress` | v2 batched + v3 density (`MAX_ACTORS_PER_POD=16384`, `ACTOR_GROWTH_RESERVE_MIB=2`, `ACTOR_RESTORE_RESERVE_MIB=16`) | `stress_load` (70/30 R/W, `1,000 RPS`, `5,000` Zipf actors `s=1.15`, `512` workers, `20s`) + live 8s `pprof` + `docker_stats`. |
| `stress_warm_reads` | Same as `stress` | `stress_load` (**100% reads**, **`256` pre-warmed actors**, `1,000 RPS`, `512` workers, `20s`) + live 8s `pprof` + `docker_stats`. |
| `stress_write_behind` | Same as `stress` + `WRITE_BEHIND_WINDOWS='{"counter":"2s"}'` | `stress_load` (**100% writes**, `1,000 RPS`, `5,000` Zipf actors, `512` workers, `20s`) + live 8s `pprof` + `docker_stats`. |
| `stress_saturation` | Same as `stress` | `stress_load` (**unthrottled closed-loop**, `stress_rps=0`, 70/30 R/W, `5,000` Zipf actors, `512` workers) + live 8s `pprof` + `docker_stats`. |

Current `scripts/bench/config.json` modes set `PITR_WINDOW_DAYS=1` and `EVICTION_POLICY=static`. They do not set the removed alarm or v1 flags.

#### Layer 5 / Deep Dive — High-RPS `loadgen` Stress Setup & What `stress_warm_reads` Does

All four `stress*` modes are driven by the pooled Go HTTP load generator ([`scripts/bench/loadgen/main.go`](../../scripts/bench/loadgen/main.go)):
- Uses a pooled `http.Transport` (keep-alive enabled, `MaxIdleConnsPerHost >= 2 * concurrency`), an open-loop 1 ms pacer (or closed-loop when `stress_rps=0`), and `zipf`, `tiered` (80% hot / 15% warm / 5% cold), or `uniform` actor selection.
- Records separate read vs. write p50/p95/p99 latencies, `200`/`429`/transport error counts, and runs a background 8-second `pprof` capture (`:7001/debug/pprof/`) mid-run.
- After steady state completes, verifies sampled actors' final counter values and idempotent replays (`verify_ok = true`).

**How `stress_warm_reads` specifically is set up:**
1. **Pod environment:** v2/v3 flags enabled (`LEASE_BOUNDED_READS=1`, `OPEN_FRESH=1`, `JOURNAL_INLINE=1`, `ALARM_SHARDS=1`, `MAX_ACTORS_PER_POD=16384`, `ACTOR_GROWTH_RESERVE_MIB=2`, `ACTOR_RESTORE_RESERVE_MIB=16`; historical runs also passed removed `JOURNAL_ENABLED=1`), typically deployed with `--replicas 2 --pod-cpu-limit 2 --pod-mem-limit 4Gi --idle-close-s 60 --net-profile s3_same_region`.
2. **Pre-warm phase (`warmup_s = 6s`, `stress_hot_actors = 256`):** Sends one initial `increment` to each of the **256 actors** (`stress_warm_reads-st-0000` .. `0255`) so all 256 are claimed, opened on the pods, and cached in `cluster.Router`'s 30s route cache. *(By contrast, `stress` sets `stress_actors = 5000` and `stress_hot_actors = 0`, which only pre-warms 5% = 250 actors and forces cold claims/restores on the remaining 4,750 Zipf tail actors during measurement.)*
3. **Steady state (`duration_s = 20s`, `stress_rps = 1000`, `stress_read_ratio = 1.0`, `concurrency = 512`):** Dispatches 1,000 req/s of `POST /v1/actors/counter/{id}/get` across the 256 warm actors (Zipf `s=1.15`). With `LEASE_BOUNDED_READS=1` and warm routes, reads execute locally in SQLite with near-zero object-storage GETs (`0.072` GETs/read in our 2C/4G run).
4. **Post-run verification:** Diffs Prometheus metrics before/after, captures 8s CPU/heap/`alloc_space`/goroutine `pprof` profiles, and confirms sampled actors return the exact expected counter value (`1`, from the pre-warm increment).

### 5.2 Test Environment & Seeded Cloud Latency Profiles

- **Host:** Linux (`amd64`), Docker `29.10.1`, Go `1.27.5`, Node `v24.24.0`, `kind v0.33.0`.
- **Kubernetes:** `kind` clusters (`control-plane` + `2` or `3` worker nodes), `deploy/multi.yaml`, mutual peer TLS (`godo-peer`), `COUNTER_SCHEMA=1`, `LEASE_TTL_S=15`, `PPROF_ENABLED=1`, Prometheus metrics scraped from `:7001`.
- **Object Storage Infra:** In-cluster Miniflare R2 fixture (`scripts/r2`) fronting TLS with `fixture-ca`, wrapped by the deterministic seeded latency & fault proxy ([`scripts/r2/netem.mjs`](../../scripts/r2/netem.mjs)) exposing `/netem`, `/netem/blackout`, and `/netem/reset`.

#### Simulated Cloud Latency Profiles (`scripts/bench/config.json`)

| Profile | Description | GET p50 / p95 / max | PUT p50 / p95 / max | LIST p50 / p95 / max | Faults / Spikes |
| --- | --- | --- | --- | --- | --- |
| `local` | Zero added latency (in-cluster Miniflare loopback) | ~0 ms | ~0 ms | ~0 ms | None |
| `s3_express_one_zone` | AWS S3 Express One Zone (single-AZ co-located) | `3 / 7 / 30 ms` | `4 / 8 / 40 ms` | `8 / 18 / 80 ms` | None |
| `s3_same_region` | AWS S3 Standard same-region EC2/VPC Gateway | `25 / 45 / 250 ms` | `35 / 95 / 400 ms` | `55 / 140 / 600 ms` | None |
| `r2_typical` | Cloudflare R2 direct S3 API (small objects) | `85 / 240 / 900 ms` | `190 / 380 / 1,500 ms` | `120 / 320 / 1,200 ms` | `1%` tail spike (`+1,500 ms`) |
| `r2_degraded` | Congested / cross-region Cloudflare R2 | `150 / 500 / 2,000 ms` | `320 / 900 / 3,000 ms` | `220 / 700 / 2,500 ms` | `3%` `503` + `3%` spike (`+2,500 ms`) |

### 5.3 Suite 1 — Local Loopback (`kind` 3-Worker, `godo-bench-b91e5899d3c4`)

These are historical results from commit `00da22a`. [`scripts/bench/baseline.json`](../../scripts/bench/baseline.json) holds the current numbers.

#### Foreground Workloads

| Scenario | Mode | Ops | Req/s | p50 / p95 / p99 (ms) | PUT / op | GET / op | LIST / op | R2 $/M | S3 $/M | Azure $/M |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Warm serial mutations** (`GROUP_COMMIT_WINDOW_MS=0`) | Baseline (v1 PITR) | 40 | 34.85 | 27.81 / 35.02 / 38.18 | 4.050 | 0.075 | 0.225 | $19.26 | $21.40 | $27.82 |
| **Warm serial mutations** (`GROUP_COMMIT_WINDOW_MS=0`) | **Optimized (v2)** | 40 | **95.76** | **9.70 / 15.72 / 18.45** | **1.050** | 0.100 | **0.025** | **$4.87** | **$5.42** | **$7.04** |
| **Hot batched mutations** (`8w × 20`, `10ms` window) | Baseline (v1 PITR) | 160 | 196.03 | 39.68 / 47.89 / 48.82 | 0.512 | 0.019 | 0.037 | $2.48 | $2.75 | $3.58 |
| **Hot batched mutations** (`8w × 20`, `10ms` window) | **Optimized (v2)** | 160 | **359.62** | **21.43 / 24.66 / 34.94** | **0.131** | 0.025 | **0.000** | **$0.60** | **$0.67** | **$0.86** |
| **Warm clean reads** | Baseline (strong) | 40 | 273.41 | 3.25 / 5.60 / 10.68 | 0.000 | 1.075 | 0.000 | — | — | — |
| **Warm clean reads** | **Optimized (lease-bounded)** | 40 | **1,025.01** | **0.59 / 3.76 / 7.38** | 0.000 | **0.075** | 0.000 | — | — | — |
| **Write-behind** (`counter: 2s`) | **Write-Behind + v2** | 20 | — | **0.84 / 6.66 / 8.18** | **0.000** | 0.150 | 0.000 | **$0.05** | **$0.06** | **$0.07** |

- Warm serial single extra `put_absent:seal` over 40 mutations sealed **32 inline entries** into one `.seg` object (`avg_journal_seal_entries = 32.0`).
- Hot batched achieved **`avg_journal_group_size = 8.0`** (**−74.4%** PUTs/op, **−75.8%** R2 cost, **1.83×** throughput).
- Warm clean reads eliminated **all 40 `get:validate` GETs** (only 3 initial `get:route` lookups remained).

#### Cold Start, Idle Fleet & Runtime Footprint

| Metric | Baseline (v1) | Optimized (v2) | Change |
| --- | ---: | ---: | --- |
| Cold read on absent actor | `4` PUTs / `5` GETs (`81.71 ms`) | **`1` PUT** / `4` GETs (**`38.71 ms`**) | **−75% PUTs, −52.6% latency** |
| First write after cold read | `4` PUTs / `1` GET (`36.36 ms`) | **`2` PUTs** / `1` GET (**`26.53 ms`**) | **−50% PUTs, −27.0% latency** |
| Idle fleet `walk:alarm` LISTs (`15s`, 3 pods) | `50` (`3.33/s`) | **`3`** (`0.20/s`) | **−94.0%** |
| Idle fleet total LISTs/s (`15s`, 3 pods) | `4.533/s` (`68`) | **`1.400/s`** (`21`) | **−69.1%** |
| Idle fleet `get:alarm` GETs | `3` | **`0`** | **−100%** |
| Idle fleet `put_match:lease` PUTs | `18` (`1.2/s`) | `18` (`1.2/s`) | Unchanged (expected TTL/6) |
| Total `go_goroutines` (3 pods) | `212` | **`121`** | **−42.9%** (`ALARM_SHARDS=1`) |
| Total `process_open_fds` (3 pods) | `67` | **`49`** | **−26.9%** |
| Max abs `godo_clock_skew_seconds` | `0.834s` | `0.640s` | Within `1s` PITR bound |

#### Local Correctness Proofs (`.seg` Restore, PITR & Write-Behind)

| Proof | Result | Detail |
| --- | --- | --- |
| 100-mutation reopen after idle close (`IDLE_DB_CLOSE_DELAY_S=5`) | **PASS** | `4.98 ms`, `puts = 0`, `gets = 1` (`get:route`). This run woke the actor before its eviction, so it measured a local reopen, not a cold restore. |
| Idempotent replay (`rst-10`) post-restore | **PASS** | Exact recorded value `10` |
| `doctl export counter o-restore -o latest.sqlite` | **PASS** | `value = 100`, `PRAGMA integrity_check = ok` |
| `doctl export counter o-restore --at-txid 50 -o txid50.sqlite` | **PASS** | `value = 50`, `PRAGMA integrity_check = ok` |
| `doctl export counter o-restore --at-time <mid_time> -o time50.sqlite` | **PASS** | `value = 50`, `PRAGMA integrity_check = ok` (conservative `r2ClockError = 1s` boundary enforced) |
| Write-behind provisional replies | **PASS** | `20/20` `X-Actor-Provisional: true`, `0` PUTs during buffering |
| Write-behind graceful `SIGTERM` drain (`kubectl rollout restart`) | **PASS** | `11/11` writes survived. The rollout stopped the old pods well after the `2s` window, so this run did not prove that the drain publishes buffered writes. |
| Write-behind forced pod deletion (`--grace-period=0 --force`) | **PASS** | `7/7` recovered cleanly with zero corruption. This run did not check that the deleted pod owned the actor, so it did not prove crash recovery. |

### 5.4 Suite 2 — Realistic Cloud Latency (`s3_same_region` & `r2_typical`)

| Network Profile | Scenario | Mode | Ops | Req/s | p50 / p95 / p99 (ms) | PUT / op | GET / op | LIST / op | R2 $/M | S3 $/M |
| --- | --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| `s3_same_region` *(avg GET `25.9 ms`, PUT `42.3 ms`, LIST `73.8 ms`)* | Warm serial mutations | Baseline (v1) | 25 | 5.71 | 165.35 / 254.37 / 274.72 | 4.200 | 0.120 | 0.520 | $21.28 | $23.65 |
| `s3_same_region` | Warm serial mutations | **Optimized (v2)** | 25 | **16.46** | **51.92 / 134.85 / 163.46** | **1.120** | 0.120 | **0.160** | **$5.80** | **$6.45** |
| `s3_same_region` | Warm clean reads | Baseline (strong) | 25 | 27.81 | 33.53 / 61.50 / 95.83 | 0.080 | 1.120 | 0.320 | — | — |
| `s3_same_region` | Warm clean reads | **Optimized (lease-bounded)** | 25 | **261.29** | **0.88 / 28.00 / 29.66** | **0.000** | **0.120** | **0.000** | — | — |
| `s3_same_region` | Write-behind (`counter: 2s`) | **Write-Behind + v2** | 20 | — | **1.05 / 17.27 / 23.63** | **0.000** | 0.150 | **0.000** | **$0.05** | **$0.06** |
| `r2_typical` *(avg GET `113–205 ms`, PUT `190–229 ms`, LIST `86–142 ms`)* | Warm serial mutations | Baseline (v1) | 15 | 1.05 | 816.13 / 2,533.37 / 2,533.37 | 5.133 | 0.533 | 4.200 | $42.19 | $46.88 |
| `r2_typical` | Warm serial mutations | **Optimized (v2)** | 15 | **3.87** | **194.76 / 583.85 / 583.85** | **1.267** | **0.200** | **0.333** | **$7.27** | **$8.08** |
| `r2_typical` | Warm clean reads | Baseline (strong) | 15 | 3.73 | 142.20 / 1,855.54 / 1,855.54 | 0.333 | 1.200 | 1.400 | — | — |
| `r2_typical` | Warm clean reads | **Optimized (lease-bounded)** | 15 | **63.69** | **1.00 / 106.11 / 106.11** | **0.067** | **0.200** | **0.067** | — | — |

Real cloud RTT amplifies every eliminated round trip: under `r2_typical`, v2 drops warm mutation p50 by **−76.1%** (`3.69×` throughput, **−82.8% cost**) and clean read p50 by **−99.3%** (`17.1×` throughput).

### 5.5 Suite 3 — Brownout Chaos & Complete Blackout Resilience (`r2_typical`)

| Scenario | Cluster | Injected Faults | Result | Verification |
| --- | --- | --- | --- | --- |
| `brownout_chaos` (`24` ops, `4` workers) | `godo-bench-b2a6329c1d0f` | `r2_typical` + `8%` `503` (`1` hit) + `5%` drop-after-apply (`1` hit) | **PASS** | `24/24` unique commits, `24/24` exact idempotent replays, `final_counter = 24`, `doctl export` `PRAGMA integrity_check = ok` |
| `outage_blackout` (`4s` short `< LEASE_TTL_S` + `18s` long `> LEASE_TTL_S`) | `godo-bench-b2a6329c1d0f` | `44` hung requests in short blackout (`5` client errs); `90` hung requests in extended blackout (`3` client errs, self-fence/restart) | **PASS** | `18/18` unique commits, `18/18` exact replays across both blackouts and pod restart, `final_counter = 18`, `doctl export` `PRAGMA integrity_check = ok` |
| `write_behind` (`s3_same_region`) | `godo-bench-25c7d98bc8ad` | `s3_same_region` + `SIGTERM` rollout + abrupt `SIGKILL` | **PASS** | `20/20` provisional, `0` buffering PUTs, `11/11` `SIGTERM` drain persisted, `7/7` `SIGKILL` recovery |

### 5.6 Suite 4 — 2-Pod (`2 CPU / 4 GiB`), 1,000 RPS Stress Progression & `pprof`

Driven by [`scripts/bench/loadgen/main.go`](../../scripts/bench/loadgen/main.go) (20s steady state, `s3_same_region` latency, `REPLICAS=2`, `target = 1,000 RPS`):

#### Iteration Progression (`v1 → v2 → v3`)

| Iteration | Mode | Dist / Actors / Workers | Achieved RPS | `200` OK | `429` Rate | p50 / p95 / p99 (ms) | `get:route` | `put_match:release` | GETs/read | R2 $/M |
| --- | --- | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| **v1** | `stress` (70/30 R/W) | uniform / `128` / `128` | 41.59 | 832 | 92.6% | 178.1 / 646.7 / 843.2 | 23,124 | 353 | — | $16.65 |
| **v1** | `stress_write_behind` (100% W) | uniform / `128` / `128` | 34.90 | 698 | 93.2% | 193.0 / 687.9 / 948.0 | 21,567 | 339 | — | $20.06 |
| **v2** *(TTL 30s, growth 2 MiB)* | `stress` (70/30 R/W) | zipf / `1,000` / `128` | 217.53 | 4,351 | 57.4% | 152.2 / 669.1 / 1,611.9 | 14,484 | 435 | 5.22 | $3.01 |
| **v2** *(TTL 30s, growth 2 MiB)* | `stress_warm_reads` (100% R) | zipf / `1,000` / `128` | 140.68 | 2,814 | 71.6% | 116.6 / 720.7 / 2,757.8 | 18,423 | 540 | 7.19 | $4.41 |
| **v2** *(TTL 30s, growth 2 MiB)* | `stress_write_behind` (100% W) | zipf / `1,000` / `128` | 74.19 | 1,484 | 75.7% | 153.7 / 1,149.0 / 3,767.9 | 12,801 | 446 | — | $8.64 |
| **v3** *(2C/4G, restore 16 MiB, idle 60s)* | **`stress_warm_reads` (100% R)** | **zipf / `256` warm / `512`** | **999.45** | **19,989** | **0.00%** | **10.6 / 11.4 / 47.8** | **~0** | **0** | **0.072** | **$0.25** |
| **v3** *(2C/4G, restore 16 MiB, idle 60s)* | **`stress` (70/30 R/W)** | **zipf / `5,000` (`1,106` hit) / `512`** | **269.40** | **5,389** | **6.08%** | 1,443.3 / 4,397.3 / 5,654.6 | **3,004** | **0** | 1.43 | **$3.61** |

- Separate read vs write percentiles in v3 `stress`: Read `1,129.32 / 3,909.08 / 5,286.80 ms`; Write `1,779.36 / 5,357.33 / 6,503.34 ms`; `avg_journal_group_size = 1.54`; `store_puts_per_write = 2.45` (cold claims + first writes); `0` transport errors; `16/16` exact idempotent replays passed.
- **Note on v3 `stress_write_behind`:** Rolling directly from `1,106` open actors in `stress` into `5,000` Zipf actors in `stress_write_behind` caused post-run check `stress_write_behind-st-0001` to return HTTP `429`, demonstrating why static bounds need the pressure-aware eviction in [adaptive-eviction.md](../rfcs/adaptive-eviction.md).

#### Live Go `pprof` Profiles (8-Second Sample on One `2 CPU / 4 GiB` Pod)

| Profile | `stress_warm_reads` (`999.45 RPS`, `256` actors) | `stress` 70/30 R/W (`269.40 RPS`, `1,106` hit) |
| --- | --- | --- |
| **CPU** | `1.46s / 8s` (`~9%` of 2 CPU): `Syscall6` `19.2%`, `cgocall` `15.1%`, `futex` `4.1%` | `2.01s / 8s` (`~12.5%` of 2 CPU): `cgocall` `34.8%`, `Syscall6` `10.5%`, GC/stack unwind `10.9%` |
| **Heap `inuse_space`** | **`8.14 MB`** (`mallocgc` `18.9%`, `zstd` `23.2%`, gRPC pool `13.0%`, `sql.OpenDB` `6.3%`) | **`18.28 MB`** (`bufio` `17.0%`, `mallocgc` `14.0%`, `enqueue` `11.3%`, `growSlice` `8.5%`) |
| **Heap `alloc_space` (8s)** | **`332.12 MB` (`41.5 MB/s`)**: **`regexp` `~110 MB` (`33.2%`)**, `ltx.NewEncoder` `18.4 MB` (`5.5%`) | **`576.93 MB` (`72.1 MB/s`)**: **`regexp` `~235.7 MB` (`~40.8%`)**, **`ltx.NewEncoder` `93.5 MB` (`16.2%`)** |
| **Goroutines & FDs (2 pods)** | `586` goroutines, `1,501` FDs | `2,651` goroutines (`372` `sql.DB.connectionOpener` = `20.2%` of 1 pod), `5,957` FDs |

#### Empirical Per-Actor Resource Model (`2 CPU / 4 GiB` Pod)

| State | Go Heap / Actor | Goroutines / Actor | Open FDs / Actor | Store Ops on Demotion | Resume Latency |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Hot (SQLite open)** | `~16–32 KB` (+ `~128 KB` page cache) | `~2` | **`~5.4`** | `0` | `<1 ms` |
| **Warm Dormant (DB closed, owner kept)** | `~2 KB` | `0` | **`0`** | **`0` PUTs** | `2–5 ms` (local reopen) |
| **Cold Evicted (released)** | `0` | `0` | `0` | `1` `PublishAndRelease` | `25–200 ms` (claim + restore) |

### 5.7 Suite 5 — Functional, Integration & Zero-Downtime Rolling Verification

| Suite | Command | Result | Highlights |
| --- | --- | --- | --- |
| Static checks, `-race` tests, build | `CGO_ENABLED=1 ./scripts/verify.sh` | **PASS** | `gofmt`, `go mod tidy`, `proto`, `vet`, `staticcheck`, `revive`, `-race`, `60.1%` coverage (`durable` `77.4%`, `actor` `65.2%`) |
| S3Mock integration | `./scripts/test-integration.sh` | **PASS** (`5.42s`) | `TestS3DurableIntegration/legacy` & `/pitr` vs `adobe/s3mock:5.2.3` |
| Signed Miniflare R2 | `./scripts/test-r2.sh` | **PASS** (`12s`) | `cmd/godo` & `durable` `TestSignedR2` (TXID 4, export, GC) |
| `kind` single-replica | `./scripts/test-kind.sh single` | **PASS** (`2m52s`) | 10,000 unique acks & replays, `SIGKILL` CAS recovery, 96 cold actors |
| `kind` multi-replica | `./scripts/test-kind.sh multi` | **PASS** (`7m18s`) | Concurrent claims, warm transfers, stale epoch rejection, drain handoff, remote alarms, 71 unique acks & replays |
| `kind` rolling upgrade & rollback | `./scripts/test-kind.sh rolling` | **PASS** (`4m57s`) | `ffa7edc9` → v2 (`95.03s`, 369 ops, **0** failures) and v2 → `ffa7edc9` (`98.12s`, 508 ops, **0** failures) |

### 5.8 Reproducing These Benchmarks

All suites are driven by [`scripts/run-validation.sh`](../../scripts/run-validation.sh) and parameterized via [`scripts/bench/config.json`](../../scripts/bench/config.json):

```sh
# Offline fast loop (~1 min: lint + -short -race with 5 DST seeds)
./scripts/run-validation.sh --suite fast

# Pre-PR integration loop (lint, unit, node, starter, integration, r2)
./scripts/run-validation.sh --suite quick

# Full local loopback benchmark against scripts/bench/baseline.json
./scripts/run-validation.sh --suite bench --fail-on-regression

# Realistic AWS S3 same-region or Cloudflare R2 + blackout chaos
./scripts/run-validation.sh --suite bench --net-profile s3_same_region --net-seed 42
./scripts/run-validation.sh --suite bench --net-profile r2_typical --modes optimized,resilience

# 2-pod (2 CPU / 4 GiB) 1,000 RPS stress & live pprof capture
./scripts/run-validation.sh --suite bench --replicas 2 --pod-cpu-limit 2 --pod-mem-limit 4Gi \
  --idle-close-s 60 --net-profile s3_same_region --modes stress_warm_reads,stress
```

---

## 6. Post-v3 Follow-Ups (Completed)

The bottlenecks surfaced by the v3 `pprof` profiles and stress runs above have
since been implemented on `main`:

1. **Hot-path allocation reductions:** Eliminated repeated `regexp` compilation
   and pooled LTX encoder buffers (`internal/ltxlog/`).
2. **Pluggable dimension-routed eviction (`internal/eviction/`):** Implemented
   two-tier `Hot -> WarmDormant -> Evicted` lifecycle, dimension-routed pressure
   controller, Stage-1/Stage-2 restore reservations, and write-behind
   early-flush. At the time, 8 pluggable policies were implemented; since
   v0.1.0 only `adaptive` (called `cost_wtinylfu` during the evaluation) and
   `static` remain. See
   [eviction-policies-comparison.md](../rfcs/eviction-policies-comparison.md).
3. **Code-review hardening & repository ergonomics:** Centralized runtime
   configuration into scoped subsystem structs (`internal/config/runtime.go`),
   moved the bundled server to `examples/cmd/godo`, deduplicated `s3api`, added
   the `~1 min` `--suite fast` loop, and added the high-concurrency
   multi-replica `failover` harness.
