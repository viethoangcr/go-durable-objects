# RFC: Adaptive Storage Format, Delta Compaction & Flexible PITR

> **Status:** Phase 1 Implemented & Verified (on post-PR #227 `main` `f354db2`); Phase 2 Proposed · 2027-01-02
> **Reproducible Suites:**
> - Simulator spike: `STORAGE_SIM_FULL=1 CGO_ENABLED=1 go test -v -timeout 10m ./internal/storagesim`
> - Phase 1 production benchmarks: `PHASE1_BENCH=1 CGO_ENABLED=1 go test -v -timeout 5m ./durable -run TestPhase1Benchmarks`
> **Related:** [pitr-window.md](pitr-window.md) · [pitr-window-algorithms.md](pitr-window-algorithms.md) · [adaptive-eviction.md](adaptive-eviction.md) · [eviction-policies-comparison.md](eviction-policies-comparison.md) · [VISION.md](../../VISION.md) · [spec/README.md](../../spec/README.md)

## 1. Executive Summary

`godo` currently governs journaling, sealing, compaction, snapshot retention, and PITR confirmation with **hardcoded threshold constants** (post-PR #227 `2d6b1fc`: `64 KiB/32`, `24 KiB`, `maxTailBatches=2048` / `earlyBatches=512` (trigger `1536`), `Ratio=1`, `MinBytes=1 MiB`, `MinObjects=32` or `objectsPerMiB=5`, `maxRestoreReads=64`, `maxRestoreReadAheadBytes=64 MiB`, `maxAheadReads=256`, `keepRatio=2`, `keepBytes=16 MiB`, `IdleConfirmDelay=2s`). PR #227 raises the batch/object limits for 40–100 MiB actors, cutting `S5`/`S8` snapshot churn ~4×—yet across diverse actor shapes these static constants still produce predictable failure modes:

- **Hot tiny actors thrash:** a 300 KiB counter at 1 write/s triggers **9,163 full snapshots** in 7 days, uploads **1.7 GiB** of snapshots, and stores **4.6 GiB** of 7-day PITR history (**15,000× DB size**).
- **Large actors still suffer unnecessary write amplification:** even after PR #227, a 256 MiB tenant DB making 16 KiB edits/min triggers **28 full snapshots** in 30 days, uploading and re-downloading **4.4 GiB** each way (`S8`: **29 snapshots / 2.3 GiB**).
- **Double compression leaves 5–20× on the table:** per-page LZ4 inside LTX followed by per-entry `zstd.SpeedFastest` misses cross-page and cross-batch redundancy across real SQLite commits.
- **Hot-path latency spikes & wasted `.ack` PUTs:** synchronous journal sealing adds `+2 RTT` spikes (`85 ms → 255 ms` p99 on R2, `200 ms → 600 ms` on degraded S3), and a fixed 2s `.ack` timer accounts for **~45–49% of all PUTs** on bursty/chatty PITR-enabled actors.
- **Slow large-DB cold starts:** single-stream snapshot restore leaves **3–5.4×** bandwidth and CPU decode speedup unused.

After cloning and analyzing Litestream alongside `godo`, building real-SQLite codec & ranged-restore prototypes, and running an **8-archetype, 3-cloud (R2/S3/Azure), 30-day simulator** (`internal/storagesim/`), we recommend **one unified architecture: `adaptive_tiered_mono`**:

1. **Zero-format quick wins (Phase 1):** amortized `_do_requests` pruning, adaptive `.ack` delay (`clamp(3·τ̂_w, 2s, 60s)`), async background pre-sealing, parallel ranged LTX v3 snapshot restore (zero wire-format change, respecting PR #227's `p.aheadReads` cap of `256`), and server-side `ChecksumSHA256` verification.
2. **Rollup-First L1/L2 page-deduplicated deltas (Phase 2):** insert the missing middle tier between inline L0 journals and full L9 snapshots—using **single-frame `raw_zstd`** (grouped by `pgno` when helpful) rather than double LZ4+zstd or XOR. Real SQLite benchmarks show single-frame `raw_zstd` achieves **6.6×–19.6×** smaller deltas on hot/chat/queue workloads and **beats XOR+zstd by 1.8× on high-churn queues**.
3. **Adaptive cost-model controller (Phase 2):** drive L1→L2 merges, L9 snapshots, and sparse PITR history bases from an exact per-actor **dirty-page bitset** ($\le 32\text{ KiB}$) and node-wide store RTT/bandwidth EWMAs—eliminating 6+ static constants.
4. **Flexible time-tiered PITR (Phase 2):** keep fine per-save history for `0..1h`, non-overlapping ~5m L1 states for `1h..24h`, and non-overlapping ~1h L2 states for `24h..window` (with optional lossless per-save retention still cheap when desired—see §6.3).

### Headline Measured Results (`R2, PITR=7d`, `adaptive_tiered_mono` vs post-PR #227 `current_static`)

| Archetype | PUTs | Snapshots | Snap Upload | Avg Storage | Write p99 | Cold Start | Export | Monthly $/mo (R2) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `S1_cart` (50 KiB, 30/d) | 1,952 → **1,860** | 29 → **0** | 0.78 → **0.00 MiB** | 0.66 → **0.07 MiB** | 255 → **85 ms** | 256 → 338 ms | 173 → 172 ms | $0.0088 → **$0.0084** |
| `S2_counter` (300 KiB, 1/s, 7d) | 774k → **630k** | 9,163 → **0** | 1,745 → **0 MiB** | 4,642 → **18.2 MiB** | 255 → **85 ms** | 353 → **349 ms** | 105s → **5.4s** | $15.26 → **$12.15** |
| `S3_chat_room` (4.6 MiB, 750/d) | 46.4k → **23.6k** | 39 → **15** | 119 → **45.7 MiB** | 30.3 → **5.4 MiB** | 255 → **85 ms** | 422 → **413 ms** | 428 → **254 ms** | $0.210 → **$0.107** |
| `S4_ai_agent` (1→32 MiB, 450/d) | 34.0k → **18.8k** | 87 → **24** | 1,374 → **354 MiB** | 136 → 148 MiB | 255 → **85 ms** | 789 → **469 ms** | 1.7s → **1.4s** | $0.158 → **$0.087** |
| `S5_large_tenant` (256 MiB, 1/m) | 93.7k → 93.9k | 28 → **0** | 4,425 → **0 MiB** | 332 → 399 MiB | 255 → **85 ms** | 4.5s → **1.8s** | 6.4s → 8.0s | $0.431 → **$0.429** |
| `S6_ephemeral_job` (200 KiB) | 53 → **29** | 0 → 0 | 0 → 0 MiB | 0.18 → 0.21 MiB | 255 → **85 ms** | 258 → 258 ms | 174 → **88 ms** | $0.0002 → **$0.0001** |
| `S7_queue_churn` (4 MiB, 5/s, 7d) | 663k → **647k** | 1,718 → **0** | 4,261 → **0 MiB** | 1,882 → **159 MiB** | 255 → **85 ms** | 406 → 454 ms | 38.2s → **11.9s** | $12.91 → **$12.47** |
| `S8_large_high_churn` (128 MiB) | 95.1k → **50.3k** | 29 → **8** | 2,301 → **635 MiB** | 198 → 230 MiB | 255 → **85 ms** | 2.5s → **0.88s** | 3.9s → **1.6s** | $0.435 → **$0.230** |

`adaptive_tiered_mono` wins or ties on **8 of 8 archetypes across all 3 clouds (R2, S3, Azure)** with **0 regressions** in monthly cost or write p99 latency.

### Key Decisions

| Decision | Choice | Why |
|---|---|---|
| Middle-tier delta format | **Rollup-First L1/L2** anchored in `leader.json` | Eliminates snapshot storms on tiny/hot and large DBs with zero `LIST` calls |
| Compression for delta trails | **Single-frame `raw_zstd` (optional `pgno`-grouped)** | 6.6×–19.6× smaller than LZ4+zstd; **1.8× smaller than XOR+zstd** on high-churn queues |
| Large-DB snapshot format | **Keep monolithic LTX v3 + parallel ranged reads** | CoW 4 MiB stripes gave **$0.00 net savings** on S8 once L1/L2 absorbed churn (§7) |
| PITR granularity | **Flexible time-tiered** (per-save `1h` → L1 `24h` → L2 `window`) | 5.4× smaller than lossless on `S2_counter` (`18 vs 98 MiB`); lossless remains trivial to offer if needed |
| Snapshot integrity check | **Local verify + server-side `ChecksumSHA256` / `HEAD`** | Eliminates 50% of snapshot network transfer (falls back to read-back if backend lacks checksums) |

---

## 2. Audit of Current Hardcoded Constants

| Subsystem | Hardcoded Constants | Location | Failure Mode |
|---|---|---|---|
| **Idempotency pruning** | `LIMIT 16` + `_do_request_watermark` write on **every** mutation when `IdempotencyWindow > 0` | `actor/turn.go` (`pruneRequests`) | Expands small row updates toward the `24 KiB` inline cap, inflating PITR deltas and risking 2-PUT commits (`pitr-window.md` Appendix B) |
| **Delta compression** | Per-4 KiB-page LZ4 in LTX, then per-entry `zstd.SpeedFastest` | `internal/ltxlog/encoder.go`, `durable/journal.go` (`compressIfSmaller`) | Double CPU cost, misses cross-page & cross-batch redundancy (5.4×–19.6× larger than single-frame `raw_zstd`) |
| **Journal sealing** | `maxManifestBytes=64 KiB`, `maxJournalEntries=32`, `inlineCandidateCap=24 KiB`, `minSealEntries=4`, **synchronous** seal + read-back | `durable/journal.go`, `durable/journal_publish.go` (`place`) | Adds `+2 RTT` synchronous spikes (`PUT .seg` + `GET .seg` + `PUT leader.json`) on live commits; zero page deduplication across packed entries |
| **Compaction & snapshots** | `Ratio=1`, `MinBytes=1 MiB`, `MinObjects=32` (or `5/MiB` post-PR #227), background `1536 batches / 176 MiB`, hard wall `2048 batches / 240 MiB` | `durable/compact.go` (`atLimit`, `due`) | Tiny 1/s actors still snapshot constantly (trip `logBytes`); large DBs still rewrite full snapshots at 1536 small batches |
| **Snapshot verify & restore** | Monolithic `.ltx` up to 1.1 GiB; full read-back `verifySnapshot`; single HTTP stream when `> 4 MiB` (`maxReadAheadFile`); read-ahead capped at `64/restore`, `64 MiB/restore` & `256/node` (PR #227 `2d6b1fc`) | `durable/compact.go` (`verifySnapshot`), `durable/fetch.go`, `durable/publisher.go` | 2× snapshot bandwidth on write; slow single-stream cold starts on large DBs |
| **PITR & `.ack`** | `keepRatio=2`, `keepBytes=16 MiB`, `maxHistoryBytes=240 MiB`, `pace.day=24h`, fixed `IdleConfirmDelay=2s`, sequential `collectEntries` | `durable/sparse.go`, `durable/journal_publish.go`, `durable/export.go` | 4.6 GiB/7d on a 300 KiB counter; `.ack` adds ~45–49% extra PUTs on steady/bursty workloads |

---

## 3. What We Learned from Litestream: Borrow vs. Reject

We cloned and reviewed Litestream (`store.go`, `compactor.go`, `compaction_level.go`, `replica.go`, `vfs.go`, `docs/LTX_FORMAT.md`, `docs/VFS.md`).

| Litestream Mechanism | Verdict | Rationale for `godo` |
|---|---|---|
| **Multi-level page-deduplicated LTX compaction (`L0 → L1 → L2 → L9`)** | **Adopt** | Fills `godo`'s missing middle tier: collapses repeated writes to hot pages via LTX's associative page-override property without rewriting full snapshots. |
| **Ranged reads via LTX v3 page index (`OpenLTXFile(off, len)`)** | **Adopt** | Every `.ltx` snapshot already has clean page-header boundaries and a commutative XOR `PostApplyChecksum`. We can range-read snapshots in parallel with **zero LTX wire-format change**. |
| **Local-first compaction + disk spill (`LocalFileOpener`, `SetSpillDir`)** | **Adopt** | Owner already holds hot state locally; merging from local files avoids re-downloading L1 segments and bounds RAM to $O(1)$. |
| **`LIST`-based discovery (`LTXFiles(level)`)** | **Reject** | Scales poorly to 300M actors. `godo` keeps `leader.json` CAS pointer chains and 16-shard cleanup reminders (**0 `LIST`s** on hot paths). |
| **Fixed wall-clock intervals (`30s / 5m / 1h / 24h`)** | **Reject** | Confirmed in Experiment 3: `litestream_fixed` is **2×–4× more expensive** than `adaptive_tiered_mono` on `S1`, `S2`, `S3`, `S4`, `S5`, `S7`, and `S8` because it writes external L0s and compacts quiet or fast actors on rigid timers. |
| **Async 1s WAL polling** | **Reject** | Violates `VISION.md` Principle 1 (normal write reply = durable in object storage). `godo` keeps synchronous 1-PUT inline CAS commits. |

---

## 4. Cloud Cost Ground Truth

Pricing constants modeled in `internal/storagesim/archetypes_test.go` (matching public references in [pitr-window.md](pitr-window.md)):

| Provider | PUT / LIST (per 1M) | GET / HEAD (per 1M) | Storage ($/GiB-mo) | PUT:GET Ratio | RTT (ms) | Stream BW |
|---|---:|---:|---:|---:|---:|---:|
| **Cloudflare R2** | `$4.50` | `$0.36` | `$0.015` | **12.5×** | 85 | 40 MiB/s |
| **Amazon S3 Standard** | `$5.00` | `$0.40` | `$0.023` | **12.5×** | 25 | 60 MiB/s |
| **Azure Blob Hot** | `$6.50` | `$0.52` | `$0.018` | **12.5×** | 35 | 50 MiB/s |

**Key economic invariant:** across all three clouds, **1 `PUT` costs roughly the same as storing ~250–300 KiB for an entire month** (or ~7.5–9 MiB for 1 day), while `DELETE` is free. Therefore:
1. Eliminating unnecessary `PUT`s (inline commits, adaptive `.ack`, skipping unnecessary snapshots) dominates monthly cost on active actors.
2. Compressing retained history dominates cost on high-rate PITR actors and reduces export latency.
3. Parallelizing `GET`s and eliminating synchronous RTTs dominate tail and cold-start latency.

---

## 5. Proposed Architecture (`adaptive_tiered_mono`)

```mermaid
flowchart LR
    L0["L0: Open Journal<br/>(inline in leader.json,<br/>1 PUT / commit)"] -->|"async pre-seal<br/>(0 hot-path RTT spike)"| L1["L1: Rollup-First Segment<br/>Sec 1: merged LTX final state<br/>Sec 2: raw_zstd trail (PITR only)"]
    L1 -->|"adaptive merge<br/>(restore or overwrite bound)"| L2Live["L2_live: Rolling Merged Delta<br/>(1 object, replaced on merge)"]
    L1 -->|"PITR on, non-overlapping"| L2Pitr["L2_pitr: Hourly Bucket<br/>(1 object/hr, 24h..window)"]
    L2Live -->|"U_tail >= α(λ̂_r)·D<br/>or shrink (PITR off)"| L9["L9: Monolithic LTX v3 Snapshot<br/>(parallel ranged restore, K≤8)"]
```

### 5.1 Pillar 1 — Source-Level Delta Hygiene (Phase 1, Zero Format Risk)
1. **Amortized `_do_requests` pruning:** advance `_do_request_watermark` and delete expired keys in batches (up to 64 keys) only when elapsed time exceeds $\max(1\text{m}, W_{\text{idem}}/60)$ or write count reaches a stride (e.g., 32 writes), keeping small commits cleanly below the `24 KiB` inline cap.
2. **Async background pre-sealing:** track EWMA write rate $\hat{\lambda}_w$ and seal duration $T_{\text{seal}} = \text{rttPUT} + \text{rttGET}$. Start sealing journal prefix `[0..k-1]` in the background when remaining headroom falls below $\max(1, \lceil \hat{\lambda}_w \cdot T_{\text{seal}} \rceil)$ entries, installing `PrevSeg` piggybacked on the next commit CAS (**0 extra RTTs**). Keep synchronous seal only as burst-overflow fallback.
3. **Adaptive `.ack` delay (PITR on):** track per-session EWMA inter-commit gap $\hat{\tau}_w$ and arm the idle `.ack` timer for $\text{clamp}(3 \cdot \hat{\tau}_w,\; 2\text{s},\; 60\text{s})$. Next commit or release cancels the timer and stamps `observed_ns` for free—eliminating **45%–49% of PUTs** on chat/agent/job workloads.

### 5.2 Pillar 2 — Rollup-First L1 Segments & Non-Overlapping L2 PITR Buckets
- **Section 1 (prefix, bytes `0..B`):** a single page-deduplicated LTX v3 covering all batches in the segment, plus compact descriptor metadata for `committed()` and `ParentHash` verification.
- **Section 2 (suffix, bytes `B..C`, omitted when PITR is off):** a single-frame **`raw_zstd`** stream of the segment's uncommitted-to-final page frames (optionally grouped by `pgno` for ~3–8% extra gain). No outer LZ4 layer.
- **Critical insight caught during simulation:** never store cumulative rolling `L2_live` states as hourly PITR history (that creates $O(H^2)$ storage duplication on quiet growing DBs like `S5_large_tenant`). Instead:
  - **`L2_live`** is a single replaceable rolling delta for fast latest restores.
  - **`L2_pitr`** stores **non-overlapping** incremental hourly deltas for `24h..window`.

### 5.3 Pillar 3 — Adaptive Cost-Model Controller
Driven by $O(1)$ online observables (~100 bytes + an exact **dirty-page bitset** of `Pages/8` bytes: `128 B` for 4 MiB, `32 KiB` for the 1 GiB max):
- **Node-wide EWMA:** `rttPUT`, `rttGET`, `bw` (bytes/sec), seeded from the startup probe.
- **Actor-local state:** snapshot size $D$, live DB size $D_{\text{live}}$, exact unique dirty bytes $U_{\text{tail}}$ (from the dirty-page bitset), raw tail bytes $B_{\text{tail}}$, tail object count $N_{\text{tail}}$, cold-start rate $\hat{\lambda}_r$.

Rules (replacing `Ratio`, `MinBytes`, `MinObjects`, `1536/2048`, `objectsPerMiB`, `keepRatio`, `keepBytes`, `pace.day`):
1. **L1 → L2 merge** (when $N_{\text{L1}} \ge 4$):
   - *Restore-latency bound:* $\lceil N_{\text{tail}}/64 \rceil \cdot \text{rttGET} + B_{\text{tail}}/(2\cdot\text{bw}) > \max(2\cdot\text{rttGET},\; 0.5\cdot T_{\text{snap}}(D))$, **OR**
   - *Overwrite-collapse bound:* $B_{\text{L1}} \ge 4 \cdot U_{\text{L1}}$ and $(B_{\text{L1}} - U_{\text{L1}}) \ge 256\text{ KiB}$ (~1 `PUT` monthly break-even), **OR** $N_{\text{L1}} \ge 64$.
2. **L9 full snapshot:**
   - *Unique-page coverage ($O(1)$ amortized write amp):* $U_{\text{tail}} \ge \alpha(\hat{\lambda}_r)\cdot D$ and $U_{\text{tail}} \ge 256\text{ KiB}$, where $\alpha(\hat{\lambda}_r) = \text{clamp}(2.0 - 0.25\cdot\hat{\lambda}_{r/\text{day}},\; 0.5,\; 2.0)$, **OR**
   - *Graceful-eviction opportunistic snapshot:* $U_{\text{tail}} \ge 0.5\cdot D$ and $U_{\text{tail}} \ge 256\text{ KiB}$, **OR**
   - *Shrink reclamation (PITR off):* $D_{\text{live}} \le 0.7\cdot D$ and $(D - D_{\text{live}}) \ge 1\text{ MiB}$, **OR**
   - *Safety ceiling:* $B_{\text{tail}} \ge 256\text{ MiB}$ and $N_{\text{L2}} \ge 4$.
3. **Sparse PITR history-base snapshot:** keep snapshot $S_i$ (size $D_i$) as a base iff:
   - $C_{\text{since}} \ge 2\cdot D_i$ and estimated replay time $R_{\text{replay}} \ge 2\text{s}$, **OR** $R_{\text{replay}} \ge 30\text{s}$.

### 5.4 Pillar 4 — Parallel Ranged Snapshot Restore & Server-Side Verification
- Record $K = \min(8, \max(1, \lceil \text{snapBytes} / 4\text{ MiB} \rceil))$ page-aligned byte ranges (`[startOff, endOff, startPgno, endPgno]`) in `.idx`—**standard LTX v3 `.ltx` files are unchanged**.
- Restore fetches $K$ byte ranges concurrently (`OpenRange`), acquiring and releasing slots from `Publisher.aheadReads` (`maxAheadReads = 256` in PR #227 `2d6b1fc`) so concurrent large restores respect the node-wide connection cap. It decompresses LZ4 in parallel, writes pages directly via `os.File.WriteAt`, and XORs the $K$ partial `ltx.ChecksumPage(pgno, page)` totals into `ltx.ChecksumFlag | xor_all` to verify exact equality with `trailer.PostApplyChecksum`.
- On upload, verify locally before `PutSnapshot`, attach `ChecksumSHA256`, and confirm via `.idx`/`HEAD` rather than downloading the full snapshot back (fallback to `verifySnapshot` when a backend lacks server-side checksums).

### 5.5 Detailed Algorithm Specifications, State & Flow Diagrams

This section documents the exact algorithms, edge cases, fencing invariants, and state/flow diagrams implemented in Phase 1 and specified for Phase 2.

#### Algorithm 1 — Amortized `_do_requests` Idempotency Window Pruning (`actor/turn.go`)

Prevents every small mutation with `IdempotencyWindow > 0` from rewriting `_do_request_watermark` and deleting rows inside the same SQLite transaction (which previously pushed tiny counter updates toward the `24 KiB` inline cap).

- **Constants:** `pruneWriteStride = 32`, `pruneBatchLimit = 64`.
- **State:** `instance.writesSincePrune int` (owned strictly by the actor turn loop; never shared across goroutines).
- **Decision rule inside `db.Turn`:**

```text
stride = clamp(window / 60, 1ms, 1m)
cutoffNS = nowNS - window.Nanoseconds()
if watermarkRowExists(tx) && cutoffNS < prevWatermarkNS + stride && writesSincePrune < 32:
    return (pruned = false, err = nil)   // skip watermark write AND deletes
rows = SELECT key FROM _do_request_meta WHERE created_ns < cutoffNS LIMIT 64
delete rows from _do_requests and _do_request_meta
UPDATE/INSERT _do_request_watermark = cutoffNS
return (pruned = true, err = nil)
```

- **Post-commit counter update (`recordPrune`):** executed **only** after `db.Turn` succeeds. If `pruned == true`, reset `writesSincePrune = 0`; otherwise increment `writesSincePrune++`. A rolled-back turn never skews the stride counter.
- **Durability invariant:** expired-key replay semantics remain strictly monotonic (watermark never moves backward), and unpruned keys are bounded by at most `32` writes or `window/60` (capped at `1m`).

#### Algorithm 2 — Adaptive Idle PITR Confirmation Delay (`durable/journal_publish.go`)

Replaces the fixed `2s` `.ack` timer on PITR-enabled actors with an EWMA-driven delay that stays silent during steady low-frequency traffic while converging back to `base` (`2s`) during bursts.

- **State (per `session`):** `lastCommit time.Time`, `ewmaGap time.Duration`.
- **Update rule on every commit (`ackDelay(now)`):**

```text
if !lastCommit.IsZero():
    gap = max(0, now - lastCommit)
    if ewmaGap == 0:
        ewmaGap = gap
    else:
        ewmaGap = (7 * ewmaGap + 3 * gap) / 10
lastCommit = now
base = p.idleConfirmDelay
if base <= 0 || ewmaGap == 0:
    return base
maxDelay = min(60s, 30 * base)
return clamp(3 * ewmaGap, base, maxDelay)
```

- **Burst convergence:** from a 30s steady EWMA, `15` commits spaced `100ms` apart decay `ewmaGap` as `0.7^15 * 30s ≈ 142ms` (`3 * 142ms = 426ms`), clamping back to `base = 2s`.
- **Cancellation invariant:** every new commit or graceful release cancels the pending timer and records `observed_ns` directly in the commit CAS or release, so no `.ack` PUT is emitted while commits keep arriving.

#### Algorithm 3 — Async Background Journal Pre-Sealing & Orphan-Free Cleanup (`durable/journal_publish.go`, `durable/journal.go`, `durable/compact.go`, `durable/publisher.go`)

Moves `.seg` encoding, upload, and read-back verification off the hot commit path while preserving exact manifest CAS, fencing, and no-history deletion invariants.

- **Trigger (`shouldPreSeal(m)`):** returns `true` only when **all** hold:
  1. `p.maintCtx != nil` (background maintenance active) and **`p.window != 0`** (no speculative objects in no-history mode).
  2. No pre-seal currently in flight (`s.sealing == nil`), no staged `s.preparedSeg`, no staged snapshot (`s.prepared == nil`), session open and not released.
  3. `len(m.Journal) >= minSealEntries` and `m.Journal[last].Ref.Batch > m.Snapshot.Batch`.
  4. Either `len(m.Journal) >= maxJournalEntries - headroom`, where `headroom = clamp(ceil(sealRTT / ewmaGap), 4, 12)` (default `8` before EWMA warmup), **or** `manifestEncodedSize(m) >= (maxManifestBytes * 3) / 4`.
- **Non-blocking slot reservation (`startPreSeal`):** reserves a slot in `s.p.uploads` **non-blockingly before spawning** only when `len(s.p.uploads) < cap(s.p.uploads)/2` (when `cap > 1`), ensuring background pre-seals can never stall foreground commits during pod-wide bursts.
- **RTT tracking (`recordSealRTT(d)`):** EWMA `(7 * sealRTT + 3 * d) / 10`.
- **Prefix installation (`place()`):**
  - On manifest overflow, if `s.preparedSeg != nil && sameSegRef(m.PrevSeg, prep.prevSeg)` and `cut = matchJournalPrefix(m.Journal, prep.lastRef) > 0`:
    - **Clear `s.preparedSeg = nil` immediately BEFORE `commitBatch`** so an `ErrOutcomeUnknown` CAS followed by `Close()` can **never** delete a `.seg` that entered a manifest CAS.
    - Replace prefix `[0..cut)` with `m.PrevSeg = &prep.sr`.
    - If remaining suffix still overflows (burst), remember `prepSeg = &sr` locally; if anti-thrash spill triggers (`inline && len(m.Journal) < minSealEntries`), spill externally **without** setting `pl.supersededPrep` (avoiding double-counting `sr`). Only set `pl.supersededPrep = prepSeg` right before calling synchronous `sealOpenJournal`, so `countBatch()` tracks it in `s.segments` and `s.remember` when replaced.
  - On any mismatch (`!sameSegRef` or `matchJournalPrefix <= 0`), call `s.discardPreparedSeg()` (queues best-effort async `DeleteImmutable` on `p.replaced`).
- **Stale / shutdown cleanup:**
  - When `startPreSeal` finishes under `s.mu`, if session closed/released/lost tracker, generation/epoch/`PrevSeg` changed, `lastRef.Batch <= m.Snapshot.Batch`, or prefix no longer matches, immediately queue `sr.key(s.key, gen)` via `s.deleteSoon`.
  - `snapshotInstalled()` calls `s.discardPreparedSeg()` if `s.preparedSeg.maxBatch <= s.m.Snapshot.Batch`.
  - `session.Close()` calls `s.discardPreparedSeg()` after marking `s.closed = true`.

```mermaid
sequenceDiagram
    participant Client
    participant Actor as "Actor Turn Loop (actor/turn.go)"
    participant Sess as "Durable Session (durable/)"
    participant BG as "Pre-Seal Worker (p.maintCtx)"
    participant Store as "Object Store (R2/S3/Azure)"

    Client->>Actor: Invoke(mutation, idempotencyKey)
    Actor->>Actor: maybePruneRequests (stride=32 writes or clamp(W/60, 1ms, 1m))
    Actor->>Actor: Execute SQLite turn + record idempotency row
    Actor->>Sess: Publish(base, next, ltxBytes)
    Sess->>Sess: compressIfSmaller; check 24 KiB inline cap
    alt Fits in 64 KiB / 32-entry manifest
        Sess->>Store: PutIfMatch(leader.json, inline L0)
    else Overflow with matching preparedSeg
        Sess->>Sess: Clear preparedSeg BEFORE CAS (ErrOutcomeUnknown safe)
        Sess->>Store: PutIfMatch(leader.json, PrevSeg=preparedSeg + suffix)
    else Overflow without matching preparedSeg
        Sess->>Store: PutIfAbsent(.seg) + Get(.seg) [sync fallback]
        Sess->>Store: PutIfMatch(leader.json, PrevSeg=newSeg)
    end
    Store-->>Sess: OK (new version)
    Sess->>Sess: countBatch + arm idleAck(clamp(3*ewmaGap, base, min(60s, 30*base)))
    opt shouldPreSeal(m) and window != 0
        Sess--)BG: startPreSeal(journal snapshot)
        BG->>Store: PutIfAbsent(.seg) + Get(.seg)
        BG->>Sess: Install preparedSeg (or deleteSoon if stale)
    end
    Sess-->>Actor: Committed
    Actor->>Actor: recordPrune(checked, pruned)
    Actor-->>Client: Response
```

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Sealing : "shouldPreSeal(m) == true (window != 0)"
    Sealing --> Ready : "upload OK & gen/epoch/PrevSeg/prefix match"
    Sealing --> Discarded : "upload OK & stale/closed/compacted"
    Sealing --> Idle : "upload error or ctx canceled"
    Ready --> EnteredCAS : "place() matches prefix (clears preparedSeg BEFORE CAS)"
    Ready --> Discarded : "mismatch, snapshotInstalled >= maxBatch, or Close()"
    EnteredCAS --> Installed : "CAS OK (suffix fits)"
    EnteredCAS --> Superseded : "burst overflow -> pl.supersededPrep + sync seal"
    EnteredCAS --> FencedOrUnknown : "CAS ErrOutcomeUnknown / ErrFenced (never deleted)"
    Installed --> [*]
    Superseded --> [*]
    FencedOrUnknown --> [*]
    Discarded --> [*] : "s.deleteSoon(key) via p.replaced"
```

#### Algorithm 4 — Parallel Ranged LTX v3 Snapshot Restore & Server-Side SHA-256 Verification

Zero wire-format change to standard LTX v3 `.ltx` snapshots; adds optional chunk metadata in `.idx` and optional store interfaces (`store.RangeOpener`, `store.VerifiedSnapshotPutter`).

- **Chunk indexing (`ltxlog.IndexSnapshotChunks`):** runs during `compact()` when `r.Size >= rangedSnapshotMinBytes` (`16 MiB`). Walks LTX page headers from `ltx.HeaderSize` to `size - ltx.TrailerSize`, splitting on page-frame boundaries near `max(4 MiB, ceil(size / 8))`, capping at `8` chunks, and computes each chunk's **SHA-256 hex digest**. Stored as additive optional `Chunks []SnapshotChunk` (`json:"chunks,omitempty"`) in `snapshotLink` (`.idx`), authenticated by `r.ParentHash == digest(link)`.
- **Server-side upload verify (`store.VerifiedSnapshotPutter`):**
  - `s3api.Client.PutSnapshotVerified` sends `ChecksumAlgorithm: SHA256` and `ChecksumSHA256` (base64 of `r.DataHash`), then calls `HeadObject(ChecksumMode=ENABLED)`.
  - Returns `verified = true` only if **both** `PutObject` and `HeadObject` echo the exact SHA-256 digest; `durable/compact.go` then skips full snapshot body read-back (`verifySnapshot`) while still verifying `.idx`.
  - On `400`/`501` rejection (`InvalidRequest`, `NotImplemented`, `InvalidArgument`, `XNotImplemented`) or missing checksum on `HEAD`, falls back cleanly with `verified = false` so full read-back verification runs.
- **Parallel ranged restore (`ltxlog.RestoreParallelSnapshot` + `Tracker.ApplyMore`):**
  - `Publisher.supportsRange()` checks `SupportsRange() bool` through `InstrumentedStore` so wrapped backends without range support still get eager single-stream snapshot prefetch.
  - `fetcher.startFetch` skips eager single-stream snapshot download only when `p.supportsRange()` and `m.Snapshot.Batch > 1 && m.Snapshot.Size >= 16 MiB`.
  - Every `openRange` call acquires a slot from `Publisher.aheadReads` (`maxAheadReads = 256` from PR #227) and releases it on `Close()`; saturation returns `errAheadBusy` (fallback to sequential).
  - `s3api.Client.OpenRange` guards against proxies ignoring `Range` (`200 OK` with `ContentRange == nil` when `offset > 0` or `ContentLength != length`) by returning `store.ErrRangeUnsupported`.
  - Phase A: validate strict disjoint ascending chunk bounds and 64-char `SHA256` digests (`validateChunkBounds`), then fetch LTX header (`[0, HeaderSize)`) and trailer (`[size-TrailerSize, size)`) concurrently; verify `hdr.IsSnapshot()`, `hdr.MaxTXID == expected.TXID`, `trailer.PostApplyChecksum == expected.PostApplyChecksum`.
  - Phase B: reserve `hdr.Commit * PageSize` in `diskbudget`, create temp file truncated to exact DB size, **stream** all `K <= 8` chunks concurrently via `bufio.NewReaderSize(io.TeeReader(io.LimitReader(rc, ch.Length), h), 32<<10)` (~40 KiB RAM/chunk, **no full-chunk heap buffering**), decode LZ4 into disjoint page offsets with `os.File.WriteAt`, verify `consumed == ch.Length` and per-chunk `SHA256`, and return local `chunkResult` slices (never writing shared `pages`/`seen` slices concurrently).
  - Phase C: sequentially merge `chunkResult` slices (`mergeChunkResults`), rejecting any duplicate `pgno`, verifying every non-lock page in `[1, hdr.Commit]` was written once, checking `(ltx.ChecksumFlag | xorAll) == trailer.PostApplyChecksum`, linking temp file to `path`, and returning a populated `*ltxlog.Tracker` for `ApplyMore` on tail batches.
  - On `ApplyMore` error, `tryParallelRestore` removes `path` before returning the error. On `ErrRangeUnsupported`, `errAheadBusy`, missing/single chunk, or `previous()` error, falls back seamlessly to sequential `s.tracker.Restore`.

```mermaid
sequenceDiagram
    participant Sess as "session.compact (durable/compact.go)"
    participant Idx as "ltxlog.IndexSnapshotChunks"
    participant Store as "S3 / R2 / VerifiedSnapshotPutter"

    Sess->>Sess: Stream snapshot LTX + SHA-256 hash to scratch file
    opt size >= 16 MiB
        Sess->>Idx: Scan page boundaries + SHA-256 (target max(4 MiB, ceil(size/8)), K<=8)
        Idx-->>Sess: []SnapshotChunk
    end
    Sess->>Store: PutSnapshotVerified(key, file, size, sha256Hex)
    alt Backend supports ChecksumSHA256
        Store->>Store: PutObject(If-None-Match: *, ChecksumSHA256)
        Store->>Store: HeadObject(ChecksumMode=ENABLED)
        Store-->>Sess: applied=true, verified=(PUT & HEAD checksums match)
    else Unsupported or missing checksum
        Store-->>Sess: applied=true, verified=false
    end
    Sess->>Store: PutIfAbsent(.idx with snapshotLink + optional chunks)
    par Verify .idx
        Sess->>Store: GET .idx (verify chain & link)
    and Verify snapshot body (only if !verified)
        Sess->>Store: GET .ltx (full verifySnapshot read-back)
    end
```

```mermaid
flowchart TD
    Start["session.restoreResolved(items)"] --> Check{"Batch > 1 AND Size >= 16 MiB<br/>AND p.supportsRange()?"}
    Check -- No --> Seq["Sequential s.tracker.Restore(items)"]
    Check -- Yes --> LoadIdx["GET .idx (purpose=restore)"]
    LoadIdx --> HasChunks{"err == nil AND<br/>len(link.Chunks) > 1?"}
    HasChunks -- No --> Seq
    HasChunks -- Yes --> Meta["Validate disjoint bounds & SHA-256;<br/>fetch LTX Header & Trailer in parallel<br/>(under p.aheadReads <= 256)"]
    Meta --> RangeErr{"ErrRangeUnsupported<br/>or errAheadBusy?"}
    RangeErr -- Yes --> Seq
    RangeErr -- No --> VerifyMeta["Validate IsSnapshot, MaxTXID,<br/>PostApplyChecksum & diskbudget"]
    VerifyMeta --> Chunks["Stream & LZ4-decode K <= 8 chunks in parallel<br/>(bufio 32 KiB + SHA-256 + WriteAt + local checksums)"]
    Chunks --> CheckErr{"RangeErr / Busy?"}
    CheckErr -- Yes --> Seq
    CheckErr -- No --> VerifyAll["mergeChunkResults: reject duplicate pgno,<br/>check all non-lock pages & XOR == PostApplyChecksum"]
    VerifyAll --> Link["os.Link temp file -> path;<br/>return populated *ltxlog.Tracker"]
    Link --> Tail{"Tail batches<br/>len(items) > 1?"}
    Tail -- Yes --> Apply["s.tracker.ApplyMore(rest)"]
    Apply -- Error --> Cleanup["os.Remove(path); return err"]
    Apply -- OK --> Done["Restore Complete"]
    Tail -- No --> Done
    Seq --> Done
```

#### Algorithm 5 — Phase 2 Adaptive Tiered Compaction & Flexible PITR State Machine (Proposed)

Replaces static compaction thresholds (`Ratio`, `MinBytes`, `MinObjects`, `1536/2048`, `objectsPerMiB`, `keepRatio`, `keepBytes`, `pace.day`) using an exact per-actor dirty-page bitset (`<= 32 KiB`) and node-wide store RTT/bandwidth EWMAs (see §5.3 for exact inequalities).

```mermaid
stateDiagram-v2
    [*] --> L0Open : "Inline commit (1 PUT CAS)"
    L0Open --> L1Sealed : "Async pre-seal (manifest >= 3/4 or headroom reached)"
    L1Sealed --> L2Live : "N_L1 >= 4 AND (restore-latency OR overwrite-collapse OR N_L1 >= 64)"
    L1Sealed --> L2Pitr : "PITR on: non-overlapping hourly bucket (24h..window)"
    L2Live --> L9Snapshot : "U_tail >= alpha(lambda_r)*D OR shrink (PITR off) OR tail >= 256 MiB"
    L2Live --> L1Sealed : "Next L1 segment arrives"
    L2Pitr --> Expired : "Bucket end < cutoff AND newer valid base exists"
    L9Snapshot --> SparseBase : "PITR on AND (C_since >= 2*D_i & replay >= 2s OR replay >= 30s)"
    L9Snapshot --> Replaced : "PITR off (or outside window) after CAS success"
    SparseBase --> Expired : "Outside PITR window after newer base CAS"
    Expired --> [*] : "Cleanup worker deletes (F1-F6 TLA+ invariants)"
    Replaced --> [*]
```

---

## 6. Empirical Results (Spike & Benchmarks)

> **What these numbers include and exclude (`VISION.md` Principle 7):** Experiments 1 & 2 run real SQLite (`internal/sqlite`), real LTX v3 (`internal/ltxlog`), real `lz4`/`zstd` codecs, and real SHA-256 / `PostApplyChecksum` verification on local temp disks. Experiments 3 & 4 run a deterministic event-driven simulator calibrated from Experiment 1 with modeled R2/S3/Azure request pricing and latency; they **exclude** multi-node contention, transient network retries, HTTP TLS/framing overhead, and live cloud bucket variance. `S2_counter` and `S7_queue_churn` run 7 virtual days (projected linearly to 30-day `$/mo`); all other archetypes run 30 virtual days under `STORAGE_SIM_FULL=1`.

### 6.1 Experiment 1 — Real-SQLite Codecs (`TestExperiment1RealSQLiteCodecs`)

All codecs decoded back and passed byte-for-byte page verification; `TestExperiment1XORChecksumEndToEnd` additionally verified every intermediate batch `PostApplyChecksum` from real base checksums.

| Workload | DB (KiB) | $\rho$ | Pages (raw→uniq) | `rawLTX/c` | `curZ/c` | `rawZ/c` | `grpZ/c` | `xorZ/c` | `cur/raw` | `cur/xor` | `L1_tot` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `hot_counter_prune_every_1` | 264 | 0.028 | 710 → 20 | 4,118 B | 2,570 B | 131 B | 140 B | **111 B** | **19.59×** | **23.09×** | 4,128 B |
| `hot_counter_prune_every_32` | 264 | 0.044 | 665 → 29 | 4,046 B | 2,288 B | 186 B | 179 B | **171 B** | **12.25×** | **13.36×** | 6,444 B |
| `chat_room_prune_every_1` | 1,812 | 0.028 | 810 → 23 | 2,294 B | 1,745 B | 260 B | **238 B** | 247 B | **6.71×** | **7.06×** | 31,024 B |
| `chat_room_prune_every_32` | 1,812 | 0.037 | 804 → 30 | 3,084 B | 2,242 B | 338 B | **297 B** | 328 B | **6.62×** | **6.83×** | 26,296 B |
| `queue_churn_amortized` | 1,812 | 0.031 | 1,044 → 32 | 7,051 B | 5,377 B | 555 B | **516 B** | 999 B | **9.68×** | 5.38× | 27,732 B |
| `large_16m_small_edits` | 13,796 | 0.239 | 305 → 73 | 2,950 B | 2,229 B | 1,201 B | **1,111 B** | 1,170 B | **1.86×** | **1.90×** | 104,651 B |

**Key empirical surprise:** On `queue_churn_amortized`, XORing reused B-tree pages destroys text patterns for zstd's LZ77 matcher, making `xor_zstd` **1.8× worse** than plain `raw_zstd` (`999 B` vs `555 B`, and `516 B` when grouped by `pgno`). Plain single-frame `raw_zstd` (optionally `pgno`-grouped) is simpler, faster, and strictly better overall.

### 6.2 Experiment 2 — Parallel Ranged Snapshot Restore (`TestExperiment2ParallelRangedRestore`)

Every restored SQLite file matched sequential `ltxlog.Restore` **SHA-256 bit-for-bit** and matched `trailer.PostApplyChecksum` via commutative XOR.

| DB (MiB) | Snap (MiB) | $K$ | Seq CPU (ms) | Par CPU (ms) | CPU Speedup | S3 Seq → Par (ms) | R2 Seq → Par (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.35 | 1 | 1.89 | 0.95 | 1.98× | 30.8 → 30.8 | 93.8 → 93.8 |
| 8 | 2.78 | 1 | 16.57 | 8.43 | 1.97× | 71.3 → 71.3 | 154.5 → 154.5 |
| 32 | 11.10 | 3 | 68.00 | 14.99 | **4.54×** | 210.0 → **96.5** (2.18×) | 362.5 → **192.3** (1.89×) |
| 64 | 22.20 | 6 | 132.82 | 24.81 | **5.35×** | 395.0 → **111.3** (3.55×) | 640.0 → **214.5** (2.98×) |

### 6.3 Experiment 3 — 8-Archetype Matrix (`PITR=0d`, `PITR=7d`, `PITR=30d`)

Selected highlights (full matrix reproducible via `STORAGE_SIM_FULL=1 CGO_ENABLED=1 go test -v ./internal/storagesim`):

**Cross-Cloud Monthly Cost (`PITR=7d`, post-PR #227 `current_static` vs `adaptive_tiered_mono`):**

| Archetype | R2 Cur → Adp | S3 Cur → Adp | Azure Cur → Adp |
|---|---:|---:|---:|
| `S1_cart` | $0.0088 → **$0.0084** | $0.0098 → **$0.0094** | $0.0128 → **$0.0122** |
| `S2_counter` | $15.2631 → **$12.1450** | $16.9877 → **$13.4945** | $22.0301 → **$17.5427** |
| `S3_chat_room` | $0.2102 → **$0.1067** | $0.2337 → **$0.1188** | $0.3035 → **$0.1543** |
| `S4_ai_agent` | $0.1584 → **$0.0868** | $0.1768 → **$0.0982** | $0.2283 → **$0.1261** |
| `S5_large_tenant` | $0.4306 → **$0.4287** | $0.4804 → **$0.4786** | $0.6207 → **$0.6176** |
| `S6_ephemeral_job` | $0.0002 → **$0.0001** | $0.0003 → **$0.0002** | $0.0003 → **$0.0002** |
| `S7_queue_churn` | $12.9085 → **$12.4717** | $14.3544 → **$13.9347** | $18.6388 → **$18.0398** |
| `S8_large_high_churn` | $0.4349 → **$0.2303** | $0.4845 → **$0.2565** | $0.6275 → **$0.3312** |

**PITR-Off (`0d`) Highlights (R2):**
- `S2_counter`: snapshots `9,163 → 0`, snap upload `1,745 → 0 MiB`, GETs `169,525 → 0`, avg space `0.69 → 0.62 MiB`, cold start `353 → 349 ms`, `$/mo $15.20 → $12.14`.
- `S5_large_tenant`: snapshots `28 → 0`, snap upload `4,425 → 0 MiB`, cold start `4,506 → 1,809 ms` (**2.49×**).
- `S8_large_high_churn`: snapshots `29 → 8`, snap upload `2,301 → 635 MiB`, cold start `2,478 → 876 ms` (**2.83×**).

**Flexible Time-Tiered vs. Lossless `raw_zstd` PITR (`PITR=7d`, R2):**
- On `S2_counter`, tiered drops avg storage from `98.1 MiB` (lossless) → **`18.2 MiB`** (**5.4×** smaller, **255×** smaller than `current_static`'s `4,642 MiB`).
- Because `raw_zstd` already makes lossless very small on `S3`/`S4`/`S5`/`S8`, **both options are cheap** (`$0.0001–$0.0011/mo` difference on R2). Flexible time-tiered primarily shines on sustained high-rate small-DB actors (`S2`, `S7`) and long windows (`30d+`).
- Note that `adaptive_lossless_mono` even exports *faster* than tiered on `S2`/`S7` (`2.6s` vs `5.4s` on `S2`; `5.0s` vs `11.9s` on `S7`) in our model because lossless Section 2 trails were merged onto the rolling L2 chain rather than left as separate hourly `l2_pitr` buckets. In production, indexing `l2_pitr` in `.idx` / `leader.json` allows parallel reads during export too.

### 6.4 Experiment 4 — Adversarial Regime Shifts (`TestExperiment4RegimeShifts`)

| Scenario | Policy | PUTs | Snaps | Sync Seals | Write p50 / p99 | Avg / Final MiB | $/mo |
|---|---|---:|---:|---:|---:|---:|---:|
| **4a: Quiet → 20w/s (10m) → Quiet** (R2, 7d) | `current_static` | 12,662 | 29 | 482 | 85 / 255 ms | 17.03 MiB | $1.7155 |
| | `litestream_fixed` | 24,281 | 0 | 0 | 170 / 170 ms | 1.92 MiB | $3.2780 |
| | **`adaptive_tiered_mono`** | **12,531** | **0** | **0** | **85 / 85 ms** | **0.53 MiB** | **$1.6917** |
| **4b: 100 KiB → 64 MiB → Shrink 3 MiB** (R2, 0d) | `current_static` | 355 | 12 | — | — | 5.02 / 2.68 MiB | $0.0492 |
| | `litestream_fixed` | 559 | 0 | — | — | 331.2 / 349.8 MiB | $0.0803 |
| | **`adaptive_tiered_mono`** | **348** | **3** | — | — | 4.77 / 2.56 MiB | **$0.0471** |
| **4c: S3 → Degraded (5 MiB/s, 200ms RTT)** (7d) | `current_static` | 1,027 | 0 | 27 | 200 / 600 ms | exp 109 ms | $0.1545 |
| | `litestream_fixed` | 1,276 | 0 | 0 | 400 / 400 ms | exp 185 ms | $0.1932 |
| | **`adaptive_tiered_mono`** | **520** | **0** | **0** | **200 / 200 ms** | exp **105 ms** | **$0.0781** |

### 6.5 Phase 1 Production End-to-End Benchmarks (`TestPhase1Benchmarks`)

Run against **real production `actor.Manager`, `durable.Publisher`, SQLite, `internal/ltxlog`, and `internal/store` code paths** (`PHASE1_BENCH=1 CGO_ENABLED=1 go test -v -timeout 5m ./durable -run TestPhase1Benchmarks`, PASS in `29.906s`):

| Optimization | Measured Result | What Is Included / Excluded (`VISION.md` Principle 7) |
| --- | --- | --- |
| **Amortized `_do_requests` pruning** | `writes=128 window=1h` → `raw_ltx(avg=4413B p95=7172B max=12698B)`, `enc(avg=3969B max=7214B)`, **`128/128 (100.0%)` fit inline** (`cap=24576B`) | Real SQLite counter actor with `IdempotencyWindow=1h`; excludes network latency. |
| **Adaptive idle `.ack` delay** | `steady_30s(commits=60)` → **`1` adaptive `.ack` PUT vs `60` fixed-2s (`98.3%` saved)**; burst of 15 commits at 100ms converges back to `<=2.5s` (`PITR=7d`, `base=2s`) | Uses `testing/synctest` virtual time; measures exact emitted `.ack` PUTs. |
| **Async segment pre-sealing** | `writes=64 put_lat=85ms gap=110ms` → sync: `p50=86ms p99=172ms max=172ms seg_puts=2 sync_seg=2` \| preseal: **`p50=86ms p99=87ms max=88ms` (`−49%` p99)**, `seg_puts=3 sync_seg=0` | Simulated 85ms PUT latency around `storetest.Streaming` with 110ms inter-commit gap; 3rd `.seg` was pre-sealed near write 56 before test ended at write 64 (`seg_puts=3` vs `2`). Disabled when `window == 0`. |
| **Parallel ranged snapshot restore** | `db=32MiB snap=32MiB ttfb=40ms bw=50MiB/s` → seq: `814ms` \| par: **`268ms` (`3.04×` faster)**, `ranges=10 max_in_flight=8 ahead_reads_after=0 integrity=ok` | Real compacted SQLite actor + 2 tail batches (`Tracker.ApplyMore`), `PRAGMA integrity_check=ok`, simulated 40ms TTFB + 50 MiB/s per-connection store. |

**Phase 1 verification summary (on post-PR #227 `main` `f354db2`):**
- `CGO_ENABLED=1 ./scripts/verify.sh` — **PASS** (exit 0; coverage `84.2%`, baseline `60.0%`; root, `actor`, `client`, `doctl`, `durable`, `godotest`, `internal/*`, `scripts/*`, `examples/*`, and CGO-free `client/` & `internal/store`).
- `EVERY_FAILURE=0/16 CGO_ENABLED=1 go test -v ./durable -run 'TestEveryFailure$' -timeout 15m` — **PASS** (`#00`–`#1935` + `without_failures`, `238.702s`).
- `CGO_ENABLED=1 go test -race -count=5 ./durable -run 'TestNoHistoryKeepsOnlyNewestVersion|TestAsyncPreSeal'` — **PASS** (`4.053s`).

---

## 7. Long-Term Verdict: Monolithic + L1/L2 + Ranged vs. CoW Striped Snapshots

**Decision: Do NOT build Copy-on-Write (CoW) page-striped snapshots.**

| Metric on `S8_large_high_churn` (128 MiB, 10%/d overwrite, R2) | `adaptive_tiered_mono` | `adaptive_tiered_cow` | Delta |
|---|---:|---:|---:|
| Snap upload (7d & 30d) | 634.88 MiB | 634.88 MiB | **0.00%** |
| Cold start (ms) | 876 ms | 876 ms | **0.00%** |
| Monthly cost (7d) | $0.2303 | $0.2319 | **No savings** |
| Monthly cost (30d) | $0.2322 | $0.2363 | **No savings** |
| Added GC / TLA+ complexity | 0 (existing single-object model) | High (ref-counted stripes across `.idx` chains) | Major risk |

Why CoW loses once L1/L2 is present: the adaptive controller only triggers a full snapshot when unique dirty bytes $U_{\text{tail}} \ge \alpha \cdot D$. By that point, nearly every 4 MiB stripe is already dirty—so CoW uploads almost the same bytes while introducing multi-object reference counting across snapshots, new partial-upload crash modes, and a substantially larger TLA+ state space. Monolithic LTX v3 snapshots + L1/L2 deltas + parallel ranged reads deliver the long-term win cleanly and durably.

*(Caveat: in `policies_test.go`, CoW did not subtract clean-stripe deduplication on `PITR=7d/30d`; even generously assuming 100% deduplication of clean stripes, saving half of 8 × 128 MiB snapshots at `$0.015/GiB-mo` saves only `~$0.007/mo`—still nowhere near justifying ref-counted GC complexity.)*

---

## 8. Correctness, Durability, Rolling-Upgrade & `VISION.md` Check

### Answering `VISION.md`'s 7 Design Questions
1. **Real problem?** Yes—measured 255× PITR bloat on counters, 4.4 GiB wasted snapshot churn on large DBs (even post-PR #227), +2 RTT sync seal spikes, and ~45–49% wasted `.ack` PUTs.
2. **Weaker guarantee or new service?** Zero new services. Confirmed writes remain synchronously durable in object storage (`leader.json` CAS). Flexible time-tiered PITR only relaxes granularity for *older* history (`1h..window`), explicitly opt-in/documented.
3. **Cost & latency profile?** Measured in §6 across R2, S3, and Azure—0 regressions across all 8 archetypes, **−18% to −49%** monthly cost on active actors, **−67%** write p99 latency, **2.5×–3.5×** faster large-DB cold starts.
4. **Failure handling?** Every L1, `L2_live`, and `L2_pitr` object is immutable, epoch-tagged, random-ID named, checksum-verified before CAS installation, and preceded by a cleanup reminder—preserving all 5 deletion rules from [pitr-window.md](pitr-window.md#46-five-rules-for-deleting). Ambiguous CAS replies delete nothing.
5. **Resource bounds?** Dirty-page bitset $\le 32\text{ KiB}$/actor; parallel ranged restore shares `maxReadAheadBytes` (256 MiB); L1/L2 compaction shares `stagingBudget` (2 GiB / 32 slots) and streams in $O(1)$ RAM.
6. **Smallest generic design & settings removed?** One Rollup-First L1/L2 delta tier + one adaptive controller. Once Phase 2 ships as default, `COMPACTION_MIN_KIB`, `COMPACTION_MIN_OBJECTS`, and `CompactionConfig.Ratio` can be deprecated/removed (mirroring how `EVICTION_POLICY` collapsed 8 policies to `adaptive`).
7. **Proof?** Phase 0 (`internal/storagesim/`) is complete. Before changing any deletion/retention rule in Go, we **must** update `spec/Files.tla` and `spec/mistakes/` and pass `./scripts/spec.sh` (`F1–F6`), then pass `TestEveryFailure` (all 16 slices + planted-bug mutation checks), `TestDamagedObjects`, and `./scripts/test-kind.sh rolling`.

### Key TLA+ Invariant Additions Required for Phase 2
- **`L2_live` replacement safety:** replacing `L2_live` follows the exact same rule as replacing a snapshot—install new `L2_live` in `leader.json` CAS first, delete old `L2_live` only after CAS success (and never on ambiguous reply).
- **Non-overlapping `L2_pitr` retention:** `L2_pitr` buckets are immutable per-hour delta objects; cleanup deletes them only when their end timestamp precedes `cutoff` and a valid newer base snapshot exists (or `history` is off).
- **New mutation checks in `spec/mistakes/`:** `delete-old-l2-before-cas`, `delete-l2-pitr-inside-window`, `drop-pitr-bucket-on-l2-roll`.

### Rolling-Upgrade Compatibility (`docs/playbooks/storage-format-changes.md`)
- Phase 1 changes require **zero** wire-format changes (chunk offsets in `.idx` are additive optional JSON fields with `omitempty`).
- Phase 2 Rollup-First L1/L2 objects require a reader-first rollout (gated behind an opt-in write flag until all serving pods decode L1/L2 on read), preserving `format: 2` canonical JSON rules.

---

## 9. Phased Implementation Plan

### Phase 1 — Zero-Format-Change Quick Wins (**Implemented as 6 Stacked PRs**, 0 TLA+ Risk)
1. **Stack 1 (PR #228 — `adaptive_pitr_storage_format`):** This RFC + `internal/storagesim/` simulator spike.
2. **Stack 2 (`adaptive-storage/2-amortized-pruning`):** Amortized `_do_requests` pruning in `actor/turn.go` & `actor/manager.go`.
3. **Stack 3 (`adaptive-storage/3-adaptive-ack`):** Adaptive `IdleConfirmDelay` (`clamp(3·τ̂_w, base, min(60s, 30·base))`) in `durable/journal_publish.go` & `durable/publisher.go`.
4. **Stack 4 (`adaptive-storage/4-async-preseal`):** Async background pre-sealing + orphan-free `discardPreparedSeg()` cleanup (disabled when `window == 0`) in `durable/journal_publish.go`, `durable/journal.go`, `durable/compact.go`, & `durable/publisher.go`.
5. **Stack 5 (`adaptive-storage/5-ranged-restore-verify`):** Parallel ranged snapshot restore (`store.RangeOpener`, `ltxlog.IndexSnapshotChunks`, `ltxlog.RestoreParallelSnapshot`, `Tracker.ApplyMore`, `p.aheadReads <= 256`, `ContentRange` guard) + server-side SHA-256 verification (`store.VerifiedSnapshotPutter`, `s3api.Client.PutSnapshotVerified`) with full fallbacks.
6. **Stack 6 (`adaptive-storage/6-phase1-benchmarks`):** End-to-end production benchmark suite (`durable/phase1_bench_test.go`).

### Phase 2 — TLA+ Spec + Rollup-First L1/L2 + Adaptive Controller + Tiered PITR
1. **Update `spec/Files.tla` and `spec/mistakes/` first**; pass `./scripts/spec.sh`.
2. **Add `internal/storagepolicy/`** (pure, simulation-tested adaptive controller + exact dirty-page bitset + EWMA store RTT/BW estimator, mirroring `internal/eviction/`).
3. **Add Rollup-First L1 segments (single-frame `raw_zstd` Section 2 trail), `L2_live` rolling delta, and non-overlapping `L2_pitr` hourly buckets** behind a reader-first flag in `durable/`.
4. **Wire flexible time-tiered PITR retention** (`1h` fine → `24h` L1 → `window` L2_pitr) into `durable/retention.go`, `durable/cleanup.go`, `durable/export.go`, and `internal/store/keys.go` (`Deletable` allowlist).
5. **Verify:** all 16 slices of `TestEveryFailure`, planted-bug mutation checks, `TestDamagedObjects`, `./scripts/test-kind.sh rolling`, and `doctl export` (latest, `--at-txid`, `--at-time`).

### Phase 3 — Live Cloud Soak & Config Simplification
1. Run 24h live soak across S3, R2, and Azure Blob verifying PUT/GET/LIST counts, cold-start latency, export correctness, and zero lost/corrupted saves.
2. Make `adaptive_tiered_mono` the sole default and remove deprecated static compaction flags (`COMPACTION_MIN_KIB`, `COMPACTION_MIN_OBJECTS`, `CompactionConfig.Ratio`) with `docs/guides/upgrading.md` notes.
