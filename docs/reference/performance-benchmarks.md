# `godo` full performance and optimization report (main to Round 1 to Round 3)

> [!IMPORTANT]
> **Historical point-in-time report.** These measurements come from [PR #45](https://github.com/viethoangcr/go-durable-objects/pull/45) (branch `perf/hot-path-and-drain-optimizations`) on commits `main @ 206a97c`, `71e9e1d`, and `d68db27`. They relate to [Issue #43](https://github.com/viethoangcr/go-durable-objects/issues/43) (HPA scaling and graceful scale-down handoff) and [Issue #33](https://github.com/viethoangcr/go-durable-objects/issues/33) (sticky-session routing). "Current" and "R3" mean `d68db27`, not today's `main`. For earlier `v1` to `v3` benchmarks, see [evolution-v1-to-v3.md](evolution-v1-to-v3.md).
>
> Several details changed after these runs:
> - `PITR_WINDOW_DAYS` controls history (`0` to `30`, default `0`). History is off by default.
> - `EVICTION_POLICY` accepts only `adaptive` (the default) and `static`. `sieve` and the other candidate policies were removed.
> - Alarm shards are fixed at 16, and cleanup uses reminders (`meta/cleanup/`). `ALARM_SHARDS` and `ALARM_REPAIR_INTERVAL_S` are removed.
> - `OPEN_FRESH` is always on and its setting is removed. The v1 storage format and its flags (`JOURNAL_ENABLED`, `PITR_ENABLED`, `COMPACTION_SHARE_CAS`) are removed.
>
> For current sizing, see [the `main @ e51b944` report](../../scripts/bench/sizing/results/2026-12-21-e51b944-report.md). For current defaults, see [configuration.md](configuration.md).
> All primary apples-to-apples numbers were collected on disposable **3-pod × `1 CPU / 2 GiB`** `kind` clusters talking to a 64-shard concurrent Go HTTPS S3 mock (**`gos3mock`**) with **`s3_same_region`** log-normal latency (`GET avg=26.5ms`, `PUT avg=42.0ms`, `LIST avg=55–65ms`, seed `42`). Every single stage across **Baseline (`main @ 206a97c`)**, **Round 2 (`71e9e1d`)**, and **Round 3 / Current (`d68db27`)** completed with **0 pod restarts, 0 OOMKills, and `verify=True`**.

---

## 1. Executive Summary

The live results below describe the named commits. After Round 3, manifest
PUTs switched to owned buffers, and compaction gained a streaming fallback
above 256 KiB of decoded page storage. The server defaults to 32 MiB of growth
headroom and 16 alarm shards. The benchmark settings were 2 MiB and one shard.
The pooled encoder benchmark measures local scratch use only.

| Headline Metric (3 × `1 CPU / 2 GiB`, `gos3mock`, `s3_same_region`) | Baseline (`main @ 206a97c`) | Round 2 (`71e9e1d`) | **Round 3 / Current (`d68db27`)** | Total Gain (`main → R3`) |
| --- | --- | --- | --- | --- |
| **Warm read latency `p50`** (`T1`, `T5`, `T6` steady state) | `10.72–11.09ms` | `0.42–0.62ms` | **`0.41–0.65ms`** | **~17×–26× faster** |
| **`T6_uniform_read_heavy_s3` (90/10 uniform, `s4_sat`)** | `9,978.3 RPS` (`0%` err, `p99=722ms`) | `13,546.8 RPS` (`0%` err, `p99=271ms`) | **`15,705.5 RPS` (`0%` err, `p99=232ms`, `$0.53/1M`)** | **+57.4% RPS, 3.1× lower `p99`** |
| **`T5_uniform_mixed_s3` (70/30 uniform, `s4_sat`)** | `3,674.4 RPS` (`0%` err, `p99=1,319ms`) | `7,931.6 RPS` (`0%` err, `p99=704ms`) | **`9,320.8 RPS` (`0%` err, `p99=433ms`, `2,928 PUT/s`)** | **2.54× RPS, 3.05× lower `p99`** |
| **`T1_read_heavy_s3` (90/10 Zipf 1.15, `s4_sat`)** | `6,404.3 RPS` (`9.74%` err, `10,374` `429`s) | `7,385.2 RPS` (`0.04%` err, `44` `429`s) | **`6,879.6 RPS` (`0.07%` err, `75` `429`s)** | **~138× fewer `429`s, `$0.89→$0.79/1M`** |
| **`T2_mixed_saas_s3` (70/30 Zipf 1.15, `s4_sat`)** | `4,334.1 RPS` (`10.39%` err, `7,538` `429`s) | `5,680.8 RPS` (`0.28%` err, `237` `429`s) | **`5,819.2 RPS` (`0.08%` err, `74` `429`s)** | **+34.3% RPS, 102× fewer `429`s** |
| **`T3a_write_heavy_durable_s3` (20/80 durable, `s3_sat`)** | `2,241.7 RPS` (`7.41%` err, `2,692` `429`s) | `2,893.0 RPS` (`0.03%` err, `13` `429`s) | **`3,454.4 RPS` (`0.03%` err, `16` `429`s, `1,894 PUT/s`)** | **+54.1% RPS, 168× fewer `429`s** |
| **`T3b_write_heavy_wb_s3` (20/80 `wb=2s`, `s4_sat`)** | `4,157.0 RPS` (`34.78%` err, `33,265` `429`s) | `5,393.2 RPS` (`1.04%` err, `848` `429`s) | **`5,805.0 RPS` (`1.29%` err, `1,136` `429`s)** | **+39.6% RPS, ~29× fewer `429`s** |
| **`E2_evict_adaptive` (4,000a tiered, 512 cap, `s3_sat`)** | `3,385.9 RPS` (`1.14%` err) | `4,649.2 RPS` (`1.77%` err) | **`5,602.2 RPS` (`2.10%` err, `2,017 PUT/s`)** | **+65.5% RPS, `p99 475→363ms`** |
| **`T5/s3` heap `alloc_space` (`3,500 RPS`)** | `3,345.5 MB` | `1,940.9 MB` | **`1,492.6 MB`** | **-55.4% (`-1.85 GB` less GC)** |
| **`T5/s3` pod CPU (`1 CPU` limit)** | `73.74%` | `62.25%` | **`51.00%`** | **-30.8% CPU** |
| **HPA drain `S5b` actor `#33` release gap** | `1,300ms` (hot `p99 4.80s`) | **`25ms` (hot `p99 1.30s`)** | **`25ms` (hot `p99 1.30s`)** | **52× faster release, -73% `p99`** |

**Test suite & coverage:** `CGO_ENABLED=1 ./scripts/verify.sh` passes at **`71.3%` statement coverage** (baseline threshold `60.0%`, `durable` package `78.2%`), zero races, zero `staticcheck`/`revive` issues.

---

## 2. Glossary & Architecture Reference

This section defines every term and mechanism referenced in this report so the document stands alone.

- **Durable actor (`godo`):** A single-threaded stateful entity backed by its own SQLite database file in WAL mode. Handlers execute as serialized SQLite transactions ("turns"). At most one live pod owns a given actor at any moment, fenced by a conditional object-storage lease and actor manifest epoch.
- **LTX v3 (`internal/ltxlog`):** Compact LZ4-compressed binary format describing SQLite page changes for one or more transactions (`MinTXID..MaxTXID`) with rolling XOR page checksums.
- **Manifest v2 (`leader.json`) & Inline Journal (`JOURNAL_INLINE=1`; historical PR #45 runs also set removed `JOURNAL_ENABLED=1`):** Binary-framed actor manifest containing canonical JSON header + `"\n"` + length-prefixed payload trailer. Small compressed deltas (`<= 12 KiB` in the PR #45 runs; the current `JOURNAL_INLINE` cap is `24 KiB`) are embedded directly inside `leader.json` so a commit requires only **1 conditional PUT** instead of separate delta + manifest uploads. Once the open journal exceeds **`32` entries (`maxJournalEntries`)** or **`64 KiB` (`maxManifestBytes`)**, it seals into an immutable `"GSEG"` `.seg` object (unless fewer than **`4` entries (`minSealEntries`)** are open, in which case the new entry spills externally to prevent tiny-segment thrashing).
- **CAS fencing (`If-Match` / `If-None-Match`):** Conditional object-storage PUTs guaranteeing only the current lease/epoch owner can advance an actor's head or claim ownership.
- **`OPEN_FRESH=1` (always on since `v0.1.0`, setting removed):** Defers creating the `_do_requests` idempotency table until the first write, so cold read-only claims skip uploading an empty baseline snapshot.
- **`GROUP_COMMIT_WINDOW_MS` (`GroupWindow`):** Batching window (e.g., `10ms` or `15ms`) allowing concurrent turns for the same actor to be compacted into one LTX delta and committed in one manifest CAS PUT.
- **`LEASE_BOUNDED_READS=1`:** Allows clean read-only turns to validate locally against the pod's active lease deadline (`ValidateLocal`) instead of issuing an object-storage `GET leader.json` on every read. Read-your-writes linearizability is preserved by waiting if a write is pending or publishing on that same actor.
- **`WRITE_BEHIND_WINDOWS` (provisional replies):** Opt-in per-namespace window (e.g. `{"counter":"2s"}`) returning `200 OK` with `X-Actor-Provisional: true` immediately after the local SQLite commit while flushing batched deltas to S3 asynchronously within the deadline.
- **Storage concurrency:** `MAX_CONCURRENT_UPLOADS` limits server publications (default `64`); each can stage multiple PUTs. The server publisher permits `32` restores by default. An explicit `EVICTION_MAX_CONCURRENT_RESTORES` also sets the publisher limit, capped at `256`. The Go library has the same defaults.
- **`MAX_REQUESTS_PER_ACTOR`:** Per-actor mailbox queue depth (default `512`, range `16..4096`). Requests beyond this cap fail fast with HTTP `429`.
- **Two-phase `Drain`:** Shutdown procedure triggered on `SIGTERM`: Phase 1 releases *all* resident actors in parallel (32-wide) so peer pods can claim them immediately; Phase 2 runs best-effort hottest-first `handoff(key)` on a separate 32-wide pool.
- **Eviction policies (`EVICTION_POLICY`; only `static` and `adaptive` exist since v0.1.0):**
  - `static`: Legacy fixed idle timer (`IDLE_DB_CLOSE_DELAY_S`, evict at `2×`) and conservative disk reservation (`1 GiB` per restore, doubled to `2 GiB` when the folded image is cached).
  - `sieve` (measured in `E4_evict_sieve`, since removed): Scan-resistant FIFO-based eviction using a single visited bit and moving hand pointer.
  - `adaptive`: Dimension-routed pressure controller (`mem`, `fd`, `disk` watermarks) paired with W-TinyLFU frequency admission and restore-cost weighting.
- **Traffic distributions (`loadgen`, `scripts/bench/loadgen/main.go`):**
  - `zipf` (`s=1.15`): Skewed SaaS distribution where the single hottest actor (`actor-0000`) receives **`~12–14%`** of all cluster traffic.
  - `tiered`: `80%` of requests hit the hot `5%` of actors, `15%` hit the warm `20%`, and `5%` hit the cold `75%` (designed to stress eviction).
  - `uniform`: Requests spread evenly across all actors (measures horizontal multi-actor cluster ceiling without hot-actor write serialization).
- **Load generation model:** Closed-loop `concurrency` goroutines (`c=160..1024`). When `target_rps > 0`, arrivals are paced; when `target_rps = 0` (`*_sat` stages), workers send continuously back-to-back to find peak cluster saturation. After every stage, `loadgen` verifies acknowledged counter totals and idempotency replays (`verify=True`).
- **`pprof` metrics:**
  - `CPU %`: Percentage of the container's `1 CPU` cgroup limit sampled over an 8-second window during the profiled stage.
  - `alloc_space`: Cumulative bytes allocated by the pod process from startup through the end of the profiled stage (measures GC pressure).
  - `GOR`: Live goroutines on the sampled pod at profile capture time.
- **Projected S3 cost (`$ / 1M ops`):** Estimated AWS S3 same-region request cost computed from actual object-store `PUT/s`, `GET/s`, and `LIST/s` deltas divided by successful (`200`) client ops (`PUT`/`LIST` ≈ `$5.00/1M`, `GET` ≈ `$0.40/1M`).

---

## 3. Testbed, Network Simulation & Why `gos3mock` Replaced Miniflare

```mermaid
flowchart LR
    LG["loadgen<br/>(closed-loop HTTP, c=160..1024)"] --> SVC["kind NodePort :30080<br/>(client Service)"]
    SVC --> P1["godo pod 1<br/>1 CPU / 2 GiB"]
    SVC --> P2["godo pod 2<br/>1 CPU / 2 GiB"]
    SVC --> P3["godo pod 3<br/>1 CPU / 2 GiB"]
    P1 <-->|"mTLS gRPC :7000<br/>peer routing (~67% hops)"| P2
    P2 <-->|"mTLS gRPC :7000"| P3
    P1 <-->|"mTLS gRPC :7000"| P3
    P1 & P2 & P3 -->|"HTTPS/HTTP2 S3 API<br/>s3_same_region netem"| S3["gos3mock (64-shard)<br/>or Miniflare R2"]
```

- **Cluster hardware:** Disposable `kind` cluster (`kindest/node` v1.37.0) with **3 `godo` pods**, each strictly capped at **`cpu: "1"`, `memory: 2Gi`, `ephemeral-storage: 11Gi`**, distributed across 3 worker nodes.
- **Simulated network profile (`s3_same_region`, seed `42`):** Log-normal delay per S3 operation fitted to target `p50`/`p95`:
  - `GET`: `p50=25ms`, `p95=45ms` (actual sampled avg across runs: **`26.4–26.7ms`**)
  - `PUT`: `p50=35ms`, `p95=95ms` (actual sampled avg across runs: **`41.8–42.2ms`**)
  - `LIST`: `p50=55ms`, `p95=140ms` (actual sampled avg across runs: **`54.7–75.5ms`**)
- **Why Miniflare couldn't measure `godo`'s true ceiling:** The repository's existing `scripts/r2` fixture runs **one single-threaded Node.js + Miniflare (`workerd`) process**, which saturates at **`~180–220 PUT/s` (`~300–440` total S3 ops/s)**. In Miniflare runs, `godo` sat at **`7%–14%` CPU** while writes queued to **`2.8–4.2s`**!
- **`gos3mock` (64-shard concurrent Go HTTPS S3 mock):** Checked into the repo at [`scripts/bench/gos3mock/main.go`](../../scripts/bench/gos3mock/main.go) (`FROM scratch` container), implementing HTTP/2, per-shard `sync.RWMutex`, exact `If-Match`/`If-None-Match` CAS ETag semantics, `ListObjectsV2` XML pagination, and identical `netem` log-normal delay sleeping **outside** shard locks. On real AWS S3 (3,500 PUT/s and 5,500 GET/s *per prefix*), storage concurrency matches `gos3mock`.

---

## 4. Benchmark Scenario Catalog

### Live 3-Pod Load-Test Scenarios (15s per stage, `s3_same_region`)

> The T1–T6/E1–E4 catalog below is the PR #45 scratch-harness catalog retained for
> the historical measurements in this report. The checked-in
> `scripts/bench/config.json` now defines modes `optimized`,
> `optimized_batched`, `write_behind`, `resilience`, `stress`,
> `stress_warm_reads`, `stress_write_behind`, and `stress_saturation`.

| ID | Workload | Distribution | Read / Write | Key Config Overrides | Ramp Stages (`target RPS`, `actors`, `concurrency`) |
| --- | --- | --- | --- | --- | --- |
| **`T1_read_heavy_s3`** | Read-heavy SaaS | `zipf (1.15)` | `90% / 10%` | `GROUP_COMMIT_WINDOW_MS=10` | `s1(500,800,192)` → `s2(1000,2000,320)` → `s3(2000,3000,512)*` → `s4_sat(max,3000,768)` |
| **`T2_mixed_saas_s3`** | Mixed SaaS | `zipf (1.15)` | `70% / 30%` | `GROUP_COMMIT_WINDOW_MS=10` | `s1(350,800,192)` → `s2(700,2000,320)` → `s3(1200,3000,512)*` → `s4_sat(max,3000,768)` |
| **`T3a_write_heavy_durable_s3`** | Write-heavy durable | `zipf (1.15)` | `20% / 80%` | `GROUP_COMMIT_WINDOW_MS=15` | `s1(300,800,192)` → `s2(600,2000,320)` → `s3_sat(max,3000,512)` |
| **`T3b_write_heavy_wb_s3`** | Write-heavy buffered | `zipf (1.15)` | `20% / 80%` | `WRITE_BEHIND_WINDOWS={"counter":"2s"}`, `MAX_DIRTY_ACTORS_PER_POD=2048` | `s1(300,800,192)` → `s2(600,2000,320)` → `s3(1200,3000,512)*` → `s4_sat(max,3000,768)` |
| **`E1_evict_static`** | Static eviction baseline (Miniflare) | `tiered` | `70% / 30%` | `EVICTION_POLICY=static`, `MAX_ACTORS_PER_POD=512`, `MAX_OPEN_DBS_PER_POD=500` | `s1(150,300,64)` → `s2(350,1000,160)` → `s3(600,2500,256)` → `s4_sat(max,4000,384)` |
| **`E2_evict_adaptive`** | Eviction under pressure | `tiered` | `70% / 30%` | `EVICTION_POLICY=adaptive`, `MAX_ACTORS_PER_POD=512`, `MAX_OPEN_DBS_PER_POD=500` | `s1(350,1000,160)` → `s2(600,2500,256)` → `s3_sat(max,4000,384)*` |
| **`E4_evict_sieve`** | Eviction comparison | `tiered` | `70% / 30%` | `EVICTION_POLICY=sieve`, `MAX_ACTORS_PER_POD=512`, `MAX_OPEN_DBS_PER_POD=500` | `s1(350,1000,160)` → `s2(600,2500,256)` → `s3_sat(max,4000,384)` |
| **`T5_uniform_mixed_s3`** | Horizontal cluster (mixed) | `uniform` | `70% / 30%` | Warm all 1,500 actors on `s1` (`warmup_s=8`) | `s1(1000,1500,320)` → `s2(2000,1500,512)` → `s3(3500,1500,768)*` → `s4_sat(max,1500,1024)` |
| **`T6_uniform_read_heavy_s3`** | Horizontal cluster (reads) | `uniform` | `90% / 10%` | Warm all 1,500 actors on `s1` (`warmup_s=8`) | `s1(1500,1500,384)` → `s2(3000,1500,640)` → `s3(5000,1500,896)*` → `s4_sat(max,1500,1024)` |

*\*8-second live `pprof` (CPU, `alloc_space`, `inuse_space`, `goroutine`) captured on pod 0.*

Historical PR #45 shared baseline env across all modes: `JOURNAL_INLINE=1`, `OPEN_FRESH=1`, `LEASE_BOUNDED_READS=1`, `ALARM_SHARDS=1`, `ALARM_REPAIR_INTERVAL_S=3600`, `ACTOR_GROWTH_RESERVE_MIB=2`, `ACTOR_RESTORE_RESERVE_MIB=16`, `IDLE_DB_CLOSE_DELAY_S=5`, `EVICTION_POLICY=adaptive` (except `E1` with `static` and `E4` with `sieve`; PR #45 also set `JOURNAL_ENABLED=1`, since removed). On `gos3mock`, `MAX_CONCURRENT_UPLOADS=128` and `MAX_REQUESTS_PER_ACTOR=512` were passed; `main @ 206a97c` ignores those two new env vars and runs with its built-in defaults (`uploads=16`, `restores=4`, `MaxRequests=128`).

### Deterministic HPA Simulation Suite (`durable/hpa_simulation_test.go`, `synctest`)

| ID | Scenario |
| --- | --- |
| **`S1`** | Scale-up `2 → 5` pods under steady hot actors (verifies forwarding rises to `~79%` without bouncing owners). |
| **`S2`** | Scale-up `3 → 6` pods with viral cold actors (verifies new actors distribute evenly across new pods, `47/90`). |
| **`S3`** | Scale-up `2 → 5` pods with bursty idle eviction (`static` reclaims across all 5 pods vs `adaptive` keeps hot actors warm with `0` restore GETs). |
| **`S4`** | Staggered scale-down `5 → 3` under load (`4a` light pod first, `4b` heavy pod). |
| **`S5`** | Simultaneous scale-down `6 → 3` (`5a` `static` vs `adaptive`) and `5b` `Drain` head-of-line blocking under slow/failing handoffs. |
| **`S6`** | Abrupt `SIGKILL` of 1 of 4 pods under load. Verifies retained ownership at crash, lease expiry, takeover of every affected actor, exact counters and zero survivor errors. |

---

## 5. Chronological Optimization Changelog

### Round 1 — Latency, Drain, Connection Pooling & SQLite Read Path (included in `8ce9b79`, `4e4fe43`)
1. **Zero-wait clean `leaseBounded` read fast-path** ([gate.go](../../actor/gate.go)): skips `GroupWindow` (`10ms`) timer and goroutine/channel allocation when `pending == nil && publishing == nil && !a.dirty.Load()`.
2. **Graceful write-behind degradation + flush jitter** ([gate.go](../../actor/gate.go), [writebehind.go](../../actor/writebehind.go)): falls back to synchronous durable commits instead of hard `429` rejections when `wb.missed` is set; adds `[0, min(500ms, window/10)]` jitter to flush timers.
3. **Two-phase `Drain`** ([manager.go](../../actor/manager.go)): releases all resident actors in parallel (32-wide) before running best-effort hottest-first handoffs (32-wide).
4. **Fresh-actor post-claim `Validate` skip** ([publisher.go](../../durable/publisher.go)): skips redundant `GET leader.json` when `head.Pos.IsZero()`.
5. **Larger S3 HTTP pool** ([client.go](../../internal/store/s3api/client.go)): `MaxIdleConns=512`, `MaxIdleConnsPerHost=256` (from `100`/`64`).
6. **SQLite `mmap_size` & read-only capture skip** ([db.go](../../internal/sqlite/db.go)): adds `PRAGMA mmap_size=4194304` (4 MiB) and skips `d.capture(dst)` on read-only turns (saves 2 FDs per read-only actor + skips WAL checksums).
7. **Cluster route cache & cold GET dedup** ([router.go](../../internal/cluster/router.go), [peer.go](../../internal/cluster/peer.go)): cap `16,384 → 65,536` with incremental eviction; skips duplicate local `Owner` GETs (`S2` `leaderGET` `-20%`).

### Round 2 — Buffer Pooling, Shallow Cloning & Configurable Concurrency (`8ce9b79`, `4e4fe43`)
1. **Shallow manifest cloning & single-alloc trailer framing** ([journal.go](../../durable/journal.go), [journal_publish.go](../../durable/journal_publish.go)): `slices.Clone(m.Journal)` instead of deep `bytes.Clone`ing immutable `rawData`; eliminated double `cloneManifest` in `publishV2Locked`.
2. **Pooled LTX encoder, decoder, compactor & WAL capture** ([restore.go](../../internal/ltxlog/restore.go), [tracker.go](../../internal/ltxlog/tracker.go), [compact.go](../../internal/ltxlog/compact.go), [wal.go](../../internal/sqlite/wal.go)): added `bufioReaderPool`, `pageBufPool`, `walBufPool`, and pooled `ltxlog.Compact` (byte-for-byte identical to `ltx.NewCompactor`).
3. **Configurable limits** ([publisher.go](../../durable/publisher.go), [`internal/config`](../../internal/config), [configuration.md](configuration.md)): `MAX_CONCURRENT_UPLOADS` (default `64`, range `1..512`, durable-only), `MAX_REQUESTS_PER_ACTOR` (server default `512`; library zero value `128`; range `16..4096`), and `durable.Config.Limits.MaxRestores` (server default `32`, explicit values capped at `256`; library default `4`).

### Round 3 — Zero-Alloc `encodeManifest`, Pooled CAS Reuse & Cached `refHash` (`d68db27`)
1. **Zero-reflection canonical v2 header serializer** ([journal.go](../../durable/journal.go)): `appendJSONReference` / `appendJSONSegRef` / `appendJSONJournalEntry` with `json.Marshal` fallback for escaped strings; verified byte-for-byte identical to `json.Marshal`.
2. **Error-safe `manifestBufPool` & single-encode `transitionEncoded`** ([journal.go](../../durable/journal.go), [journal_publish.go](../../durable/journal_publish.go), [publisher.go](../../durable/publisher.go)): reuses trial-encoded bytes for the CAS PUT when no seal/spill/release/snapshot occurs; **never** returns buffers to the pool on error or context cancellation (prevents `net/http` `writeLoop` aliasing).
3. **Value-bound `refHash`/`hashedRef` cache** ([journal.go](../../durable/journal.go)): turns `validJournal()` from `O(N²)` JSON marshal + SHA-256 across a 32-write seal cycle into `O(1)` per cached entry while keeping `validJournal()` strictly read-only and ensuring `decodeManifest()` always recomputes every hash from scratch.
4. **`uint64` overflow checks** before casting `Offset`/`Length`/`trailerLen` to `uint32` in `encodeManifestInto` and `encodeSegment`.

---

## 6. Full `gos3mock` Benchmark Comparison (`main` → Round 2 → Round 3)

Every row below ran on **3 pods × `1 CPU / 2 GiB`**, `gos3mock` (64-shard), `s3_same_region` latency, **0 restarts, 0 OOMKills, `verify=True`**.
*(Legend: `s3_sat`/`s4_sat` = unthrottled saturation stage; `3000a` = 3,000 actors; `r_p50`/`w_p50` = median read/write latency; `rssMax` = max pod RSS.)*

### Saturation Stages (Unthrottled Peak Throughput)

| Mode (`stage`) | Baseline (`main`) RPS / err / `429` | Round 2 (`71e9e1d`) RPS / err / `429` | **Round 3 (`d68db27`) RPS / err / `429`** | `BASE→R3` `p50` / `p99` | `BASE→R3` `PUT/s` | `BASE→R3` S3 / 1M |
| --- | --- | --- | --- | --- | --- | --- |
| `T1_read_heavy_s3` (`s4_sat`) | `6,404.3` / `9.74%` / `10,374` | `7,385.2` / `0.04%` / `44` | **`6,879.6` / `0.07%` / `75`** | `73.3→79.0ms` / `588→463ms` | `1,051→1,021` | `$0.89→$0.79` |
| `T2_mixed_saas_s3` (`s4_sat`) | `4,334.1` / `10.39%` / `7,538` | `5,680.8` / `0.28%` / `237` | **`5,819.2` / `0.08%` / `74`** | `128.9→101.1ms` / `572→531ms` | `1,220→1,473` | `$1.47→$1.31` |
| `T3a_write_heavy_durable_s3` (`s3_sat`) | `2,241.7` / `7.41%` / `2,692` | `2,893.0` / `0.03%` / `13` | **`3,454.4` / `0.03%` / `16`** | `196.7→122.4ms` / `574→476ms` | `1,361→1,894` | `$3.14→$2.80` |
| `T3b_write_heavy_wb_s3` (`s4_sat`) | `4,157.0` / `34.78%` / `33,265` | `5,393.2` / `1.04%` / `848` | **`5,805.0` / `1.29%` / `1,136`** | `60.7→77.2ms` / `2093→716ms` | `1,082→1,120` | `$1.36→$0.99` |
| `E2_evict_adaptive` (`s3_sat`) | `3,385.9` / `1.14%` / `586` | `4,649.2` / `1.77%` / `1,259` | **`5,602.2` / `2.10%` / `1,805`** | `61.4→47.9ms` / `475→363ms` | `1,357→2,017` | `$2.10→$1.86` |
| `E4_evict_sieve` (`s3_sat`) | `3,465.4` / `1.04%` / `548` | `4,771.0` / `1.75%` / `1,273` | **`5,393.7` / `1.90%` / `1,567`** | `84.9→49.6ms` / `416→366ms` | `1,394→1,988` | `$2.10→$1.90` |
| `T5_uniform_mixed_s3` (`s4_sat`) | `3,674.4` / `0.00%` / `0` | `7,931.6` / `0.00%` / `0` | **`9,320.8` / `0.00%` / `0`** | `104.4→94.1ms` / `1319→433ms` | `1,127→2,928` | `$1.54→$1.58` |
| `T6_uniform_read_heavy_s3` (`s4_sat`) | `9,978.3` / `0.00%` / `0` | `13,546.8` / `0.00%` / `0` | **`15,705.5` / `0.00%` / `0`** | `15.2→63.7ms` / `722→232ms` | `973→1,657` | `$0.49→$0.53` |

### Key Steady-State Stages (Latency & S3 Efficiency)

| Mode (`stage`, `target`) | Version | Ach RPS | Err % | `r_p50` | `w_p50` | `p95` / `p99` | `GET/s` | `rssMax` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `T1/s3` (`2,000 RPS`, 3000a) | `BASE` | `1,993.5` | `0.00%` | `11.09ms` | `61.7ms` | `188 / 310ms` | `441/s` | `213 MiB` |
| `T1/s3` (`2,000 RPS`, 3000a) | **`R3`** | **`1,996.7`** | `0.01%` | **`0.65ms`** | `62.2ms` | **`159 / 239ms`** | **`321/s` (-27%)** | `232 MiB` |
| `T2/s3` (`1,200 RPS`, 3000a) | `BASE` | `1,194.6` | `0.01%` | `12.92ms` | `64.1ms` | `202 / 297ms` | `317/s` | `197 MiB` |
| `T2/s3` (`1,200 RPS`, 3000a) | **`R3`** | **`1,195.4`** | **`0.00%`** | **`1.92ms`** | `63.4ms` | **`179 / 259ms`** | **`238/s` (-25%)** | `203 MiB` |
| `T3a/s2` (`600 RPS`, 2000a) | `BASE` | `597.2` | `0.00%` | `37.64ms` | `69.6ms` | `258 / 346ms` | `235/s` | `130 MiB` |
| `T3a/s2` (`600 RPS`, 2000a) | **`R3`** | **`597.1`** | **`0.00%`** | **`25.40ms`** | `70.1ms` | **`236 / 314ms`** | **`176/s` (-25%)** | `141 MiB` |
| `T3b/s3` (`1,200 RPS`, 3000a, `wb=2s`) | `BASE` | `1,199.0` | `0.00%` | `0.45ms` | `0.66ms` | `124 / 321ms` | `311/s` | `201 MiB` |
| `T3b/s3` (`1,200 RPS`, 3000a, `wb=2s`) | **`R3`** | **`1,199.1`** | `0.01%` | **`0.46ms`** | **`0.67ms`** | **`116 / 291ms`** | **`234/s` (-25%)** | `221 MiB` |
| `T5/s3` (`3,500 RPS`, 1500a uniform) | `BASE` | `3,390.7` | `0.00%` | `10.76ms` | `71.6ms` | `120 / 240ms` | `63.5/s` | `176 MiB` |
| `T5/s3` (`3,500 RPS`, 1500a uniform) | **`R3`** | **`3,495.9`** | **`0.00%`** | **`0.41ms`** | **`48.4ms`** | **`82.8 / 140ms`** | `62.5/s` | `175 MiB` |
| `T6/s3` (`5,000 RPS`, 1500a uniform) | `BASE` | `4,994.3` | `0.00%` | `10.72ms` | `49.2ms` | `49.0 / 101ms` | `23.3/s` | `170 MiB` |
| `T6/s3` (`5,000 RPS`, 1500a uniform) | **`R3`** | **`4,997.7`** | **`0.00%`** | **`0.42ms`** | **`48.6ms`** | **`48.5 / 96.4ms`** | `21.8/s` | `171 MiB` |

> [!TIP]
> Notice why **`GET/s` dropped `~25%–27%`** across every Zipf scenario from `BASE` to `R2`/`R3`: skipping the redundant post-claim `Validate` GET on fresh actors (`head.Pos.IsZero()`). And removing the `10ms` `GroupWindow` wait on clean `leaseBounded` reads cut steady-state `r_p50` from **`~11ms` → `0.41–0.65ms`**.

---

## 7. Round 1 Isolated Impact (In-Cluster Miniflare R2 Fixture)

Because Round 1 was benchmarked on the original Miniflare fixture before `gos3mock` was introduced, this table preserves the exact `Baseline → Round 1 → Round 2` progression under Miniflare (`~180–220 PUT/s` cap):

| Mode / Stage | Miniflare Baseline | Round 1 (`uploads=128`) | Round 2 (`uploads=48`, `maxReq=512`) |
| --- | --- | --- | --- |
| `T1/s1` (500 tgt, 800a) | `497.3 RPS`, `0%`, `r_p50=11.3ms` | `495.5 RPS`, `0%`, **`r_p50=2.8ms`** | `497.5 RPS`, `0%`, `r_p50=4.2ms` |
| `T1/s4_sat` | `401.2 RPS`, `11.0%` err | `461.1 RPS`, `12.15%` err | **`611.8 RPS`, `0.00%` err, `$0.86/1M`** |
| `T2/s4_sat` | `319.7 RPS`, `9.23%` err | `320.6 RPS`, `10.08%` err | **`346.3 RPS`, `0.00%` err, `$1.66/1M`** |
| `T3a/s3_sat` | `71.6 RPS`, `23.67%` err (`p50=3999ms`) | `157.1 RPS`, `5.57%` err (`p50=1843ms`) | **`147.0 RPS`, `1.21%` err (`p50=1810ms`)** |
| `T3b/s2` (600 tgt, `wb=2s`) | `236.7 RPS`, `48.62%` err (`verify=False`) | `248.0 RPS`, `1.35%` err (`verify=True`) | **`239.7 RPS`, `0.00%` err (`verify=True`)** |
| `T3b/s3` (1200 tgt, `wb=2s`) | — | **3 pods restarted** (lease starvation!) | **`166.2 RPS`, `16.31%` err, `0` restarts** |
| `E2_evict_adaptive/s3_sat` | `static: 36.4 RPS`, `94.98%` err, `$20.84/1M` | — | **`238.9 RPS`, `0.50%` err, `$3.33/1M`** |

**Lesson learned:** On single-node/throttled storage endpoints, raising `uploads` to `128` (`3×128 = 384` PUTs) starved Miniflare's event loop so lease heartbeats missed their 15s deadline. Making `MAX_CONCURRENT_UPLOADS` configurable (default `64`, `48` on Miniflare, `128` on real S3/`gos3mock`) solves both environments safely.

---

## 8. Deep `pprof` Profiling Evolution & Micro-Benchmarks

### Live `gos3mock` `pprof` Evolution (Pod 0, 8s CPU Window, Cumulative `alloc_space`)

| Profiled Stage | Version | CPU (`1 CPU` limit) | Total `alloc_space` | Goroutines | `encodeManifest` (cum) | `encoding/json/v2` (cum) |
| --- | --- | --- | --- | --- | --- | --- |
| `T1/s3` (`2,000 RPS`) | `BASE` | `45.74%` | `1,017.09 MB` | `1,508` | `243.72 MB` (`24.0%`) | `39.72 MB` (`3.9%`) |
| `T1/s3` (`2,000 RPS`) | `R2` | `42.00%` | `764.04 MB` | `1,503` | `74.92 MB` (`9.8%`) | `41.22 MB` (`5.4%`) |
| `T1/s3` (`2,000 RPS`) | **`R3`** | **`41.12%`** | **`550.35 MB` (-45.9%)** | **`1,363`** | **gone (<top 12)** | **gone (<top 12)** |
| `T2/s3` (`1,200 RPS`) | `BASE` | `39.37%` | `1,551.11 MB` | `1,397` | `590.66 MB` (`38.1%`) | `72.90 MB` (`4.7%`) |
| `T2/s3` (`1,200 RPS`) | `R2` | `36.25%` | `734.76 MB` | `1,328` | `96.58 MB` (`13.1%`) | `51.25 MB` (`7.0%`) |
| `T2/s3` (`1,200 RPS`) | **`R3`** | **`31.37%`** | **`582.22 MB` (-62.5%)** | **`1,336`** | **gone (<top 12)** | **gone (<top 12)** |
| `T3b/s3` (`1,200 RPS`, `wb=2s`) | `BASE` | `46.37%` | `1,272.92 MB` | `1,346` | `131.83 MB` (`10.4%`) | — |
| `T3b/s3` (`1,200 RPS`, `wb=2s`) | `R2` | `40.50%` | `757.50 MB` | `1,369` | `38.43 MB` (`5.1%`) | — |
| `T3b/s3` (`1,200 RPS`, `wb=2s`) | **`R3`** | **`41.25%`** | **`677.81 MB` (-46.8%)** | **`1,267`** | **gone (<top 12)** | **gone (<top 12)** |
| `E2/s3_sat` (`3.4k→5.6k RPS`) | `BASE` | `89.00%` | `2,156.57 MB` | `1,313` | `845.83 MB` (`39.2%`) | `144.41 MB` (`6.7%`) |
| `E2/s3_sat` (`4,649 RPS`) | `R2` | `97.37%` | `1,684.09 MB` | `1,418` | `310.76 MB` (`18.5%`) | `210.25 MB` (`12.5%`) |
| `E2/s3_sat` (`5,602 RPS`) | **`R3`** | **`96.86%`** | **`1,373.82 MB` (-36.3%!)** | `1,460` | **gone (<top 12)** | **gone (<top 12)** |
| `T5/s3` (`3,500 RPS`) | `BASE` | `73.74%` | `3,345.50 MB` | `1,185` | `1,405.28 MB` (`42.0%`) | `289.78 MB` (`8.7%`) |
| `T5/s3` (`3,500 RPS`) | `R2` | `62.25%` | `1,940.93 MB` | `1,083` | `450.04 MB` (`23.2%`) | `256.47 MB` (`13.2%`) |
| `T5/s3` (`3,500 RPS`) | **`R3`** | **`51.00%` (-30.8%)** | **`1,492.55 MB` (-55.4%)** | `1,185` | **gone (<top 12)** | **gone (<top 12)** |
| `T6/s3` (`5,000 RPS`) | `BASE` | `59.12%` | `2,322.19 MB` | `1,160` | `694.14 MB` (`29.9%`) | `125.31 MB` (`5.4%`) |
| `T6/s3` (`5,000 RPS`) | `R2` | `56.50%` | `1,752.97 MB` | `1,118` | `269.12 MB` (`15.4%`) | `157.00 MB` (`9.0%`) |
| `T6/s3` (`5,000 RPS`) | **`R3`** | **`50.37%` (-14.8%)** | **`1,320.17 MB` (-43.1%)** | **`1,101`** | **gone (<top 12)** | **gone (<top 12)** |

### Go Micro-Benchmarks (16-Entry Open v2 Manifest, AMD Ryzen 7 8745H)

| Benchmark | Before (`R2`) | After (`R3 / d68db27`) | Improvement |
| --- | --- | --- | --- |
| `BenchmarkEncodeManifestIntoPooledV2` | `21,738 ns/op`, `23,785 B/op`, `116 allocs/op` | **`3,122 ns/op`, `0 B/op`, `0 allocs/op`** | **7.0× faster, -100% allocs** |
| `BenchmarkEncodeManifestV2` (fresh owned slice) | `21,738 ns/op`, `23,785 B/op`, `116 allocs/op` | **`4,326 ns/op`, `9,472 B/op`, `1 alloc/op`** | **5.0× faster, -99.1% allocs** |
| `BenchmarkValidJournalV2` (cached `refHash`) | `23,003 ns/op`, `13,807 B/op`, `165 allocs/op` | **`465.8 ns/op`, `0 B/op`, `0 allocs/op`** | **49.4× faster, -100% allocs** |

### What Remains at Top of `pprof` in `R3`
- **`alloc_space`:** `net/http.Header.Clone` (`3.3%–4.2%`), `bufio.NewReaderSize` (`4.0%`), `s3.addProtocolFinalizerMiddlewares` (`3.3%`), `context.(*cancelCtx).propagateCancel` (`3.5%`), `grpc/internal/transport.(*http2Server).operateHeaders` (`2.6%–3.1%`), `slices.Clone([]journalEntry)` in `cloneManifest` (`3.0%`).
- **`CPU`:** `internal/runtime/syscall/linux.Syscall6` (`18.6%–22.1%`, kernel TCP/SQLite I/O) and `runtime.cgocall` (`12.7%–15.9%`, SQLite CGO).

---

## 9. HPA Scaling & Graceful Scale-Down Summary (`TestHPASimulation`)

All 6 deterministic `synctest` scenarios pass with `-race`:

| Scenario | Key Result |
| --- | --- |
| `S1` (`2 → 5`, steady hot) | `240/240` → `360/360` ok, `0` errors; forwarding rises `49.2% → 78.9%` with `0` unnecessary owner migrations. |
| `S2` (`3 → 6`, viral new) | `360/360` ok, `0` errors; new actors land evenly (`47/90` on new pods); `leaderGET` `-20%` vs baseline. |
| `S3` (`2 → 5`, bursty idle) | `static`: `40` restore GETs, `p99=416ms`; `adaptive`: **`0` restore GETs, `p99=41ms` (10× faster)**. |
| `S4` (`5 → 3`, staggered) | `880/880` ok, `0` errors, `p99=41ms` (`4a` light pod first). |
| `S5b` (`Drain` HoL blocking) | Actor `#33` release gap **`1,300ms → 25ms` (52×)**, handoffs OK **`8/48 → 16/48`**, 5s timeouts **`12 → 4`**, hot `p99` **`4.80s → 1.30s`**, cool `p99` **`4.88s → 1.63s`**. |
| `S6` (`SIGKILL` 1 of 4 pods) | With the corrected crash simulation, first recovery took `17.55–18.56s` across three runs with a `15s` TTL, down from `30.83–30.86s`. Contenders need a full TTL of unchanged heartbeats, and now start that wait when the peer misses a renewal, not after discovery drops it. Every affected actor advanced epoch; survivors had zero errors. The earlier `15.3s` result included graceful releases. |

---

## 10. Recommended Parameter Matrix (3 × `1 CPU / 2 GiB`, S3 Same-Region)

Shared baseline for **all** scenarios at the PR #45 commits (most values are
still built-in defaults; see [tuning guide](../guides/tuning.md)):
`JOURNAL_INLINE=1`, `LEASE_BOUNDED_READS=1`, `EVICTION_POLICY=adaptive`,
`ALARMS_ENABLED=0` *(unless actors set alarms)*,
`ACTOR_GROWTH_RESERVE_MIB=2` *(for small-turn actors only)*,
`ACTOR_RESTORE_RESERVE_MIB` unset *(auto `16 MiB` in `adaptive`)*. The runs also
set `OPEN_FRESH=1`; that setting is now removed because it is always on.

| Workload | `GROUP_COMMIT_WINDOW_MS` | `MAX_REQUESTS_PER_ACTOR` | `MAX_CONCURRENT_UPLOADS` | `WRITE_BEHIND_WINDOWS` | `MAX_ACTORS_PER_POD` / `MAX_OPEN_DBS_PER_POD` | Measured Peak (`R3`, `gos3mock`) |
| --- | --- | --- | --- | --- | --- | --- |
| **Read-heavy (90/10)** | `10` | `512` | `64`–`128` | off | `4096` / `1000` | **`6,880` Zipf / `15,705` uniform RPS (`$0.53–$0.79/1M`)** |
| **Mixed SaaS (70/30)** | `10` | `512` | `64`–`128` | off | `4096` / `1000` | **`5,819` Zipf / `9,321` uniform RPS (`$1.31–$1.58/1M`)** |
| **Write-heavy durable (20/80)** | `15` | `512` | `64`–`128` | off | `4096` / `1000` | **`3,454 RPS`, `0.03%` err, `1,894 PUT/s` (`$2.80/1M`)** |
| **Write-heavy buffered (20/80)** | `10` | `512` | `64`–`128` | `{"counter":"2s"}` | `4096` / `1000` (`MAX_DIRTY_ACTORS_PER_POD=2048`) | **`5,805 RPS`, `1.29%` err (`$0.99/1M`)** |
| **Eviction-bound / High-cardinality** | `10` | `512` | `64`–`128` | off | `512` / `500` (`EVICTION_POLICY=adaptive`) | **`5,602 RPS`, `2,017 PUT/s` (`$1.86/1M`)** |

*Use `MAX_CONCURRENT_UPLOADS=48` on single-node/local S3 emulators (like Miniflare) to prevent heartbeat starvation; use `64–128` on real AWS S3/R2/Azure Blob. Lower `MAX_REQUESTS_PER_ACTOR` to `128–256` if you prefer fast `429` shedding over tail queueing.*

---

## 11. Next Bottlenecks & Roadmap

1. **Client-side consistent-hash / sticky-session routing (Issue #33 — Shipped):** `client.Config.StickyRouting`, `STICKY_LOCAL_PLACEMENT=1`, and [`deploy/sticky-ingress.yaml`](../../deploy/sticky-ingress.yaml) are now implemented to eliminate `~67%` inter-pod gRPC forwarding hops (see [sticky routing](../guides/kubernetes.md#optional-actor-sticky-routing-rest-and-grpc)).
2. **Eliminate remaining `slices.Clone([]journalEntry)` in `durable/journal.go` (`manifest.clone()`, `~3%` of `alloc_space`):** Avoid cloning the entire journal slice header on read-only/fast paths or reuse a session-owned scratch slice.
3. **Graceful termination & pressure-aware cold placement (Issue #43 — Shipped):** `godo_pressure_score`, `x-node-saturated` spillover placement, and [`deploy/hpa.yaml`](../../deploy/hpa.yaml) (HPA v2 + KEDA + PDB templates) are now implemented.
4. **S3 SDK overhead (`s3.addProtocolFinalizerMiddlewares`, `http.Header.Clone`):** Mostly bounded by `aws-sdk-go-v2`; meaningful only above `10k+` S3 PUT/s per pod.
