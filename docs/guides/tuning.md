# Setup, Configuration & Eviction Tuning Guide

This guide turns our measured benchmarks into concrete, copy-pasteable production
configurations for `godo` across different traffic patterns, durability rules,
latency targets, storage backends, and resource constraints.

It synthesizes two benchmark suites:

- **3-pod × `1 CPU / 2 GiB` live `s3_same_region` stress tests** (`gos3mock` +
  Miniflare, `pprof`, HPA drain simulations) — see
  [3-Pod Optimization & Profiling Report](../reference/performance-benchmarks.md).
- **8-scenario eviction simulation matrix** (`299,094` requests/policy across
  all 8 eviction algorithms) — see
  [Eviction Policies Evaluation](../rfcs/eviction-policies-comparison.md).

For exact environment-variable types, defaults, and valid ranges, see
[Configuration & Environment Variables](../reference/configuration.md).

> **Volatile `-local` mode:** Starting `examples/cmd/godo -local` rejects all
> durable-only environment variables (including `BUCKET_URL`, `JOURNAL_*`,
> `OPEN_FRESH`, `LEASE_BOUNDED_READS`, `EVICTION_*`, `WRITE_BEHIND_WINDOWS`,
> `MAX_DIRTY_ACTORS_PER_POD`, `MAX_CONCURRENT_UPLOADS`,
> `COMPACTION_MIN_KIB`, `COMPACTION_MIN_OBJECTS`,
> `STICKY_LOCAL_PLACEMENT`, `ALARMS_ENABLED`, and `ALARM_*`). Use this guide for
> durable object-storage deployments (`r2://`, `s3://`, `az://`).

---

## 1. Quick Decision Guide

```mermaid
flowchart TD
    Start["What is your primary constraint?"]
    Start -->|"Strict compliance / strong reads"| Strong["Preset G: Strong Durable<br/>LEASE_BOUNDED_READS=0<br/>EVICTION_POLICY=adaptive"]
    Start -->|"Sub-ms writes (can tolerate async window)"| WB["Preset D: Write-Behind Buffered<br/>WRITE_BEHIND_WINDOWS (counter: 2s), MAX_DIRTY_ACTORS_PER_POD=2048<br/>EVICTION_POLICY=adaptive"]
    Start -->|"Extreme DB size skew (10x-100x) on tight disk"| Skew["Preset F: Heterogeneous Size/Cost<br/>EVICTION_POLICY=gdsf<br/>ACTOR_RESTORE_RESERVE_MIB=16"]
    Start -->|"High read/mixed throughput (general SaaS)"| SaaS["Presets A/B: Balanced SaaS<br/>LEASE_BOUNDED_READS=1, JOURNAL_INLINE=1<br/>EVICTION_POLICY=adaptive"]
    Start -->|"Simpler ops + abrupt cohort phase shifts"| Simple["EVICTION_POLICY=cost_s3fifo<br/>(no sketch or decay tuning)"]
    Start -->|"Write-heavy, zero data-loss window"| Durable["Preset C: Write-Heavy Durable<br/>GROUP_COMMIT_WINDOW_MS=15<br/>EVICTION_POLICY=adaptive"]
```

---

## 2. Recommended Production Baseline (Now the Default)

These settings are **`godo`'s out-of-the-box durable server defaults** (in
`internal/config`). For 80–90% of mixed workloads with high consistency and
strict synchronous durability, you only need `BUCKET_URL` and provider
credentials—then scale horizontally by adding replicas.

| Setting | Default | Purpose & measured impact |
| --- | --- | --- |
| `JOURNAL_INLINE=1` | On | Embeds small compressed LTX deltas (`<= 12 KiB`) directly inside `leader.json` (`1` conditional PUT per commit instead of an `.ltx` PUT plus the manifest PUT). Benchmark `T6` measured **`$0.53/1M ops`**. |
| `OPEN_FRESH=1` | On | Defers creating `_do_requests` until an actor's first write, skipping baseline snapshot PUTs on cold read-only actors. |
| `LEASE_BOUNDED_READS=1` | On | Serves clean reads locally while the pod's monotonic lease is valid, skipping per-read `GET leader.json` and the `GroupWindow` wait (read-your-writes preserved). Cuts warm read `p50` from **`10.7–11.1 ms` → `0.41–0.65 ms`**. |
| `EVICTION_POLICY=adaptive` | `adaptive` | Two-tier pressure routing (`Hot → WarmDormant` at `0` PUTs, `WarmDormant → Evicted` at `1` PUT) + W-TinyLFU + disk-pressure cost-density. **`-38%` R2/S3 cost** and **`0.00%` `429`s** vs `static` in matrix; **`6.6×` higher RPS** than `static` on Miniflare `E1`/`E2`. |
| `ACTOR_GROWTH_RESERVE_MIB=32`, `ACTOR_RESTORE_RESERVE_MIB=0` (auto = `16 MiB` in `adaptive`) | `32` / auto | The growth step limits how much a turn can add to SQLite. For small counters the benchmarks used `2 MiB` to fit more open actors on disk. Smaller steps also trigger more frequent checkpoints. |
| `GROUP_COMMIT_WINDOW_MS=10` | `10` | Coalesces concurrent writes arriving within 10 ms into one manifest CAS PUT; clean `leaseBounded` reads bypass this timer. |
| `MAX_ACTORS_PER_POD=4096`, `MAX_OPEN_DBS_PER_POD=1000`, `MAX_REQUESTS_PER_ACTOR=512` | `4096` / `1000` / `512` | Balances resident capacity, FD safety (`~5.4` FDs/writer), and Skew burst absorption (`0.03%–0.08%` err at `512` vs `7.4%–10.4%` at `128`). |
| `MAX_CONCURRENT_UPLOADS=64` | `64` | Safe for real AWS S3/R2/Azure Blob (raise up to `128` for write-heavy clouds; lower to `48` on single-node emulators). |
| `WRITE_BEHIND_WINDOWS=""` | Off | Strictly synchronous conditional CAS commits by default (zero data-loss window on abrupt `SIGKILL`). |
| `ALARM_SHARDS=16`, `ALARM_REPAIR_INTERVAL_S=3600` | `16` / `3600` | Keeps all shards active across upgrades. For low alarm volume, set `ALARM_SHARDS=1` across the fleet. Empty legacy shards are rechecked for late hints after 15 s, doubling to 15 min. |
| `LEASE_TTL_S=20`, `IDLE_DB_CLOSE_DELAY_S=15` | `20` / `15` | Cluster lease TTL (must match across all pods). `IDLE_DB_CLOSE_DELAY_S` applies only when `EVICTION_POLICY=static`. |

*(Go library embedders constructing `actor.Options` or `durable.Config` directly get the same storage format and eviction policy, but [smaller limits](embedding.md#defaults-library-and-server) unless they set them.)*

---

## 3. Choosing the Right Eviction Policy (`EVICTION_POLICY`)

`godo` manages **two distinct residency tiers**:

- **Tier 1 (`Hot → WarmDormant`):** Closes an idle actor's SQLite handle while
  keeping its local file and ownership lease intact. Frees file descriptors
  (`~5.4` FDs/actor), SQLite page-cache RAM, and growth reserves at **`0` PUTs**.
  Reopening locally takes **`2–5 ms` (`0` GETs)**.
- **Tier 2 (`WarmDormant → Evicted`):** Releases the actor's lease (`1`
  `PublishAndRelease` PUT) and deletes local files. Returning later pays a
  **cold restore** (`1` claim PUT + `2–12+` GETs, `25–300+ ms`).

All non-static policies route FD / open-DB / growth-reserve pressure exclusively
to Tier 1 and container RAM / actual on-disk bytes to Tier 2, and **early-flush
dirty write-behind actors** before open DB handles starve.

### Policy Selection Matrix

| Workload / Traffic Pattern | Recommended `EVICTION_POLICY` | Evidence & Rationale |
| --- | --- | --- |
| **General production / mixed multi-tenant SaaS** | **`adaptive`** (`cost_wtinylfu`) | **#1 overall** across 8 scenarios (`74.75%` W+H hit rate, `$4.03/M` R2, `0.00%` `429`s). Handles scans, loops, memory spikes, webhook floods, and size skew with zero Achilles' heel. |
| **Simpler ops / abrupt cohort or timezone phase shifts** | **`cost_s3fifo`** | **#2 overall** (`73.42%` W+H, `$4.16/M` R2, `0.00%` `429`s). No Count-Min Sketch or decay math; adapts fast on full working-set swaps (`94.71%` on `S2`). |
| **Extreme DB size/cost skew** (tiny counters + 30–50 MiB AI/doc actors on tight disk) | **`gdsf`** | **#1 on `S3`** heterogeneous size/cost (`75.24%` W+H, `$3.45/M` R2, `31.98 ms` mean) and **#1 on `S8`** write-heavy dirty+pinned (`82.54%`). |
| **Pure follow-the-sun cohort swaps** (uniform small DBs, no cyclic loops) | **`sieve`** | **#1 on `S2`** phase shifts (`95.02%` W+H, `15.0 ms` p95), minimal memory overhead (`~48 B`/actor). Comparable to `adaptive` on high-throughput tiered `gos3mock` (`5,394` vs `5,602` RPS). |
| **Cyclic batch/reconciliation loops larger than pod capacity** | **`adaptive`** or **`wtinylfu`** | **`67.95%`** W+H hit rate on `S6` (`320` actors over `250` slots). **Avoid `static` and `sieve`** (both collapse to **`0.00%`**). |
| **One-shot webhook / payment ingestion floods (75%+ unique IDs)** | **`adaptive`** or **`cost_s3fifo`** | Filters one-hit wonders out of the main cache (`23.68%` / `23.53%` W+H on `S7`). **Avoid `hyperbolic`** (drops to **`11.15%`**, worse than `static`'s `15.25%`). |
| **Periodic polling > 30s (e.g., IoT/cron every 45s) on abundant pods** | Any non-static (**`adaptive`**) | **`90.01%`** W+H (`$5.02/M` R2) vs **`0.00%`** (`$13.99/M`) for `static`'s fixed idle timer cliff. |
| **Legacy behavior / baseline comparisons only** | `static` | Fixed timers + LRU + `1 GiB` restore reservations. Collapsed to `36.4 RPS / 94.98% 429s / $20.84/M` under Miniflare `E1` pressure. |

### Eviction Watermark & Restore Concurrency Tuning

Defaults work well for most deployments (`MEM` `55/85`, `FD` `50/85`, `DISK`
`60/85`, `EVICTION_SAMPLE_K=8`, `EVICTION_MAX_CONCURRENT_RESTORES=0` →
auto `max(16, MaxOpenDBs/4)` in non-static policies; the server publisher's
restore channel also caps concurrent restores at `32` by default and `256`
when explicitly raised). Adjust only when observing specific pressure:

- **Noisy neighbors or sharp memory spikes:** lower `EVICTION_MEM_LOW_PCT=45` /
  `EVICTION_MEM_HIGH_PCT=80` to begin Tier-2 shedding earlier before the `92%`
  hard-admission wall.
- **High-FD / small `ulimit` pods:** lower `EVICTION_FD_LOW_PCT=40` /
  `EVICTION_FD_HIGH_PCT=75` so Tier-1 demotion closes idle handles earlier
  (`0` PUTs).
- **Large actor DBs restoring concurrently:** cap `EVICTION_MAX_CONCURRENT_RESTORES`
  explicitly (e.g. `16`–`32`) so bursts of unknown-size restores do not spike
  disk or RSS before Stage-2 resizing completes.
- **Sampled policies (`gdsf`, `hyperbolic`, `cost_*`):** `EVICTION_SAMPLE_K=8`
  is a solid default; raising to `16` improves victim quality slightly on extreme
  skew (`S3`) at negligible CPU cost.

---

## 4. Durability, Consistency & Latency Trade-offs

### 4.1 Read Consistency: `LEASE_BOUNDED_READS`

| Mode | Read `p50` (S3 same-region) | Read S3 Cost | Consistency Guarantee |
| --- | --- | --- | --- |
| `LEASE_BOUNDED_READS=1` | **`0.41–0.65 ms`** | `0` GETs on warm clean actors | Bounded by local monotonic lease validity; still waits for any in-flight write on the same actor (read-your-writes). Callers needing a live storage check can still pass `RequireDurable`. |
| `LEASE_BOUNDED_READS=0` | `~26–37 ms` (+ `GroupWindow`) | `1` GET per read group | Live manifest `GET leader.json` check on every read group. Use for strict audit/compliance workloads where trusting the local lease window is unacceptable. |

### 4.2 Write Durability: Synchronous vs Write-Behind

| Mode | Write `p50` (S3 same-region) | S3 PUTs | Failure Window on Abrupt `SIGKILL` |
| --- | --- | --- | --- |
| **Synchronous durable** (`WRITE_BEHIND_WINDOWS` unset) | `48–70 ms` (S3 PUT RTT + `GroupWindow`) | `1` PUT per batch | **Zero** — `200 OK` is returned only after the conditional manifest CAS PUT commits. |
| **Write-behind** (e.g., `WRITE_BEHIND_WINDOWS='{"counter":"2s"}'`) | **`0.67 ms`** (`X-Actor-Provisional: true`) | Lower (batches across window) | **Until the manifest CAS commits.** The window sets a flush target. Slow or failed uploads can leave older provisional writes at risk beyond that window. Set `MAX_DIRTY_ACTORS_PER_POD` and handle synchronous fallback. |

> **Graceful degradation:** When a write-behind flush falls behind its deadline,
> `godo` falls back to synchronous durable commits rather than hard-rejecting
> with `429`s. Early-flush also triggers automatically under FD/dirty/memory
> pressure in non-static eviction modes.

### 4.3 Batching Window: `GROUP_COMMIT_WINDOW_MS`

| Value | Best for | Trade-off |
| --- | --- | --- |
| `0` | Single-writer actors needing lowest possible commit latency | No coalescing of concurrent writes arriving 1–5 ms apart. |
| **`10`** | General SaaS, read-heavy (`90/10`), mixed (`70/30`), write-behind | Strong batching on hot actors; clean `leaseBounded` reads bypass this timer completely. |
| **`15`–`20`** | Write-heavy synchronous durable (`20/80`) or higher-latency storage (R2 / cross-region) | Fewer S3 PUTs and lower cost; adds up to 15–20 ms to write latency. |

### 4.4 Tail Latency vs Load-Shedding: `MAX_REQUESTS_PER_ACTOR`

- **`128`–`256` (fail-fast):** Bounds per-actor queue depth and `p99` latency
  under heavy Zipf skew by shedding excess hot-actor bursts with HTTP `429`
  (good when clients retry with backoff or sit behind strict SLA timeouts).
- **`512` (burst-absorbing, recommended for `gos3mock`/S3 benchmarks):**
  Eliminates almost all `429`s on skewed workloads (`T2/s4_sat`: **`10.39%` →
  `0.08%`** error, `T1/s4_sat`: **`9.74%` → `0.07%`** error) at the cost of
  higher queued tail latency during extreme bursts.

### 4.5 Storage Concurrency & Point-in-Time Recovery

- **`MAX_CONCURRENT_UPLOADS`:**
  - **Real cloud object storage (AWS S3, R2, Azure Blob):** start at **`64`**
    (default), raise to **`64–128`** for high-concurrency write-heavy clusters.
  - **Single-node / throttled / local S3 emulators (e.g., Miniflare):** cap at
    **`48`**. Setting `128` across 3 pods (`384` concurrent PUTs) starved
    single-threaded Miniflare enough to time out lease heartbeats.
- **Point-in-time recovery:** Always on; there is no setting. `doctl export
  --at-txid` or `--at-time` reads any retained published state from the last
  seven days.
- **`COMPACTION_RATIO`:** Default `1` keeps restore chains shortest (lowest cold
  restore latency); raise to `2`–`4` only if you want fewer background
  compaction PUTs and can tolerate slightly longer cold-restore GET chains.
- **`COMPACTION_MIN_OBJECTS`:** A snapshot of more MiB than this waits for one stored
  object per MiB instead, but for at most about 350 batches or 176 MiB of them. The
  price is up to one more `GET` per MiB on a cold restore. Small batches are stored
  inside the manifest and are not objects.

### 4.6 Compressing Values

Published data is already compressed (LZ4 per 4 KiB page, zstd for small batches); the
local SQLite file is not. If a database is too large, first set
[`IdempotencyWindow`](embedding.md#idempotency-and-errors), delete old rows or split the
actor. Then consider compressing values in your handlers:

| Value | Compress it? | Why |
| --- | --- | --- |
| Under 1 KiB | No | The file shrinks, but snapshots can **grow** |
| 1 to 4 KiB of text or JSON | If the file is too large | The file shrinks; snapshots shrink less, or not at all |
| Over 4 KiB of text or JSON | Yes | Both shrink |
| Images, archives, encrypted data | No | They do not shrink |
| Anything SQL filters, indexes or reads with `json_extract` | No | SQLite cannot see inside it |

Measured once with 40,000 generated JSON documents of about 400 bytes: compressing each
one with zstd cut the file from 19.6 to 11.1 MiB, but its snapshot grew from 8.5 to
10.7 MiB. Compressed alone, 1 KiB of that JSON became 41% of its size and 16 KiB became
23%. Measure your own data before you decide.

---

## 5. Ready-to-Use Workload Presets (3 × `1 CPU / 2 GiB` Reference)

All presets assume the provider credentials from
[Configuration](../reference/configuration.md#1-bucket--provider-credentials)
and `LEASE_TTL_S=20`. Measured throughput numbers are from our **3-pod × `1 CPU / 2 GiB`
`gos3mock` (`s3_same_region`)** suite (`Round 3 / d68db27`).

| Preset | Workload | `EVICTION_POLICY` | `LEASE_BOUNDED_READS` | `GROUP_COMMIT_WINDOW_MS` | `WRITE_BEHIND_WINDOWS` | `MAX_REQUESTS_PER_ACTOR` | `MAX_CONCURRENT_UPLOADS` | `MAX_ACTORS_PER_POD` / `MAX_OPEN_DBS_PER_POD` | Measured Peak (`gos3mock`) |
| --- | --- | --- | :---: | :---: | --- | :---: | :---: | --- | --- |
| **A** | **Read-heavy SaaS (90/10)** | `adaptive` | `1` | `10` | off | `512` | `64–128` | `4096` / `1000` | `6,880` Zipf / `15,705` uniform RPS (`$0.53–$0.79/1M`) |
| **B** | **Mixed SaaS (70/30)** | `adaptive` | `1` | `10` | off | `512` | `64–128` | `4096` / `1000` | `5,819` Zipf / `9,321` uniform RPS (`$1.31–$1.58/1M`) |
| **C** | **Write-heavy durable (20/80)** | `adaptive` | `1` | `15` | off | `512` | `64–128` | `4096` / `1000` | `3,454 RPS`, `0.03%` err, `1,894 PUT/s` (`$2.80/1M`) |
| **D** | **Write-heavy buffered (20/80)** | `adaptive` | `1` | `10` | `{"counter":"2s"}` | `512` | `64–128` | `4096` / `1000` (`MAX_DIRTY_ACTORS_PER_POD=2048`) | `5,805 RPS`, `0.67 ms` p50 steady (`$0.99/1M`) |
| **E** | **High-cardinality / tight cap** | `adaptive` | `1` | `10` | off | `512` | `64–128` | `512` / `500` | `5,602 RPS`, `2,017 PUT/s` (`$1.86/1M`) |
| **F** | **Extreme DB size skew** (small + 30–50 MiB) | `gdsf` | `1` | `10` | off | `256–512` | `64–128` | sized to RAM/disk | Best on `S3` (`75.24%` W+H, `$3.45/M` R2) |
| **G** | **Strict compliance / strong reads** | `adaptive` | `0` | `10` | off | `128–256` | `64–128` | `4096` / `1000` | Live manifest GET per read; zero provisional window; PITR history is always kept |
| **H** | **Webhook / one-shot flood (75%+ unique)** | `adaptive` or `cost_s3fifo` | `1` | `10` | off (`OPEN_FRESH=1`) | `256` | `64–128` | `4096` / `1000` | Protects hot core (`23.7%` W+H vs `11.2%` `hyperbolic`) |
| **I** | **Real-time chat / high-stream gateway** | `adaptive` | `1` | `10` | off (`ACTOR_GROWTH_RESERVE_MIB=2`) | `512` | `64–128` | `16384` / `2500` (`MAX_STREAMS_PER_POD=32768`, `DISK_HIGH_MIB=32768`, `MAX_TOTAL_PENDING_MIB=256`) | Multiplexes room fan-out via stateless WS gateways; size pod RAM (`4 GiB+`), `emptyDir`, and `nofile` accordingly |

> **Preset B (Mixed SaaS 70/30)** uses the server defaults for the settings in
> the table. The measured runs used `ACTOR_GROWTH_RESERVE_MIB=2`,
> `ALARM_SHARDS=1` and `MAX_CONCURRENT_UPLOADS=128`. Check these settings
> against your write sizes, alarm volume and storage capacity before adopting them.
>
> **Preset I (Real-time chat / high-stream gateway):** `MAX_STREAMS_PER_POD`
> defaults to `1024` on `godo` (`256` in library `actor.Options`). For high-fan-out
> chatrooms, pair a stateless WebSocket gateway tier with sticky routing and raise
> `MAX_STREAMS_PER_POD`, `DISK_HIGH_MIB`, and `MAX_TOTAL_PENDING_MIB` together
> (see `godo -help-config` for exact formulas).

---

## 6. Sizing, Capacity Planning & Scaling Signals

- **Memory headroom:** In our 3-pod × `1 CPU / 2 GiB` `gos3mock` runs, peak RSS
  was only **`171–232 MiB`** in steady state (`1.2k–5k RPS`) and **`212–445 MiB`**
  at unthrottled saturation (`3.4k–15.7k RPS`). Leave generous OS page-cache
  headroom for SQLite files (e.g. `1 CPU / 2 GiB` is well-balanced for small
  actors; increase RAM when actors hold large multi-MiB DBs or high
  `MAX_ACTORS_PER_POD`).
- **CPU headroom:** On fast object storage, `godo` reaches real CPU saturation
  around **`50%–97%` of 1 core per pod** at `3.5k–5.6k RPS` (dominated by kernel
  TCP/SQLite `Syscall6` and CGO SQLite turns). Scale horizontally by adding pods
  when pod CPU approaches `60%–70%` or before container memory nears `80%`.
- **File descriptors & `MAX_OPEN_DBS_PER_POD`:** Each open SQLite writer uses
  `~5.4` FDs (read-only actors save 2 FDs by skipping WAL/SHM opens). Keep
  `MAX_OPEN_DBS_PER_POD` comfortably below `ulimit -n / 6`.
- **Multi-pod routing & Kubernetes:** On 3+ pods behind a plain round-robin
  Service, `~67%` of requests forward one hop over mTLS gRPC (rising to `~79%`
  on 5 pods). For hot-actor workloads, prefer sticky-session / consistent-hash
  ingress routing when available (tracked in Issue #33). Use `PodDisruptionBudget`
  and graceful `SIGTERM` drain (two-phase `DrainErr` releases all actors in
  parallel before handing off the hottest ones; see
  [Kubernetes deployment](kubernetes.md)).

---

## 7. Symptom → Fix Quick Troubleshooting

| Symptom | Likely Cause | Fix |
| --- | --- | --- |
| Warm read `p50` stuck at `~11 ms` | `LEASE_BOUNDED_READS=0` or old binary waiting on `GroupWindow` | Set `LEASE_BOUNDED_READS=1` (and ensure current release with zero-wait read fast-path). |
| Frequent HTTP `429` on hot actors under bursts | `MAX_REQUESTS_PER_ACTOR=128` shedding skewed Zipf bursts | Raise `MAX_REQUESTS_PER_ACTOR=256–512` (accepts queueing delay) or reduce skew / shard hot actors. |
| Massive `429`s (`>50%`) when actors exceed `MAX_ACTORS_PER_POD` | `EVICTION_POLICY=static` timer/reservation exhaustion | Switch to `EVICTION_POLICY=adaptive`, `ACTOR_GROWTH_RESERVE_MIB=2`, `ACTOR_RESTORE_RESERVE_MIB=16`. |
| Pods restart (lease self-fence) during write bursts | `MAX_CONCURRENT_UPLOADS` overwhelming a single-node/throttled store | Lower `MAX_CONCURRENT_UPLOADS` (e.g., `48` or `32`) so lease heartbeats are never starved. |
| `429`s under heavy write-behind traffic | Dirty actors pinning `MaxOpenDBs` handles | Switch to `EVICTION_POLICY=adaptive` (enables early-flush) and set `MAX_DIRTY_ACTORS_PER_POD` (e.g. `1024–2048`). |
| High S3 `GET` bill on read-heavy workloads | `LEASE_BOUNDED_READS=0` or cold-restore thrashing | Enable `LEASE_BOUNDED_READS=1` + `EVICTION_POLICY=adaptive` (and verify `OPEN_FRESH=1`). |
| High S3 `PUT` bill on small mutations | `JOURNAL_INLINE=0` stores every delta as a separate object | Set `JOURNAL_INLINE=1` (the default). |
| High S3 `LIST` bill while idle | Too many alarm shards polling | Set `ALARM_SHARDS=1` and `ALARM_REPAIR_INTERVAL_S=3600` when alarms are unused or low-volume. |
| Cyclic actors hit `0%` warm cache | `EVICTION_POLICY=static` or `sieve` on loop > capacity | Switch to `EVICTION_POLICY=adaptive` (or `wtinylfu`). |
| One-shot webhook floods evict hot actors | `EVICTION_POLICY=hyperbolic` or `static` | Switch to `EVICTION_POLICY=adaptive` or `cost_s3fifo`. |
| High write `p99` under Zipf skew | Single-actor write serialization behind S3 PUT RTT | Enable `GROUP_COMMIT_WINDOW_MS=10–15`; consider opt-in `WRITE_BEHIND_WINDOWS` if provisional replies are acceptable; shard ultra-hot actors. |
| `X cannot be used with -local` on startup | Durable-only env var set with `-local` | Remove durable-only vars or run in durable mode with `BUCKET_URL`. |
