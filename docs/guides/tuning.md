# Setup, Configuration & Eviction Tuning

For most production workloads, **`godo`'s built-in durable defaults are already
the right starting point**—you only need `BUCKET_URL` and provider credentials,
then scale by adding pods. Tune individual settings below only when your
workload has strict audit reads, ultra-low write latency, extreme DB size skew,
or high stream fan-out.

- Full env var reference: [Configuration](../reference/configuration.md) (or run
  `godo -help-config` / `docker run --rm ghcr.io/viethoangcr/go-durable-objects:<version> -help-config`).
- Underlying benchmark data:
  [3-Pod Optimization & Profiling Report](../reference/performance-benchmarks.md)
  and [Eviction Policies Evaluation](../rfcs/eviction-policies-comparison.md).

> **Local mode (`-local`):** Rejects durable-only variables and uses fixed
> in-memory settings. This guide applies to durable object-storage deployments
> (`r2://`, `s3://`, `az://`).

## 1. Quick decision guide

```mermaid
flowchart TD
    Start["What is your primary goal?"]
    Start -->|"General SaaS / mixed reads & writes"| SaaS["Balanced Default (Presets A/B)<br/>Use defaults (adaptive + lease-bounded reads)"]
    Start -->|"Strict compliance / live storage check per read"| Strong["Strict Durable (Preset G)<br/>LEASE_BOUNDED_READS=0"]
    Start -->|"Sub-ms writes (async flush window OK)"| WB["Write-Behind (Preset D)<br/>WRITE_BEHIND_WINDOWS + MAX_DIRTY_ACTORS_PER_POD=2048"]
    Start -->|"Write-heavy, zero data-loss window"| Durable["Write-Heavy Durable (Preset C)<br/>GROUP_COMMIT_WINDOW_MS=15"]
    Start -->|"Extreme DB size skew (10x-100x) on tight disk"| Skew["Size-Skewed (Preset F)<br/>EVICTION_POLICY=gdsf"]
    Start -->|"Abrupt cohort shifts / simpler eviction"| Simple["Cohort Shifts<br/>EVICTION_POLICY=cost_s3fifo"]
```

## 2. Out-of-the-box durable defaults

These defaults apply automatically via `godo.ConfigFromEnv()` (and the server
image). Go embedders constructing zero-value `actor.Options` / `durable.Config`
by hand get the same storage format and `adaptive` eviction policy, but
[smaller limits](embedding.md#defaults-library-and-server).

| Setting | Default | What it does |
| --- | --- | --- |
| `JOURNAL_INLINE` | `1` | Packs small deltas (`<= 24 KiB` compressed) inside `leader.json` (`1` PUT per commit instead of `2`). |
| `OPEN_FRESH` | `1` | Skips creating `_do_requests` until an actor's first write (cold reads do 0 baseline PUTs). |
| `LEASE_BOUNDED_READS` | `1` | Serves warm clean reads locally while the node lease is valid (`0` GETs, `~0.5 ms` p50 vs `~11+ ms` remote). |
| `EVICTION_POLICY` | `adaptive` | Two-tier pressure-aware eviction (`cost_wtinylfu`): closes idle handles at `0` PUTs before cold-evicting actors. |
| `GROUP_COMMIT_WINDOW_MS` | `10` | Coalesces concurrent writes within `10 ms` into one manifest CAS PUT (clean reads bypass it). |
| `MAX_ACTORS_PER_POD` / `MAX_OPEN_DBS_PER_POD` | `4096` / `1000` | Caps resident actors and open SQLite handles (`~5.4` FDs per open writer). |
| `MAX_REQUESTS_PER_ACTOR` | `512` | Per-actor queue depth before returning HTTP `429`. |
| `MAX_CONCURRENT_UPLOADS` | `64` | Bounds concurrent object-store writes per pod (`64–128` for cloud; `<= 48` for local emulators). |
| `ACTOR_GROWTH_RESERVE_MIB` / `ACTOR_RESTORE_RESERVE_MIB` | `32` / unset (`16 MiB` auto) | Per-writer SQLite growth headroom and Stage-1 cold-restore reserve. |
| `WRITE_BEHIND_WINDOWS` | unset (off) | Strict synchronous durability (zero data-loss window on crash). |
| `LEASE_TTL_S` | `20` | Cluster lease duration (must match across all pods). |

## 3. Choosing an eviction policy (`EVICTION_POLICY`)

`godo` uses **two eviction tiers**:

- **Tier 1 (`Hot → WarmDormant`):** Closes an idle actor's SQLite handle while
  keeping its local file and lease (`0` PUTs, `~2–5 ms` local reopen, `0` GETs).
- **Tier 2 (`WarmDormant → Cold`):** Releases the lease (`1` PUT) and deletes
  local files; next access cold-restores from object storage (`25–300+ ms`).

All non-static policies route FD and open-DB pressure to Tier 1 and container
RAM / actual disk pressure to Tier 2, and early-flush dirty write-behind actors
before handles starve. *(Below, **W+H** = warm + hot local cache hit rate across
the 8-scenario eviction simulation.)*

| Workload pattern | Recommended `EVICTION_POLICY` | Why |
| --- | --- | --- |
| **General SaaS / mixed traffic** | **`adaptive`** (`cost_wtinylfu`) | #1 overall (`74.75%` W+H, `0%` 429s); handles scans, cyclic loops, spikes, and size skew. |
| **Abrupt timezone/cohort shifts (simpler ops)** | **`cost_s3fifo`** | #2 overall (`73.42%` W+H); fast cohort adaptation without frequency-sketch tuning. |
| **Extreme DB size skew** (tiny counters + 30–50 MiB DBs) | **`gdsf`** | #1 on heterogeneous size/cost skew (`75.24%` W+H) and write-heavy dirty+pinned workloads (`82.54%`). |
| **Pure uniform cohort swaps (no cyclic loops)** | **`sieve`** | Lowest metadata overhead (`~48 B`/actor), top hit rate on pure cohort swaps (`95.02%`). |
| **Cyclic batch loops larger than pod capacity** | **`adaptive`** or **`wtinylfu`** | Keeps `68%` W+H where `static` and `sieve` collapse to `0%`. |
| **One-shot webhook / ingestion floods** | **`adaptive`** or **`cost_s3fifo`** | Filters one-hit wonders out of the main cache; avoid `hyperbolic` and `static`. |
| **Legacy fixed-timer behavior** | `static` | Not recommended for production (fixed idle timers + `1 GiB` restore reserves). |

**Watermark tips:** Defaults (`MEM 55/85`, `FD 50/85`, `DISK 60/85`,
`EVICTION_SAMPLE_K=8`, `EVICTION_MAX_CONCURRENT_RESTORES` unset → auto
`max(16, MaxOpenDBs/4)`) suit most clusters. Lower `EVICTION_MEM_LOW_PCT=45` /
`HIGH_PCT=80` on noisy-neighbor hosts, lower `EVICTION_FD_LOW_PCT=40` /
`HIGH_PCT=75` on tight `ulimit` pods, and set `EVICTION_MAX_CONCURRENT_RESTORES`
explicitly (`16–32`) if many large DBs restore simultaneously. *(Leave unset for
auto; passing `0` fails startup validation.)*

## 4. Key trade-offs

- **Read consistency (`LEASE_BOUNDED_READS`):** `1` (default) gives `~0.4–0.7 ms`
  warm reads with `0` GETs while preserving read-your-writes (and callers can
  still opt into `RequireDurable` per method). Set `0` for strict audit/compliance
  workloads needing a live `GET leader.json` on every read (`~26–37 ms`).
- **Write durability (`WRITE_BEHIND_WINDOWS`):** Unset (default) guarantees zero
  lost acknowledged writes (`48–70 ms` p50 on same-region S3). Opt-in
  write-behind (e.g. `{"counter":"2s"}`) cuts steady writes to `<1 ms`
  (`X-Actor-Provisional: true`), trading a crash loss window until the manifest
  CAS commits; always pair with `MAX_DIRTY_ACTORS_PER_POD`. Falling behind
  degrades gracefully to synchronous commits rather than hard-rejecting.
- **Write coalescing (`GROUP_COMMIT_WINDOW_MS`):** `0` for lowest single-writer
  latency; `10` (default) for mixed SaaS; `15–20` for write-heavy durable or
  higher-RTT storage (R2/cross-region).
- **Queue depth (`MAX_REQUESTS_PER_ACTOR`):** `128–256` fails fast (`429`) to
  bound p99 latency under hot-actor spikes; `512` (default) absorbs skewed
  bursts with near-zero `429`s at higher tail latency.
- **Storage concurrency (`MAX_CONCURRENT_UPLOADS`):** `64–128` for cloud object
  stores; cap at `32–48` against local/single-node emulators so lease heartbeats
  never starve.
- **Compaction (`COMPACTION_RATIO` & `COMPACTION_MIN_OBJECTS`):** Default ratio
  `1` keeps cold restores fastest; raise to `2–4` to trade slightly longer
  cold-restore chains for fewer compaction PUTs. A snapshot larger than
  `COMPACTION_MIN_OBJECTS` MiB waits for 1 stored object per MiB instead (capped
  at ~350 batches or `176 MiB`; inline manifest batches do not count as
  objects). PITR (7-day history) is always enabled.

### Compressing values in handlers

Published data is already compressed (LZ4 per 4 KiB page, zstd for small
batches), but the local SQLite file is not. If an actor grows large, first set
[`IdempotencyWindow`](embedding.md#idempotency-and-errors), delete old rows, or
split the actor; then consider compressing large values in handlers:

| Value | Compress? | Why |
| --- | --- | --- |
| Under `1 KiB` | No | Local file shrinks, but snapshots can **grow** |
| `1–4 KiB` text or JSON | If file is too large | Local file shrinks; snapshots shrink less or not at all |
| Over `4 KiB` text or JSON | Yes | Both shrink |
| Images, archives, encrypted data | No | Already incompressible |
| Fields queried/indexed by SQL or `json_extract` | No | SQLite cannot inspect compressed bytes |

Measured on 40,000 ~400-byte JSON rows, per-value zstd shrank the local file
from `19.6` to `11.1 MiB` while the snapshot grew from `8.5` to `10.7 MiB`
(whereas `1 KiB` compressed to 41% and `16 KiB` to 23%). Measure your own data
before enabling it.

## 5. Copy-pasteable presets (3 × `1 CPU / 2 GiB` reference)

### Minimal balanced SaaS (Presets A & B — just the defaults)

```sh
BUCKET_URL=s3://my-bucket/prod
AWS_REGION=us-east-1
# Optional: raise MAX_CONCURRENT_UPLOADS=128 on cloud S3/R2 for write bursts.
# For small actors only (e.g. counters/chat), ACTOR_GROWTH_RESERVE_MIB=2 fits more open DBs.
```

### Strict compliance / strong reads (Preset G)

```sh
BUCKET_URL=s3://my-bucket/prod
LEASE_BOUNDED_READS=0
MAX_REQUESTS_PER_ACTOR=256
```

### Write-behind buffered (Preset D — sub-ms provisional writes)

```sh
BUCKET_URL=s3://my-bucket/prod
WRITE_BEHIND_WINDOWS='{"counter":"2s"}'
MAX_DIRTY_ACTORS_PER_POD=2048
```

### Full preset matrix

Measured peaks are from 3 × `1 CPU / 2 GiB` pods on `gos3mock` (`s3_same_region`):

| Preset | Workload | Overrides from defaults | Measured reference |
| --- | --- | --- | --- |
| **A / B** | Read-heavy (90/10) / Mixed SaaS (70/30) | *(Defaults; benchmarks also used `MAX_CONCURRENT_UPLOADS=128`, `ACTOR_GROWTH_RESERVE_MIB=2`, `ALARM_SHARDS=1`)* | `5.8k–15.7k RPS` (`$0.53–$1.58/1M`) |
| **C** | Write-heavy durable (20/80) | `GROUP_COMMIT_WINDOW_MS=15`, `MAX_CONCURRENT_UPLOADS=128` | `3,454 RPS`, `0.03%` err (`$2.80/1M`) |
| **D** | Write-heavy buffered (20/80) | `WRITE_BEHIND_WINDOWS='{"counter":"2s"}'`, `MAX_DIRTY_ACTORS_PER_POD=2048` | `5,805 RPS`, `0.67 ms` p50 (`$0.99/1M`) |
| **E** | High-cardinality / tight cap | `MAX_ACTORS_PER_POD=512`, `MAX_OPEN_DBS_PER_POD=500` | `5,602 RPS` (`$1.86/1M`) |
| **F** | Extreme DB size skew | `EVICTION_POLICY=gdsf` | `75.24%` W+H (`$3.45/1M` R2 sim) |
| **G** | Strict compliance | `LEASE_BOUNDED_READS=0`, `MAX_REQUESTS_PER_ACTOR=256` | Live manifest GET per read |
| **H** | One-shot webhook flood | `EVICTION_POLICY=adaptive` (or `cost_s3fifo`), `MAX_REQUESTS_PER_ACTOR=256` | Protects hot core from scans |
| **I** | High-stream chat gateway (`4 GiB+` pods) | `ACTOR_GROWTH_RESERVE_MIB=2`, `MAX_ACTORS_PER_POD=16384`, `MAX_OPEN_DBS_PER_POD=2500`, `MAX_STREAMS_PER_POD=32768`, `DISK_HIGH_MIB=32768`, `MAX_TOTAL_PENDING_MIB=256`, `STICKY_LOCAL_PLACEMENT=1` | Pair with stateless WS gateway + sticky proxy |

## 6. Capacity planning & scaling

- **RAM:** Steady-state RSS on `1 CPU / 2 GiB` small-actor pods was `171–232 MiB`
  (`212–445 MiB` at saturation). Leave OS page-cache headroom for SQLite; scale
  RAM up when actors hold multi-MiB DBs or high stream counts.
- **CPU:** Scale horizontally before pods exceed `60–70%` CPU or `80%` memory
  (see [HPA / KEDA](kubernetes.md#autoscaling-hpa-v2--keda--pressure-aware-spillover)).
- **File descriptors:** Keep `MAX_OPEN_DBS_PER_POD` well below
  `(ulimit -n - MAX_STREAMS_PER_POD) / 6` (`~5.4` FDs per open writer).
- **Sticky routing:** Behind plain round-robin on 3+ pods, `(N - 1) / N` calls
  forward one mTLS hop. Enable `STICKY_LOCAL_PLACEMENT=1` with `x-actor-key`
  consistent-hash ingress
  ([sticky routing](kubernetes.md#optional-actor-sticky-routing-rest--grpc) and
  [`deploy/sticky-ingress.yaml`](../../deploy/sticky-ingress.yaml)) for hot or
  stream-heavy workloads.

## 7. Troubleshooting

| Symptom | Likely Cause | Fix |
| --- | --- | --- |
| Warm read `p50` stuck at `~11 ms` | `LEASE_BOUNDED_READS=0` or old binary | Set `LEASE_BOUNDED_READS=1`. |
| Frequent HTTP `429` on hot actors | `MAX_REQUESTS_PER_ACTOR` too low for bursts | Raise to `256–512`, or shard ultra-hot actors. |
| Heavy `429`s (`>50%`) above `MAX_ACTORS_PER_POD` | `EVICTION_POLICY=static` timer/reserve exhaustion | Use `EVICTION_POLICY=adaptive` (auto `16 MiB` restore reserve); lower `ACTOR_GROWTH_RESERVE_MIB` (e.g. `2–4`) only if your actors have small single-turn writes. |
| Pods self-fence during write bursts | `MAX_CONCURRENT_UPLOADS` starving storage/heartbeats | Lower `MAX_CONCURRENT_UPLOADS` (e.g. `32–48` on emulators or throttled stores). |
| `429`s under write-behind traffic | Dirty actors pinning open DB handles | Use `EVICTION_POLICY=adaptive` (auto early-flush) and set `MAX_DIRTY_ACTORS_PER_POD` (e.g. `1024–2048`). |
| High S3 `GET` bill on reads | `LEASE_BOUNDED_READS=0` or cold-restore thrashing | Ensure `LEASE_BOUNDED_READS=1`, `OPEN_FRESH=1`, and `EVICTION_POLICY=adaptive`. |
| High S3 `PUT` bill on small writes | `JOURNAL_INLINE=0` | Leave `JOURNAL_INLINE=1` (default). |
| High S3 `LIST` bill while idle | Alarm shards polling unnecessarily | If alarms are unused, keep `ALARMS_ENABLED=0` (default). If low-volume, set `ALARM_SHARDS=1` across the fleet (`ALARM_REPAIR_INTERVAL_S=3600` is already the default). |
| Cyclic batch actors hit `0%` cache | `EVICTION_POLICY=static` or `sieve` | Switch to `EVICTION_POLICY=adaptive` or `wtinylfu`. |
| One-shot floods evict hot actors | `EVICTION_POLICY=hyperbolic` or `static` | Switch to `EVICTION_POLICY=adaptive` or `cost_s3fifo`. |
| High write `p99` under hot-actor skew | Per-actor serialization behind S3 PUT RTT | Set `GROUP_COMMIT_WINDOW_MS=10–15`, consider `WRITE_BEHIND_WINDOWS`, or shard the hot actor. |
| `<VAR> cannot be used with -local` | Durable-only env var set with `-local` | Remove durable-only vars or run with `BUCKET_URL`. |
