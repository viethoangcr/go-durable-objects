# Setup, configuration, and eviction tuning

For most production workloads, `godo`'s built-in durable defaults are already the right starting point. Set `BUCKET_URL` and provider credentials, then scale by adding pods. Tune individual settings below only when your workload needs live storage verification on every read, sub-millisecond buffered writes, extreme database size skew, or high stream fan-out.

- Full environment variable reference: [configuration](../reference/configuration.md), or run `godo -help-config` (`docker run --rm ghcr.io/viethoangcr/go-durable-objects:<version> -help-config`).
- Underlying benchmark data: [3-pod optimization and profiling report](../reference/performance-benchmarks.md) and [eviction policies evaluation](../rfcs/eviction-policies-comparison.md).

> **Local mode (`-local`):** Rejects durable-only variables and uses fixed in-memory settings. This guide applies to durable object-storage deployments (`r2://`, `s3://`, and `az://`).

## 1. Quick decision guide

```mermaid
flowchart TD
    Start["What is your primary goal?"]
    Start -->|"General SaaS / mixed reads & writes"| SaaS["Balanced Default (Presets A and B)<br/>Use defaults (adaptive + lease-bounded reads)"]
    Start -->|"Strict compliance / live storage check per read"| Strong["Strict Durable (Preset G)<br/>LEASE_BOUNDED_READS=0"]
    Start -->|"Sub-ms writes (async flush window OK)"| WB["Write-Behind (Preset D)<br/>WRITE_BEHIND_WINDOWS + MAX_DIRTY_ACTORS_PER_POD=2048"]
    Start -->|"Write-heavy, zero data-loss window"| Durable["Write-Heavy Durable (Preset C)<br/>GROUP_COMMIT_WINDOW_MS=15"]
```

## 2. Out-of-the-box durable defaults

These defaults apply automatically when you use `godo.ConfigFromEnv()` or the server image. Go embedders building zero-value `actor.Options` or `durable.Config` structs by hand receive [the same defaults](embedding.md#defaults-library-and-server).

| Setting | Default | What it does |
| --- | --- | --- |
| `JOURNAL_INLINE` | `1` | Packs small deltas (24 KiB or less compressed) inside `leader.json` (1 `PUT` per commit instead of 2). |
| `LEASE_BOUNDED_READS` | `1` | Serves warm clean reads locally while the node lease is live (0 `GET`s, about 0.5 ms p50 compared to 11 ms or more remote). |
| `EVICTION_POLICY` | `adaptive` | Two-tier pressure-aware eviction that closes idle handles at 0 `PUT`s before cold-evicting actors. |
| `GROUP_COMMIT_WINDOW_MS` | `10` | Coalesces concurrent writes within 10 ms into one manifest CAS `PUT` (clean reads bypass it). |
| `MAX_ACTORS_PER_POD` and `MAX_OPEN_DBS_PER_POD` | `4096` and `1000` | Caps resident actors and open SQLite handles (about 5.4 file descriptors per open writer). |
| `MAX_REQUESTS_PER_ACTOR` | `512` | Per-actor queue depth before returning HTTP `429`. |
| `MAX_CONCURRENT_UPLOADS` | `64` | Bounds concurrent object-store writes per pod (64 to 128 for cloud stores, 48 or less for local emulators). |
| `ACTOR_GROWTH_RESERVE_MIB` and `ACTOR_RESTORE_RESERVE_MIB` | `32` and unset (16 MiB auto) | Per-writer SQLite growth headroom and Stage-1 cold-restore reserve. |
| `WRITE_BEHIND_WINDOWS` | unset (off) | Strict synchronous durability (zero data-loss window on crash). |
| `LEASE_TTL_S` | `20` | Cluster lease duration (must match across all pods). |

## 3. Eviction (`EVICTION_POLICY`)

`godo` uses two eviction tiers:

- **Tier 1 (Hot to WarmDormant):** Closes an idle actor's SQLite handle while keeping its local file and lease (0 `PUT`s, reopens locally in 2 to 5 ms with 0 `GET`s).
- **Tier 2 (WarmDormant to Cold):** Releases the lease (1 `PUT`) and deletes local files. The next access cold-restores from object storage (25 to 300 ms or more).

Keep the default policy, `adaptive`. It routes file descriptor and open-database pressure to Tier 1 and container RAM or actual disk pressure to Tier 2. It also early-flushes dirty write-behind actors before handles starve. `static` evicts on fixed idle timers or when actor slots or disk run out, and reserves 1 GiB of disk per restore. Do not use `static` in production.

Averages over the 8-scenario eviction simulation (W+H is the combined warm and hot local cache hit rate):

| Policy | W+H | HTTP `429` | R2 cost per 1M requests |
| --- | --- | --- | --- |
| `adaptive` | `74.75%` | `0%` | `$4.03` |
| `static` | `47.70%` | `2.03%` | `$6.50` |

**Watermark tips:** Defaults (`MEM 55/85`, `FD 50/85`, `DISK 60/85`, `EVICTION_SAMPLE_K=8`, and `EVICTION_MAX_CONCURRENT_RESTORES` unset for automatic `max(16, MaxOpenDBs/4)`) suit most clusters. Lower `EVICTION_MEM_LOW_PCT=45` and `EVICTION_MEM_HIGH_PCT=80` on noisy-neighbor hosts. Lower `EVICTION_FD_LOW_PCT=40` and `EVICTION_FD_HIGH_PCT=75` on pods with tight `ulimit` caps. Set `EVICTION_MAX_CONCURRENT_RESTORES` explicitly (16 to 32) if many large databases restore at once. Leave it unset for automatic sizing; passing `0` fails startup validation.

## 4. Key trade-offs

- **Read consistency (`LEASE_BOUNDED_READS`):** `1` (default) gives 0.4 to 0.7 ms warm reads with 0 `GET`s while preserving read-your-writes. Callers can still require live verification per method with `RequireDurable`. Set `0` for strict audit or compliance workloads that need a live `GET leader.json` on every read (about 26 to 37 ms).
- **Write durability (`WRITE_BEHIND_WINDOWS`):** Unset (default) guarantees zero lost acknowledged writes (48 to 70 ms p50 on same-region S3). Opt-in write-behind (for example, `{"counter":"2s"}`) cuts steady writes to under 1 ms (`X-Actor-Provisional: true`), trading a crash loss window until the manifest CAS commits. Always pair it with `MAX_DIRTY_ACTORS_PER_POD`. Falling behind degrades to synchronous commits rather than hard-rejecting.
- **Write coalescing (`GROUP_COMMIT_WINDOW_MS`):** Set `0` for the lowest single-writer latency, `10` (default) for mixed SaaS, or `15` to `20` for write-heavy durable workloads or higher-RTT storage (such as R2 or cross-region S3).
- **Queue depth (`MAX_REQUESTS_PER_ACTOR`):** Set `128` to `256` to fail fast (`429`) and bound p99 latency under hot-actor spikes. Keep `512` (default) to absorb skewed bursts with near-zero `429` responses at higher tail latency.
- **Storage concurrency (`MAX_CONCURRENT_UPLOADS`):** Set `64` to `128` for cloud object stores. Cap at `32` to `48` against local or single-node emulators so lease heartbeats never starve.
- **Compaction (`COMPACTION_RATIO` and `COMPACTION_MIN_OBJECTS`):** Default ratio `1` keeps cold restores fastest. Raise it to `2` through `4` to trade slightly longer cold-restore chains for fewer compaction `PUT`s. If 5 stored objects per MiB of snapshot are more than `COMPACTION_MIN_OBJECTS`, compaction waits for those instead (capped at about 1,500 batches or 176 MiB; inline manifest batches do not count as objects).
- **History (`PITR_WINDOW_DAYS`):** `0` (default) keeps only the newest version. Set `1` to `30` to [restore earlier saves](storage.md#history-pitr_window_days). Keeping history costs extra storage and one small `PUT` each time an actor goes idle after writes.

### Compressing values in handlers

Published data is already compressed (LZ4 per 4 KiB page and zstd for small batches), while the local SQLite file is not. If an actor grows large, first check that [`IdempotencyWindow`](embedding.md#how-long-to-keep-keys) is not negative or too long, delete old rows, or split the actor. Only then consider compressing large values in handlers:

| Value | Compress? | Why |
| --- | --- | --- |
| Under `1 KiB` | No | Local file shrinks, but snapshots can grow. |
| `1` to `4 KiB` text or JSON | Only if file is too large | Local file shrinks; snapshots shrink less or not at all. |
| Over `4 KiB` text or JSON | Yes | Both local file and snapshots shrink. |
| Images, archives, encrypted data | No | Already incompressible. |
| Fields queried or indexed by SQL or `json_extract` | No | SQLite cannot inspect compressed bytes. |

Measured on 40,000 JSON rows of about 400 bytes each, per-value zstd shrank the local file from 19.6 to 11.1 MiB while the snapshot grew from 8.5 to 10.7 MiB. By contrast, 1 KiB values compressed to 41% and 16 KiB values to 23%. Measure your own data before enabling handler compression.

## 5. Copy-pasteable presets (3 pods of 1 CPU and 2 GiB RAM)

### Minimal balanced SaaS (Presets A and B, defaults)

```sh
BUCKET_URL=s3://my-bucket/prod
AWS_REGION=us-east-1
# Optional: raise MAX_CONCURRENT_UPLOADS=128 on cloud S3 or R2 for write bursts.
# For small actors only (such as counters or chat), ACTOR_GROWTH_RESERVE_MIB=2 fits more open DBs.
```

### Strict compliance and strong reads (Preset G)

```sh
BUCKET_URL=s3://my-bucket/prod
LEASE_BOUNDED_READS=0
MAX_REQUESTS_PER_ACTOR=256
```

### Write-behind buffered (Preset D, sub-millisecond provisional writes)

```sh
BUCKET_URL=s3://my-bucket/prod
WRITE_BEHIND_WINDOWS='{"counter":"2s"}'
MAX_DIRTY_ACTORS_PER_POD=2048
```

### Full preset matrix

Measured peaks come from 3 pods (1 CPU and 2 GiB RAM each) running against `gos3mock` (`s3_same_region`):

| Preset | Workload | Overrides from defaults | Measured reference |
| --- | --- | --- | --- |
| A and B | Read-heavy (90/10) and mixed SaaS (70/30) | Defaults (benchmarks also used `MAX_CONCURRENT_UPLOADS=128`, `ACTOR_GROWTH_RESERVE_MIB=2`) | `5.8k` to `15.7k RPS` (`$0.53` to `$1.58` per 1M ops) |
| C | Write-heavy durable (20/80) | `GROUP_COMMIT_WINDOW_MS=15`, `MAX_CONCURRENT_UPLOADS=128` | `3,454 RPS`, `0.03%` err (`$2.80` per 1M ops) |
| D | Write-heavy buffered (20/80) | `WRITE_BEHIND_WINDOWS='{"counter":"2s"}'`, `MAX_DIRTY_ACTORS_PER_POD=2048` | `5,805 RPS`, `0.67 ms` p50 (`$0.99` per 1M ops) |
| E | High-cardinality with tight cap | `MAX_ACTORS_PER_POD=512`, `MAX_OPEN_DBS_PER_POD=500` | `5,602 RPS` (`$1.86` per 1M ops) |
| F | Extreme DB size skew | Defaults | `72.99%` W+H (simulation) |
| G | Strict compliance | `LEASE_BOUNDED_READS=0`, `MAX_REQUESTS_PER_ACTOR=256` | Live manifest `GET` per read |
| H | One-shot webhook flood | `MAX_REQUESTS_PER_ACTOR=256` | Protects hot core from scans |
| I | High-stream chat gateway (4 GiB+ pods) | `ACTOR_GROWTH_RESERVE_MIB=2`, `MAX_ACTORS_PER_POD=16384`, `MAX_OPEN_DBS_PER_POD=2500`, `MAX_STREAMS_PER_POD=32768`, `DISK_HIGH_MIB=32768`, `MAX_TOTAL_PENDING_MIB=256`, `STICKY_LOCAL_PLACEMENT=1` | Pair with stateless WebSocket gateway and sticky proxy |

## 6. Capacity planning and scaling

- **RAM:** Steady-state RSS on small-actor pods (1 CPU, 2 GiB) was 171 to 232 MiB (212 to 445 MiB at saturation). Leave OS page-cache headroom for SQLite. Scale RAM up when actors hold multi-MiB databases or high stream counts.
- **CPU:** Scale horizontally before pods exceed 60% to 70% CPU or 80% memory (see [HPA and KEDA autoscaling](kubernetes.md#autoscaling-hpa-v2-and-keda-and-pressure-aware-spillover)).
- **File descriptors:** Keep `MAX_OPEN_DBS_PER_POD` well below `(ulimit -n - MAX_STREAMS_PER_POD) / 6` (about 5.4 file descriptors per open writer).
- **Sticky routing:** Behind plain round-robin on 3 or more pods, `(N - 1) / N` calls forward one mTLS hop. Enable `STICKY_LOCAL_PLACEMENT=1` with `x-actor-key` consistent-hash ingress ([sticky routing](kubernetes.md#optional-actor-sticky-routing-rest-and-grpc) and [`deploy/sticky-ingress.yaml`](../../deploy/sticky-ingress.yaml)) for hot or stream-heavy workloads.

## 7. Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| Warm read `p50` stuck around 11 ms | `LEASE_BOUNDED_READS=0` or an older binary | Set `LEASE_BOUNDED_READS=1`. |
| Frequent HTTP `429` on hot actors | `MAX_REQUESTS_PER_ACTOR` too low for bursts | Raise it to `256` or `512`, or shard ultra-hot actors. |
| Heavy `429`s (>50%) above `MAX_ACTORS_PER_POD` | `EVICTION_POLICY=static` timer or reserve exhaustion | Use `EVICTION_POLICY=adaptive` (automatic 16 MiB restore reserve). Lower `ACTOR_GROWTH_RESERVE_MIB` (for example, `2` to `4`) only if your actors have small single-turn writes. |
| Pods self-fence during write bursts | `MAX_CONCURRENT_UPLOADS` starving storage or heartbeats | Lower `MAX_CONCURRENT_UPLOADS` (for example, `32` to `48` on emulators or throttled stores). |
| `429`s under write-behind traffic | Dirty actors pinning open DB handles | Use `EVICTION_POLICY=adaptive` (automatic early-flush) and set `MAX_DIRTY_ACTORS_PER_POD` (for example, `1024` to `2048`). |
| High S3 `GET` bill on reads | `LEASE_BOUNDED_READS=0` or cold-restore thrashing | Ensure `LEASE_BOUNDED_READS=1` and `EVICTION_POLICY=adaptive`. |
| High S3 `PUT` bill on small writes | `JOURNAL_INLINE=0` | Leave `JOURNAL_INLINE=1` (default). |
| `LIST` requests while idle | In a cluster, each node lists heartbeats every `LEASE_TTL_S / 6`. A cluster also makes 384 `LIST` calls a day for cleanup and, with alarms enabled, 4,608 for alarms. | Run fewer nodes. Keep `ALARMS_ENABLED=0` (default) if no actor sets alarms. |
| Cyclic batch actors hit 0% cache | `EVICTION_POLICY=static` | Switch to `EVICTION_POLICY=adaptive`. |
| One-shot floods evict hot actors | `EVICTION_POLICY=static` | Switch to `EVICTION_POLICY=adaptive`. |
| High write `p99` under hot-actor skew | Per-actor serialization behind S3 `PUT` RTT | Set `GROUP_COMMIT_WINDOW_MS` to `10` or `15`, consider `WRITE_BEHIND_WINDOWS`, or shard the hot actor. |
| `<VAR> cannot be used with -local` | Durable-only env var set with `-local` | Remove durable-only variables or run with `BUCKET_URL`. |
