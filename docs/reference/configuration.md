# Configuration & Environment Variables

Most runtime environment variables are parsed and validated centrally in `internal/config`
(split by subsystem across `config.go`, `runtime.go`, `catalog.go`, `store.go`, `actor.go`,
`eviction.go`, `storage.go`, `alarms.go`, and `diagnostics.go`). `POD_IP` and
`COUNTER_SCHEMA` are handled by `cmd/godo`; OTel variables are handled by
`internal/telemetry` and the OTel SDK. Boolean flags require strict `"0"` or `"1"`
values; out-of-range integers fail fast on startup.

Run `godo -help-config` to print the live catalog (sourced from
`internal/config/catalog.go`) with every environment variable's default, valid
range, operational meaning, and tuning guidance.

Client authorization, TLS on the client ports, `RequestTimeout`, and a custom
logger, metrics registry or tracer have no environment variables. Set them in Go
through `godo.Config`; see
[transports and authorization](../guides/transports-and-auth.md).

> **Volatile `-local` mode:** Starting `cmd/godo -local` uses an in-memory
> publisher and rejects every durable-only environment variable listed below.

## 1. Bucket & Provider Credentials

Set `BUCKET_URL` to select the object-storage backend and exclusive cluster
prefix (`godo` appends `v1/` automatically):

| Scheme | `BUCKET_URL` format | Required / optional env vars |
| --- | --- | --- |
| **Cloudflare R2** | `r2://bucket[/prefix]` | `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` |
| **Amazon S3** | `s3://bucket[/prefix]` | `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`; optional `AWS_ENDPOINT_URL_S3` (fallback `AWS_ENDPOINT_URL`), `AWS_SESSION_TOKEN`, `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` (`1`/`true`) |
| **Azure Blob** | `az://container[/prefix]` | `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_KEY` (or `AZURE_STORAGE_TOKEN`); optional `AZURE_STORAGE_SERVICE_ENDPOINT` |

## 2. Core Operator Settings (`internal/config/config.go`)

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `BUCKET_URL` | *(required in durable mode)* | `r2://`, `s3://`, `az://` | Exclusive cluster bucket and optional prefix. Rejected in `-local`. |
| `LEASE_TTL_S` | `20` | `15..60` | Node lease TTL in seconds. Must match across all pods in a cluster. |
| `GROUP_COMMIT_WINDOW_MS` | `10` | `0..20` | Wait window to batch concurrent turns into one manifest CAS PUT. |
| `IDLE_DB_CLOSE_DELAY_S` | `15` | `5..300` | Static-mode idle delay before closing an open SQLite handle (eviction is `2×`). |
| `MAX_OPEN_DBS_PER_POD` | `1000` | `500..10000` | Maximum simultaneously open SQLite DB handles per pod. |
| `COMPACTION_RATIO` | `1` | `1..4` | Trigger background snapshot compaction when tail bytes reach `ratio × snapshot`. |

## 3. Actor Runtime (`config.Runtime.Actor`)

| Env var | Default | Valid range | Durable-only | Purpose |
| --- | --- | --- | :---: | --- |
| `OPEN_FRESH` | `1` | `0 \| 1` | Yes | Defer `_do_requests` table creation until first mutation (cold reads skip baseline PUT). |
| `LEASE_BOUNDED_READS` | `1` | `0 \| 1` | Yes | Allow clean read-only groups to validate via local lease (`0` GETs) unless `RequireDurable` or alarm read. |
| `MAX_ACTORS_PER_POD` | `4096` | `256..100000` | No | Resident actor cap per pod (`actor.Options` zero value remains `256` for embedders). |
| `MAX_REQUESTS_PER_ACTOR` | `512` | `16..4096` | No | Per-actor mailbox queue depth (`actor.Options` zero value remains `128` for embedders). |
| `MAX_STREAMS_PER_POD` | `1024` | `16..100000` | No | Concurrent WebSocket/gRPC streams per pod across both owner and proxy legs (`actor.Options` zero value remains `256` for embedders). |
| `DISK_HIGH_MIB` | `0` (auto: `7168`) | `2080..1048576` | No | High-water mark in MiB for reserved/on-disk actor cache bytes (`0` uses `actor.Options` default `7 GiB`). |
| `DISK_LOW_MIB` | `0` (auto: `5/7` of high) | `1..1048575` | No | Low-water target in MiB for disk-pressure eviction. Must be strictly `<` effective `DISK_HIGH_MIB`. |
| `IDLE_EVICT_DELAY_S` | `0` (auto: `2×` idle close) | `10..86400` | No | Static-mode idle delay before releasing an actor's lease and deleting local files. Must be `>` `IDLE_DB_CLOSE_DELAY_S`. |
| `MAX_TOTAL_PENDING_MIB` | `128` | `8..4096` | No | Pod-wide queued pending request/response byte cap before shedding HTTP `429`. |
| `MAX_WAIT_MS` | `5000` | `100..60000` | No | Maximum admission/turn wait time in milliseconds before failing with overload. |
| `MAX_PENDING_AGE_S` | `30` | `1..300` | No | Maximum queued mutation age in seconds before rejecting overload. Must be `>` `GROUP_COMMIT_WINDOW_MS`. |
| `ACTIVATION_TIMEOUT_S` | `21600` | `5..21600` | No | Timeout for cold activation/restore and pre-write maintenance (`actor.Options` zero value remains `900s` for embedders); does not cap resident actor lifetime. |
| `MAX_DIRTY_ACTORS_PER_POD` | `0` (unlimited) | `>= 1` | Yes | Cap on simultaneously dirty write-behind actors per pod. |
| `ACTOR_GROWTH_RESERVE_MIB` | `32` | `2..32` | No | Per-actor SQLite growth headroom reserved on open and after checkpoint. Smaller steps limit growth in a single turn. |
| `ACTOR_RESTORE_RESERVE_MIB` | `0` (auto) | `4..1024` | No | Stage-1 disk reservation per cold restore (`0` uses `1 GiB` in `static`, `16 MiB` in non-static). |
| `WRITE_BEHIND_WINDOWS` | `""` (off) | JSON map, e.g. `{"counter":"2s"}` | Yes | Per-namespace opt-in provisional reply window. |

## 4. Eviction Policy & Pressure (`config.Runtime.Eviction`)

All eviction env vars are durable-only (rejected in `-local`).

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `EVICTION_POLICY` | `adaptive` | `static`, `adaptive` (`cost_wtinylfu`), `sieve`, `s3fifo`, `wtinylfu`, `hyperbolic`, `gdsf`, `cost_s3fifo`, `cost_wtinylfu` | Selects Tier-1/Tier-2 victim selection and dimension-routed pressure controller. |
| `EVICTION_MEM_LOW_PCT` / `EVICTION_MEM_HIGH_PCT` | `55` / `85` | `1..98` / `2..99` (`low < high`) | Container memory pressure normalization band. |
| `EVICTION_FD_LOW_PCT` / `EVICTION_FD_HIGH_PCT` | `50` / `85` | `1..98` / `2..99` (`low < high`) | Open FD / `MaxOpenDBs` pressure normalization band. |
| `EVICTION_DISK_LOW_PCT` / `EVICTION_DISK_HIGH_PCT` | `60` / `85` | `1..98` / `2..99` (`low < high`) | Disk pressure normalization band. |
| `EVICTION_SAMPLE_K` | `8` | `1..128` | Sample size for sampled policies (`gdsf`, `hyperbolic`, `cost_*`). |
| `EVICTION_MAX_CONCURRENT_RESTORES` | `0` (auto) | `1..1024` | Caps concurrent Stage-1 cold restores. In `static` the actor layer is uncapped; in non-static `0` uses `max(16, MaxOpenDBs/4)`. The server publisher also caps restores at `32` by default, or at the explicit value capped at `256`. |
| `EVICTION_ABUNDANT_EVICT_AGE_S` | `0` (auto: `3600`) | `30..86400` | Overrides the `60m` default idle eviction age floor in non-static policies when not under pressure. |

## 5. Storage Format & Compaction (`config.Runtime.Storage`)

All storage format and compaction flags are durable-only. On existing clusters
running pre-v2 binaries, keep `JOURNAL_ENABLED=0` while rolling out compatible
readers before enabling v2 writers.

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `PITR_ENABLED` | `0` | `0 \| 1` | Opt legacy/v1 writes (`JOURNAL_ENABLED=0`) into the PITR-capable format (timestamps, `.ack` receipts, 512-delta compaction barrier). In the default v2 journal mode these features are already active, so this flag has no additional effect. |
| `JOURNAL_ENABLED` | `1` | `0 \| 1` | Enable v2 binary-framed `leader.json` manifest and `.seg` sealed segments. |
| `JOURNAL_INLINE` | equals `JOURNAL_ENABLED` (`1`) | `0 \| 1` | Inline small (`<= 12 KiB` compressed) LTX deltas in the v2 manifest trailer (`1` PUT per commit). |
| `JOURNAL_IDLE_CONFIRM_MS` | `0` (auto: `2000` in v2) | `100..60000` | Delay in ms before confirming an idle v2 journal segment boundary. |
| `COMPACTION_MIN_KIB` | `0` (auto: `1024` v2 / `128` v1) | `16..1048576` | Minimum tail bytes in KiB before background compaction triggers. |
| `COMPACTION_MIN_OBJECTS` | `0` (auto: `32` v2 / off v1) | `1..10000` | Minimum delta/segment object count before compaction triggers. |
| `COMPACTION_SHARE_CAS` | `0` (auto-on in v2 journal) | `0 \| 1` | Share manifest CAS between compaction and foreground writes (always active when `JOURNAL_ENABLED=1`). |
| `MAX_CONCURRENT_UPLOADS` | `64` | `1..512` | Bounds concurrent publications per pod. One publication can stage multiple uploads in parallel. |

## 6. Alarms (`config.Runtime.Alarms`)

All alarm settings are durable-only.

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `ALARMS_ENABLED` | `0` | `0 \| 1` | Enable actor alarm handlers and background shard scanners. |
| `ALARM_SHARDS` | `16` | `1..16` | Number of active `meta/alarms/{00..0f}/` shards. Empty legacy shards are rechecked every 15 seconds during and after rollout. |
| `ALARM_REPAIR_INTERVAL_S` | `3600` | `>= 1` | Interval in seconds between shard-0 `RepairAlarms` scans. |

## 7. Diagnostics, Cluster & Examples

`PPROF_ENABLED`, `STICKY_LOCAL_PLACEMENT`, `POD_IP` and `COUNTER_SCHEMA` are
honored only by `cmd/godo -pod` (`COUNTER_SCHEMA` also requires `POD_IP` to be
set). Non-pod mode has no health listener and ignores `POD_IP` and
`COUNTER_SCHEMA`.

| Env var | Default | Purpose |
| --- | --- | --- |
| `PPROF_ENABLED` | `0` | Expose `/debug/pprof/` on the health listener (`:7000` single, `:7001` multi). |
| `STICKY_LOCAL_PLACEMENT` | `0` | Durable-only. Claim cold actors locally on the receiving pod when healthy, aligning placement with consistent-hash L7 proxies (`x-actor-key`). |
| `POD_IP` | `""` | Enables multi-replica peer routing on `:7000` (mTLS) and moves health/metrics to `:7001`. |
| `COUNTER_SCHEMA` | `1` | Example counter schema version (`1` or `2`) for rolling-upgrade testing. |
| `OTEL_SERVICE_NAME` / `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | *(unset / off)* | Optional OTLP/HTTP trace export (`OTEL_TRACES_SAMPLER` / `OTEL_TRACES_SAMPLER_ARG` also supported). |

## 8. Tuning Formulas & Rules of Thumb

- **Streams (`MAX_STREAMS_PER_POD`):** Budget `~32 KiB` steady RAM (`+ up to 256 KiB`
  queued frames per slow subscriber) and `1` FD per stream, counting both owner
  and non-sticky proxy legs. Keep `<= 8192` on `2 GiB` pods; `16384–32768` fits
  `4 GiB+` pods behind a multiplexing WebSocket gateway with sticky routing.
- **File descriptors (`MAX_OPEN_DBS_PER_POD`):** Each open SQLite writer uses
  `~5.4` FDs. Size container `ulimit -n` above
  `MAX_STREAMS_PER_POD + 6 × MAX_OPEN_DBS_PER_POD + 512`.
- **Cache disk budget (`DISK_HIGH_MIB` / `DISK_LOW_MIB`):** When `CachesImage`
  is enabled, each open writer reserves `2 × ACTOR_GROWTH_RESERVE_MIB` bytes
  (so `1000` open writers reserve `4 GiB` at `2 MiB` growth reserve, or `64 GiB`
  at `32 MiB`). Size `DISK_HIGH_MIB` below your `emptyDir` limit and keep a
  `15–30%` gap to `DISK_LOW_MIB`. Minimum is `2080 MiB` (`sqlite.MaxWorkingSet`).
- **Admission backpressure (`MAX_TOTAL_PENDING_MIB`, `MAX_WAIT_MS`, `MAX_PENDING_AGE_S`):**
  Keep `MAX_TOTAL_PENDING_MIB` around `5–15%` of pod RAM. For interactive APIs
  behind retryable gateways, lower `MAX_WAIT_MS` to `500–2000`. Keep
  `MAX_PENDING_AGE_S` strictly above `GROUP_COMMIT_WINDOW_MS` and aligned with
  the HTTP `WriteTimeout` (`35s` default).
- **Compaction (`COMPACTION_MIN_KIB`, `COMPACTION_MIN_OBJECTS`, `COMPACTION_RATIO`):**
  Lower `COMPACTION_MIN_OBJECTS` (e.g. `16`) to shorten cold-restore GET chains
  for chatty tiny actors; raise it (`64–128`) or raise `COMPACTION_RATIO` (`2–4`)
  to cut background compaction PUTs.
