# Configuration & Environment Variables

All runtime settings are parsed and validated centrally in `internal/config`
(`config.go` and `runtime.go`). Boolean flags require strict `"0"` or `"1"`
values; out-of-range integers fail fast on startup.

> **Volatile `-local` mode:** Starting `cmd/godo -local` uses an in-memory
> publisher and rejects every durable-only environment variable listed below.

## 1. Bucket & Provider Credentials

Set `BUCKET_URL` to select the object-storage backend and exclusive cluster
prefix (`godo` appends `v1/` automatically):

| Scheme | `BUCKET_URL` format | Required / optional env vars |
| --- | --- | --- |
| **Cloudflare R2** | `r2://bucket[/prefix]` | `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` |
| **Amazon S3** | `s3://bucket[/prefix]` | `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`; optional `AWS_ENDPOINT_URL_S3` (or `AWS_ENDPOINT_URL`), `AWS_SESSION_TOKEN`, `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` (`1`/`true`) |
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
| `EVICTION_MAX_CONCURRENT_RESTORES` | `0` (auto) | `1..1024` | Caps concurrent Stage-1 cold restores (`0` = `max(16, MaxOpenDBs/4)` in non-static, unlimited in `static`). |

## 5. Storage Format (`config.Runtime.Storage`)

All storage format flags are durable-only. On existing clusters running
pre-v2 binaries, keep `JOURNAL_ENABLED=0` while rolling out compatible readers
before enabling v2 writers.

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `PITR_ENABLED` | `0` | `0 \| 1` | Enable 7-day point-in-time recovery timestamps, `.ack` receipts, and 512-delta compaction barrier. |
| `JOURNAL_ENABLED` | `1` | `0 \| 1` | Enable v2 binary-framed `leader.json` manifest and `.seg` sealed segments. |
| `JOURNAL_INLINE` | equals `JOURNAL_ENABLED` (`1`) | `0 \| 1` | Inline small (`<= 12 KiB` compressed) LTX deltas in the v2 manifest trailer (`1` PUT per commit). |
| `MAX_CONCURRENT_UPLOADS` | `64` | `1..512` | Bounds concurrent publications per pod. One publication can stage multiple uploads in parallel. |

## 6. Alarms (`config.Runtime.Alarms`)

All alarm settings are durable-only.

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `ALARMS_ENABLED` | `0` | `0 \| 1` | Enable actor alarm handlers and background shard scanners. |
| `ALARM_SHARDS` | `16` | `1..16` | Number of active `meta/alarms/{00..0f}/` shards. Empty legacy shards are rechecked every 15 seconds during and after rollout. |
| `ALARM_REPAIR_INTERVAL_S` | `3600` | `>= 1` | Interval in seconds between shard-0 `RepairAlarms` scans. |

## 7. Diagnostics, Cluster & Examples

| Env var | Default | Purpose |
| --- | --- | --- |
| `PPROF_ENABLED` | `0` | Expose `/debug/pprof/` on the health listener (`:7000` single, `:7001` multi). |
| `POD_IP` | `""` | Enables multi-replica peer routing on `:7000` (mTLS) and moves health/metrics to `:7001`. |
| `COUNTER_SCHEMA` | `1` | Example counter schema version (`1` or `2`) for rolling-upgrade testing. |
| `OTEL_SERVICE_NAME` / `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | *(unset / off)* | Optional OTLP/HTTP trace export (`OTEL_TRACES_SAMPLER` / `OTEL_TRACES_SAMPLER_ARG` also supported). |
