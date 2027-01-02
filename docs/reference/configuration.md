# Configuration and environment variables

Most runtime environment variables are parsed and validated centrally in
`internal/config` (split by subsystem across `config.go`, `runtime.go`,
`catalog.go`, `store.go`, `actor.go`, `eviction.go`, `storage.go`, `alarms.go`,
and `diagnostics.go`). `POD_IP` and `COUNTER_SCHEMA` are handled by
`examples/cmd/godo`; OTel variables are handled by that server and the OTel SDK.
Boolean env vars require strict `"0"` or `"1"` values. The exception is
`AWS_VIRTUAL_HOSTED_STYLE_REQUEST`, which also accepts `"true"`. Out-of-range
numbers fail fast on startup (`COMPACTION_RATIO` accepts floats; all other
numeric vars require integers). For auto-sized variables marked
**`unset (auto: ...)`**, leave the variable **unset**. Passing `0` fails startup
validation.

### Minimal production config

Most deployments only need `BUCKET_URL` and provider credentials. All other
settings default to production-tuned values:

```sh
BUCKET_URL=s3://my-bucket/prod
AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
```

### Bundled server CLI flags (`examples/cmd/godo`)

| Flag | Purpose |
| --- | --- |
| `-local` | Volatile in-memory mode on loopback (loses all state on exit). |
| `-pod` | Requires durable mode. Bind all interfaces, own `/data/godo-cache`, serve HTTP `:8080` and gRPC `:9090`, and expose health/metrics (`:7000`, or `:7001` when `POD_IP` enables clustering and peer mTLS uses `:7000`). |
| `-version` | Print the binary version and exit. |
| `-help-config` | Print the live env var catalog (`internal/config/catalog.go`) plus the server-only variables, then exit. |

In your own Go binary, `godo.EnvHelp()` returns the catalog read by
`godo.ConfigFromEnv`. Client authorization, TLS on the client ports,
`RequestTimeout`, and a custom logger, metrics registry, or tracer have no
environment variables. Set them in Go through `godo.Config` (see
[transports and authorization](../guides/transports-and-auth.md)).

> **Volatile `-local` mode:** Starting `examples/cmd/godo -local`, or calling
> `godo.LocalConfigFromEnv()`, rejects every durable-only environment variable
> listed below. `LocalConfigFromEnv()` ignores all other environment variables
> and returns the fixed `godo.LocalConfig()` defaults (`GroupWindow: 2ms`,
> `128 MiB` in-memory budget). The bundled server still reads its `OTEL_*` trace
> variables before it enters local mode. The budget also holds every past
> change, which nothing compacts: 18,000 updates of a 2 KiB row use it up.
> Restart to clear it.

## 1. Bucket and provider credentials

Set `BUCKET_URL` to select the object-storage backend and exclusive cluster
prefix. `godo` appends `v1/` automatically:

| Scheme | `BUCKET_URL` format | Required / optional env vars |
| --- | --- | --- |
| **Cloudflare R2** | `r2://bucket[/prefix]` | `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` |
| **Amazon S3** | `s3://bucket[/prefix]` | `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`; optional `AWS_ENDPOINT_URL_S3` (fallback `AWS_ENDPOINT_URL`), `AWS_SESSION_TOKEN`, `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` (`1` / `true`) |
| **Azure Blob** | `az://container[/prefix]` | `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_KEY` (or `AZURE_STORAGE_TOKEN`); optional `AZURE_STORAGE_SERVICE_ENDPOINT` |

## 2. Core operator settings (`internal/config/config.go`)

| Env var | Default | Valid range | Durable-only | Purpose |
| --- | --- | --- | :---: | --- |
| `BUCKET_URL` | *(required in durable mode)* | `r2://`, `s3://`, `az://` | Yes | Exclusive cluster bucket and optional prefix. |
| `LEASE_TTL_S` | `20` | `15..60` | Yes | Node lease TTL in seconds. Must match across all pods in a cluster. |
| `GROUP_COMMIT_WINDOW_MS` | `10` | `0..20` | No | Wait window to batch concurrent turns into one manifest CAS PUT. |
| `IDLE_DB_CLOSE_DELAY_S` | `15` | `5..300` | No | Idle delay before closing an open SQLite handle. It sets the close timer in `static` and raises the idle-close floor in `adaptive` when not under pressure. The default `IDLE_EVICT_DELAY_S` is `2×` this. |
| `MAX_OPEN_DBS_PER_POD` | `1000` | `500..10000` | No | Maximum simultaneously open SQLite DB handles per pod. |
| `COMPACTION_RATIO` | `1` | `1..4` | Yes | Trigger background snapshot compaction when the stored (compressed) tail bytes reach `ratio × snapshot`. |

## 3. Actor runtime (`config.Runtime.Actor`)

| Env var | Default | Valid range | Durable-only | Purpose |
| --- | --- | --- | :---: | --- |
| `LEASE_BOUNDED_READS` | `1` | `0 \| 1` | Yes | Allow clean read-only groups to validate via local lease (`0` GETs) unless `RequireDurable` or alarm read. |
| `MAX_ACTORS_PER_POD` | `4096` | `256..100000` | No | Resident actor cap per pod. |
| `MAX_REQUESTS_PER_ACTOR` | `512` | `16..4096` | No | Per-actor mailbox queue depth. |
| `MAX_STREAMS_PER_POD` | `1024` | `16..100000` | No | Concurrent WebSocket/gRPC streams per pod across both owner and proxy legs. |
| `DISK_HIGH_MIB` | `unset` (auto: `7168`) | `2080..1048576` | No | High-water mark in MiB for reserved/on-disk actor cache bytes (leave unset for `7 GiB` default; `0` fails). |
| `DISK_LOW_MIB` | `unset` (auto: `5/7` of high) | `1..1048575` | No | Low-water target in MiB for disk-pressure eviction. Must be strictly `<` effective `DISK_HIGH_MIB`. |
| `IDLE_EVICT_DELAY_S` | `unset` (auto: `2×` idle close) | `10..86400` | No | Idle delay before releasing an actor's lease and deleting local files. It sets the eviction timer in `static` and raises the `adaptive` abundant eviction floor when `EVICTION_ABUNDANT_EVICT_AGE_S` is unset. Must be `>` `IDLE_DB_CLOSE_DELAY_S`. |
| `MAX_TOTAL_PENDING_MIB` | `128` | `8..4096` | No | Pod-wide queued pending request/response byte cap before shedding overload (`429` / `ResourceExhausted`). |
| `MAX_WAIT_MS` | `5000` | `100..60000` | No | Maximum time a call waits for admission or in the queue before failing with overload. Once the turn starts, the call waits for publication. |
| `MAX_PENDING_AGE_S` | `30` | `1..300` | No | Maximum queued mutation age in seconds before rejecting overload. Must be `>` `GROUP_COMMIT_WINDOW_MS`. |
| `ACTIVATION_TIMEOUT_S` | `900` | `5..21600` | No | Timeout for cold activation/restore and pre-write maintenance; does not cap resident actor lifetime. |
| `MAX_DIRTY_ACTORS_PER_POD` | `unset` (unlimited) | `>= 1` | Yes | Cap on simultaneously dirty write-behind actors per pod. |
| `ACTOR_GROWTH_RESERVE_MIB` | `32` | `2..32` | No | Per-actor SQLite growth headroom reserved on open and after checkpoint. Smaller steps limit growth in a single turn. |
| `ACTOR_RESTORE_RESERVE_MIB` | `unset` (auto) | `4..1024` | No | Stage-1 disk reservation per cold restore (leave unset for `1 GiB` in `static` and `16 MiB` in non-static). |
| `WRITE_BEHIND_WINDOWS` | `""` (off) | JSON map, e.g. `{"counter":"2s"}` | Yes | Per-namespace opt-in provisional reply window. |

## 4. Eviction policy & pressure (`config.Runtime.Eviction`)

All eviction env vars are durable-only (rejected in `-local`).

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `EVICTION_POLICY` | `adaptive` | `static`, `adaptive` | Selects Tier-1/Tier-2 victim selection. `adaptive` also runs the dimension-routed pressure controller. |
| `EVICTION_MEM_LOW_PCT` / `EVICTION_MEM_HIGH_PCT` | `55` / `85` | `1..98` / `2..99` (`low < high`) | Container memory pressure normalization band. |
| `EVICTION_FD_LOW_PCT` / `EVICTION_FD_HIGH_PCT` | `50` / `85` | `1..98` / `2..99` (`low < high`) | Open FD / `MaxOpenDBs` pressure normalization band. |
| `EVICTION_DISK_LOW_PCT` / `EVICTION_DISK_HIGH_PCT` | `60` / `85` | `1..98` / `2..99` (`low < high`) | Disk pressure normalization band. |
| `EVICTION_SAMPLE_K` | `8` | `1..128` | Candidates that `adaptive` compares per eviction under disk pressure. Values below `16` count as `16`. |
| `EVICTION_MAX_CONCURRENT_RESTORES` | `unset` (auto) | `1..1024` | Caps concurrent Stage-1 cold restores. When unset, `static` leaves the actor layer uncapped and `adaptive` uses `max(16, MaxOpenDBs/4)` (setting an explicit value caps both). The server publisher also caps restores at `32` by default, or at the explicit value capped at `256`. |
| `EVICTION_ABUNDANT_EVICT_AGE_S` | `unset` (auto: `3600`) | `30..86400` | Overrides the idle eviction age floor of `adaptive` when not under pressure. When unset, the floor is `max(60m, IDLE_EVICT_DELAY_S)`. |

## 5. Storage format & compaction (`config.Runtime.Storage`)

All storage and compaction settings are durable-only. Enabling history
(`PITR_WINDOW_DAYS > 0`) adds fields to actor manifests that older builds
refuse. See [compatibility](compatibility.md#storage-formats).

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `JOURNAL_INLINE` | `1` | `0 \| 1` | Inline small (`<= 24 KiB` compressed) LTX deltas in the manifest trailer after the first batch (`1` PUT per commit). Batch 1 is always external. |
| `JOURNAL_IDLE_CONFIRM_MS` | `unset` (auto: `2000`) | `100..60000` | Shortest delay in ms before an idle actor with history writes its `.ack` observation receipt. If saves usually follow each other within 40 seconds, the delay grows up to 30 times, at most 60 seconds. |
| `COMPACTION_MIN_KIB` | `unset` (auto: `1024`) | `16..1048576` | Minimum stored tail bytes in KiB before background compaction triggers. |
| `COMPACTION_MIN_OBJECTS` | `unset` (auto: `32`) | `1..10000` | Delta/segment objects that trigger compaction. Files of up to 1 MiB that the next segment takes in do not count; a node keeps about 64 MiB of them in memory for that. If more, 5 objects per MiB of snapshot are allowed instead. |
| `MAX_CONCURRENT_UPLOADS` | `64` | `1..512` | Bounds concurrent publications per pod. One publication can stage multiple uploads in parallel. |
| `PITR_WINDOW_DAYS` | `0` | `0..30` | How many days back an actor can be [restored with `doctl`](../guides/storage.md#history-pitr_window_days). `0` turns history off and keeps only the newest version. |

## 6. Alarms (`config.Runtime.Alarms`)

This setting is durable-only.

| Env var | Default | Valid range | Purpose |
| --- | --- | --- | --- |
| `ALARMS_ENABLED` | `0` | `0 \| 1` | Deliver alarms to the actors that set them. |

## 7. Diagnostics, cluster, and examples

`godo.ConfigFromEnv` reads `PPROF_ENABLED`, which only takes effect with a
health listener, and `STICKY_LOCAL_PLACEMENT`, which only applies in cluster
mode. Only the bundled server, `examples/cmd/godo`, reads the others. It has a
health listener and honors `POD_IP` only with `-pod`. It honors `COUNTER_SCHEMA`
only when `-pod` and `POD_IP` are both set.

| Env var | Default | Purpose |
| --- | --- | --- |
| `PPROF_ENABLED` | `0` | Expose `/debug/pprof/` on the health listener when one is configured (`-pod`: `:7000` single, or `:7001` with `POD_IP`). |
| `STICKY_LOCAL_PLACEMENT` | `0` | Durable-only. In cluster mode, claim cold actors locally on the receiving pod when healthy, aligning placement with consistent-hash L7 proxies (`x-actor-key`). |
| `POD_IP` | `""` | With `-pod`, enables multi-replica peer routing on `:7000` (mTLS) and moves health/metrics to `:7001`. |
| `COUNTER_SCHEMA` | `1` | Example counter schema version (`1` or `2`) for rolling-upgrade testing; read only with `-pod` and `POD_IP`. |
| `OTEL_SERVICE_NAME` / `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | *(unset / off)* | Optional OTLP/HTTP trace export (`OTEL_TRACES_SAMPLER` / `OTEL_TRACES_SAMPLER_ARG` also supported). |

## 8. Tuning formulas and rules of thumb

- **Streams (`MAX_STREAMS_PER_POD`):** Budget about `32 KiB` steady RAM (`+ up to 256 KiB`
  queued frames per slow subscriber) and `1` FD per stream, counting both owner
  and non-sticky proxy legs. Keep `<= 8192` on `2 GiB` pods; `16384 to 32768` fits
  `4 GiB+` pods behind a multiplexing WebSocket gateway with sticky routing.
- **File descriptors (`MAX_OPEN_DBS_PER_POD`):** Each open SQLite writer uses
  about `5.4` FDs. Size container `ulimit -n` above
  `MAX_STREAMS_PER_POD + 6 × MAX_OPEN_DBS_PER_POD + 512`. The `512` covers storage
  connections: with default limits, restores read at most `256` files ahead per pod, plus
  up to `2` streams for each of `32` restores, next to `64` publications. These `384`
  leave a typical margin, not a hard bound: parallel alarm uploads, compaction read-back
  and delete workers can briefly go above them.
- **Cache disk budget (`DISK_HIGH_MIB` / `DISK_LOW_MIB`):** In durable mode
  (where the publisher caches a folded compaction image, `CachesImage == true`),
  each open writer reserves `4.5 × ACTOR_GROWTH_RESERVE_MIB` plus `3 ×` its
  current SQLite size (so `1,000` open small writers reserve **`~8.8 GiB`** at a
  `2 MiB` growth step, or **`~141 GiB`** at `32 MiB`). Size `DISK_HIGH_MIB`
  below your `emptyDir` limit and keep a `15% to 30%` gap to `DISK_LOW_MIB`. Minimum
  is `2080 MiB` (`sqlite.MaxWorkingSet`), which opens actors up to about
  `645 MiB`; a full `1 GiB` actor needs `3120 MiB`.
- **Admission backpressure (`MAX_TOTAL_PENDING_MIB`, `MAX_WAIT_MS`, `MAX_PENDING_AGE_S`):**
  Keep `MAX_TOTAL_PENDING_MIB` around `5% to 15%` of pod RAM. For interactive APIs
  behind retryable gateways, lower `MAX_WAIT_MS` to `500 to 2000`. Keep
  `MAX_PENDING_AGE_S` strictly above `GROUP_COMMIT_WINDOW_MS` and aligned with
  the HTTP `WriteTimeout` (`35s` default).
- **Compaction (`COMPACTION_MIN_KIB`, `COMPACTION_MIN_OBJECTS`, `COMPACTION_RATIO`):**
  Lower `COMPACTION_MIN_OBJECTS` (for example, `16`) to shorten cold-restore GET chains
  for chatty tiny actors; raise it (`64 to 128`) or raise `COMPACTION_RATIO` (`2 to 4`)
  to cut background compaction PUTs.
