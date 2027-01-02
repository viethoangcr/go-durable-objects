# Object storage and recovery

`godo` stores all durable actor state, ownership locks, and optional point-in-time recovery (PITR) history in Cloudflare R2 (`r2://`), Amazon S3 (`s3://`), or Azure Blob Storage (`az://`). You do not need an external database or consensus cluster. Local disk acts only as a disposable working cache.

New to this? [How an actor's data works](actor-data.md) explains it step by step.

> **Local mode:** Running with `-local` uses an in-memory volatile store ([quick start](../../README.md#quick-start)), loses all state on exit, and rejects durable-only environment variables.

## How `godo` stores an actor

1. **Claim:** A pod claims an actor by updating its manifest (`leader.json`) with a compare-and-swap (CAS) write and incrementing its `epoch`.
2. **Commit:** Each write batch captures changed SQLite WAL pages as a compact LTX delta (`superfly/ltx` v3). Small deltas (24 KiB or less compressed) pack inline inside `leader.json` in 1 conditional `PUT`. Larger deltas upload as separate `.ltx` objects before the manifest CAS.
3. **Seal and compact:** When the inline journal tail fills, `godo` packs it into a single immutable `.seg` object, compressed as one zstd frame, and deletes the `.ltx` objects that it packed. Background compaction periodically folds deltas into a fresh full snapshot so cold starts stay fast.
4. **Recover:** Any pod (or offline `doctl`) restores the actor by following hash-verified references from `leader.json`, never by relying on `LIST` order. Each `.seg` also lists the earlier segments that the snapshot does not cover, so a restore reads them in parallel. A pod starts reading the snapshot and the newest `.seg` during its claim, and discards them if the claim fails. It reads a snapshot of 16 MiB or more in up to 8 ranges at once.

Key terms:

- **Generation:** A random 128-bit ID isolating one lifetime of an actor (reset by `DeleteAll`).
- **Epoch:** A counter that increments on every claim or tombstone to fence stale owners.
- **TXID:** A committed LTX transaction number.

See [core concepts](../architecture.md#2-core-concepts) for the full mental model.

## Provider setup

Use one exclusive bucket prefix per cluster. `godo` appends `v1/`, checks key lengths against R2's 1,024-byte limit, and runs a startup capability probe under `meta/probes/` before opening listeners. The probe tests `LIST`, readback, conditional create and update, and tombstone behavior. Daily garbage collection deletes probe objects older than 24 hours.

| Provider | `BUCKET_URL` | Required env vars | Optional env vars |
| --- | --- | --- | --- |
| Cloudflare R2 | `r2://<bucket>[/<prefix>]` | `R2_ENDPOINT` (`https://<account-id>.r2.cloudflarestorage.com`), `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | None |
| Amazon S3 | `s3://<bucket>[/<prefix>]` | `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `AWS_ENDPOINT_URL_S3` (or fallback `AWS_ENDPOINT_URL`), `AWS_SESSION_TOKEN`, `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` |
| Azure Blob | `az://<container>[/<prefix>]` | `AZURE_STORAGE_ACCOUNT` and either `AZURE_STORAGE_KEY` or `AZURE_STORAGE_TOKEN` | `AZURE_STORAGE_SERVICE_ENDPOINT` (see [Running on Azure](azure.md) for Entra ID token hooks) |

Grant object `GET`, `LIST`, conditional `PUT`, and exact-key `DELETE` (for immutable data, alarm hints, cleanup reminders, cluster notices, startup probes, and dead-node heartbeats). Keep both metadata and history out of bucket lifecycle expiry rules, and back up the prefix independently (including `meta/schemas/`).

Use the standard storage class: S3 Standard, R2 Standard, or Azure Hot. `godo` never sets a storage class on uploads, so R2 and Azure use the bucket or account default. Infrequent-access classes charge about twice as much per write and enforce a 30-day minimum storage charge, while `leader.json` is replaced on every commit and most other objects are deleted after hours or days. S3 Standard-IA also bills every object as at least 128 KB, and most `godo` objects are smaller. Do not configure lifecycle rules that transition `godo` objects into an infrequent-access class.

Run the bundled server from the repository root (`go.work` enabled):

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo
```

## Ownership, commits, and deletion

- **Node leases and fencing (`LEASE_TTL_S`, default `20`, range `15..60`):**
  Every pod renews its random boot ID heartbeat every `TTL/6` on a separate transport (use the same TTL across all pods). A cleanly released actor can be claimed immediately. After a crash, a contender must observe an unchanged heartbeat across a full local monotonic TTL before taking over. Clustered pods start that wait as soon as a peer misses a renewal, so they can take over its actors within about 1.5 TTL of the crash. A pod that starts more than one TTL after the crash waits a full TTL from its first call for such an actor and rejects calls for it until then. Missing heartbeats fail closed, and lease expiry fences the process. Failed releases retry with 5-second attempts (up to 10-second backoff). At 256 pending release retries, lease renewal stops so peers can recover ownership.
- **Group commit and journaling (`GROUP_COMMIT_WINDOW_MS`, default `10`, range `0..20`):**
  Only the conditional `PUT` of `leader.json` commits a batch. Clean reads validate locally while the lease is live (`LEASE_BOUNDED_READS=1`), or against `leader.json` when disabled. Small deltas (24 KiB or less compressed) pack inline inside the 64 KiB `leader.json` trailer and seal into `"GSEG"` `.seg` objects, usually in the background before the trailer is full. Larger deltas (or all deltas when `JOURNAL_INLINE=0`) upload a create-only `.ltx` object first. The next seal packs those up to 1 MiB too, and the owner deletes them after the manifest CAS. So these bytes are uploaded twice: text and rows shrink a lot in the segment, but images or encrypted data do not. Explicit `429` responses get two bounded retries. Ambiguous outcomes reconcile conditionally and succeed only with positive evidence.
- **Logical deletion:** `Publisher.DeleteAll` requires a token from `Publisher.Generation` (retry only with that same token). It tombstones the current generation, and the next activation creates a fresh one. Idempotency keys, streams, and PITR never cross deletion.

## Object-storage key layout

Every object sits under `<cluster-prefix>/v1/` (`internal/store/keys.go`):

```text
<prefix>/v1/
├── meta/
│   ├── probes/<boot-id>/...                   # startup conditional-write probes (deleted after 24 h)
│   ├── nodes/<boot-id>.json                   # CAS-renewed boot heartbeat (archived 24 h after the last renewal)
│   ├── dead/<boot-id>.json                    # archived heartbeat, read only by takeovers (never deleted)
│   ├── nodes/<boot-id>.cordoned               # cold-placement exclusion (swept after 10x TTL)
│   ├── nodes/<boot-id>.draining               # advisory drain notice (swept after 10x TTL)
│   ├── schemas/<ns-hash>.json                 # append-only migration history (never deleted)
│   ├── alarms/<00..0f>/<asc-ms>/<ns-hash>/<b64-id>/<gen>-<nonce>
│   │                                          # sharded wake-hint index
│   ├── cleanup/<00..0f>/<asc-s>/<ns-hash>/<b64-id>  # cleanup reminders
│   └── do/<ns-hash>/<b64-id>/leader.json      # CAS-fenced actor manifest (binary-framed)
└── data/
    └── do/<ns-hash>/<b64-id>/<generation>/
        ├── snapshot/<desc-epoch>/<desc-txid>-<op>.ltx  (+ .idx link, optional .ack)
        ├── log/<desc-epoch>/<asc-txid>-<op>.ltx        (+ optional .ack)
        └── seg/<desc-epoch>/<asc-end-txid>-<op>.seg    # single-object sealed journal segment
```

`DeleteImmutable` permits deleting only `data/do/`, valid alarm hints, cleanup reminders, valid `.cordoned` and `.draining` notices, startup probes, and node heartbeats (which garbage collection first copies to `meta/dead/`). It never deletes `leader.json`, `meta/schemas/`, or `meta/dead/`.

### Migration history

`meta/schemas/<ns-hash>.json` records digests of every migration a namespace has committed (for example, `{"format":1,"namespace":"orders","history":["1f0c...","9ab2..."]}`). An app whose migrations conflict with this history [refuses to start](../reference/compatibility.md#sqlite-migrations).

- Written just before the first commit that uses a new migration (after the migration runs, so failing migrations are never recorded).
- Costs 1 `GET` per migrated namespace at startup, plus up to 1 `GET` and 1 `PUT` on the first commit of a new version.
- Capped at `16 KiB` (about 800 migrations per namespace; in cluster mode, all namespaces share one `16 KiB` heartbeat, which holds about 800 migrations total).

## Offline export and retention

You can export any actor's SQLite database offline with read-only bucket credentials, even when all pods are stopped:

```sh
CGO_ENABLED=1 go build -o doctl ./cmd/doctl
./doctl export counter demo -o latest.sqlite
```

`doctl` verifies every hash-bound object, LTX position, SQLite `user_version`, and `integrity_check` without running migrations, probes, or claims. Write to a fresh path on a filesystem that supports hard links. The exported database includes `_do_requests` and `_do_events`.

- **TXIDs and history:** TXIDs are decimal, generation-scoped, and align to published batch ends (grouped writes cannot be split). Latest state stays exportable indefinitely. Historical TXIDs and `--at-time` exports require [history](#history-pitr_window_days).
- **Time selection (`--at-time`) and clocks:** `--at-time` selects the last batch confirmed by the given RFC3339 timestamp (recorded by the next write, release, or debounced idle `.ack`). The `.ack` comes 2 seconds after the last save, or up to 60 seconds if saves usually come less than 40 seconds apart. Until then, an export for a time after that save fails. If the node crashes before it, the save counts from the time of the next start; `--at-txid` still selects it exactly. Keep host UTC clocks within 1 second (exporters and collectors apply a 1-second clock-skew margin). Ownership, CAS, and exact TXID matching do not depend on UTC.
- **Compaction (`COMPACTION_RATIO`, default `1`, range `1..4`):** Every 2 seconds, up to 32 workers check whether an actor's uncompacted tail has reached `COMPACTION_MIN_OBJECTS` (default `32`, or 5 objects per MiB of snapshot if larger), `max(COMPACTION_MIN_KIB, ratio * snapshot size)` of stored (compressed) bytes (default `1 MiB`), `1536` batches, or `176 MiB` before compression. Background compaction streams a folded LTX image, reads back and verifies the new snapshot and `.idx` link, and stages it (`s.prepared`) for installation by the manifest CAS of the next write or release (saving 1 `PUT`). A standalone manifest CAS runs only at the hard compaction barrier (`2048` deltas or `240 MiB`).
- **Retention garbage collection (GC):** No node scans all actors. Before an actor uploads a snapshot, and before it is deleted, `godo` writes a reminder at `meta/cleanup/{00..0f}/{asc-seconds}/{namespace-hash}/{encoded-id}`. The reminder falls due at the first UTC midnight that comes at least one hour after everything replaced by that snapshot leaves the window, so an actor adds at most about one reminder per day. Each of the 16 shards belongs to one node, which lists its shard hourly (starting one hour after boot) up to the first reminder that is not yet due and cleans up to 32 actors at a time.
  - Cleaning an actor keeps one snapshot and every delta after it. Without history, that is the snapshot in use. With history, it is the snapshot needed to restore the oldest save in the window, or an older snapshot that the owner may still build on. Later snapshots stay only if a restore needs them. GC downloads and verifies a snapshot only when an older object can be deleted.
  - Before deleting history of an ownerless actor, GC writes `leader.json` once. A node claiming the actor concurrently fails its CAS and retries.
  - If work remains for later, GC writes the next reminder before deleting the current one. After a failure, GC retries the actor the next day. Each pass logs its last failure as `retention failed`.
  - If the owner is dead, cleaning removes it from `leader.json` and then deletes the snapshots it uploaded without using. Because a node must observe an unchanged heartbeat twice to confirm an owner is dead, it checks again the next day.
  - Five failed deletes in a row stop the pass. GC requires delete permission on `data/do/`, `meta/cleanup/`, `meta/nodes/`, and `meta/probes/`. Without write permission on `meta/cleanup/`, snapshots and subsequent writes fail. One node cleans up old startup probes and dead-node heartbeats daily.
  - GC is best-effort. A change uploaded just before a node crashed can remain until the actor runs again and creates a snapshot. External backups have no physical erasure SLA.
- **Objects of quiet actors:** With history enabled, GC deletes the `.ack`, log, and segment objects of a write only after a later snapshot leaves the window. A write followed by an idle period adds one small `.ack`, so an actor with one small write every 10 minutes keeps more than 1,000 objects over a 7-day window. An actor that stops writing creates no new snapshot and keeps the objects of its last writes, up to about 2,048. Those log and segment objects are part of its current state: never delete them by hand.

### History (`PITR_WINDOW_DAYS`)

By default, an actor keeps only its newest version. As soon as a new snapshot is in use, the owner deletes the previous snapshot and the changes folded into it. To restore earlier saves, set `PITR_WINDOW_DAYS` between `1` and `30` on every node (or set `Config.Storage.Retention.PITRDays` in Go).

```sh
PITR_WINDOW_DAYS=7
./doctl export counter demo --at-time 2026-12-14T02:05:06.123Z -o monday.sqlite
./doctl export counter demo --at-txid 2 -o second.sqlite
```

Each actor records its window in `leader.json` and adopts a node's setting when that node claims it. A save stays as long as any setting that covered it promised:

| Change on day 20 | What happens |
| --- | --- |
| 7 to 10 days | Nothing more is deleted until 10 days of history accumulate on day 23. |
| 7 to 3 days | New saves keep 3 days. Older saves keep their 7-day promise, the last until day 27. |
| 0 to 7 days | History starts from day 20 onward. |
| 7 to 0 days | Same as 7 to 3: only the newest version remains from day 27 onward. |

An actor that no node claims keeps the window it already had. Its old files can stay longer if the cleaning node's setting is longer.

History keeps every change, but few snapshots. A new snapshot replaces the previous one unless the changes up to the old snapshot, since the last kept snapshot, are at least twice the size of the old snapshot. An actor whose snapshot is under 8 MiB keeps at most one snapshot per day, or one for every 16 MiB of changes. Restoring an earlier save replays at most 240 MiB of changes. Keeping history does not slow down normal actor cold starts.

### Free pages

Deleting rows leaves free pages inside the SQLite file, and every snapshot and restore copies them. Once at least 1 MiB and a quarter of the file is free, each write group returns up to 1 MiB of free pages until less than that threshold remains free.

- The shrink joins the group's own publication, so it needs no extra manifest `PUT`. It can add one object `PUT` (and its latency) if the extra pages push the group above the inline size cap.
- It runs after the writes in its own transaction. It usually takes 2 to 6 ms, or tens of milliseconds when hundreds of MiB are free. Until the group is published, its change log (about 1 MiB) counts against the actor's memory budget.
- An actor that is short of memory, or just processed a very large write, skips shrinking until a later group. If every write exceeds the WAL checkpoint limit (half of `ACTOR_GROWTH_RESERVE_MIB`, at most 8 MiB), the file does not shrink until a smaller write runs.
- Reads never shrink a file, and an idle actor keeps its free pages until its next write.
- A handler can reclaim more pages at once with `PRAGMA incremental_vacuum(N)`. Run it with `QueryContext` and read every row: SQLite frees one page per row, so `ExecContext` frees only one page.

## Current bounds

| Limit | Default | Notes |
| --- | --- | --- |
| Resident actors and open DBs | `4096` and `1000` | `MAX_ACTORS_PER_POD` and `MAX_OPEN_DBS_PER_POD` |
| Mailbox queue and concurrent streams | `512` and `1024` | `MAX_REQUESTS_PER_ACTOR` and `MAX_STREAMS_PER_POD` |
| Pending budget (per actor and per pod) | `8 MiB` and `128 MiB` | Admission budgets (not RSS); `MAX_TOTAL_PENDING_MIB` |
| Mailbox wait and pending batch age | `5s` and `30s` | `MAX_WAIT_MS` and `MAX_PENDING_AGE_S` |
| Cold activation timeout | `15m` (`900s`) | `ACTIVATION_TIMEOUT_S`; bounds cold restore and maintenance |
| Concurrent uploads and restores | `64` and `32` | `MAX_CONCURRENT_UPLOADS` and `EVICTION_MAX_CONCURRENT_RESTORES` |
| Parallel files read per restore | `64` | Read ahead in memory up to `4 MiB` per file and `64 MiB` per restore, and `256` files at once and `256 MiB` per pod; remaining files stream sequentially |
| Hard object and database ceilings | `16 MiB` batch, `1,152 MiB` snapshot, `1 GiB` SQLite | `leader.json`: `64 KiB` inline target, `80 KiB` wire cap, `128 KiB` store cap; other metadata `16 KiB` |

At 2048 deltas or 240 MiB of uncompacted tail, `godo` drains the in-flight group and runs required compaction before accepting the next write. During a storage outage at this barrier, even exact mutation retries fail until storage returns. Shutdown allows 30 seconds for pending activations to drain.

## Working-copy cache and eviction

`godo` separates closing an idle SQLite handle from releasing durable ownership:

- **Tier 1 (Hot to WarmDormant):** Closes the SQLite handle (`0` `PUT`s, freeing about 5.4 file descriptors and the growth reserve) while keeping the local file and lease (reopens in 2 to 5 ms with `0` `GET`s).
- **Tier 2 (WarmDormant to Cold):** Releases the lease (1 `PublishAndRelease` `PUT`) and deletes local files. The next request cold-restores from object storage.

Active turns, queued calls, open streams, dirty write-behind buffers, and in-flight alarms pin actors against eviction. Eviction never deletes bucket data.

- **Adaptive mode (`EVICTION_POLICY=adaptive`, the default):** Routes file descriptor, `MaxOpenDBs`, and growth-reserve pressure to Tier-1 demotion (`0` `PUT`s) and write-behind early-flush, reserving Tier-2 eviction for container RAM or actual disk pressure. Cold restores use a Stage-1 reservation (`16 MiB` auto or `lastKnownSize`, bounded by `EVICTION_MAX_CONCURRENT_RESTORES`), raised during restore when a segment header shows a larger database, followed by a Stage-2 growth reservation (`ACTOR_GROWTH_RESERVE_MIB`, default `32 MiB`).
- **Static mode (`EVICTION_POLICY=static`):** Uses fixed timers (`IDLE_DB_CLOSE_DELAY_S` default `15s`, `IDLE_EVICT_DELAY_S` default `2x` close) and `1 GiB` cold-restore reservations (doubled for the folded image).
- **Disk budget (`DISK_HIGH_MIB` and `DISK_LOW_MIB`):** On a dedicated `10 GiB` disk, defaults reserve up to `7 GiB` (`7168 MiB`) and target `5 GiB` (`5/7`) under pressure. Each open writer in durable mode reserves `4.5 * ACTOR_GROWTH_RESERVE_MIB + 3 * DB size` (covering WAL, overhead, and the folded compaction image). WAL checkpoints trigger at `min(8 MiB, step/2)`. Embedders configure these values through `Options.Cache` (`DiskHigh`, `DiskLow`, `MaxActors`, `MaxOpenDBs`, `IdleDBClose`, `IdleEvict`, `GrowthReserveBytes`, `RestoreReserveBytes`) and `Options.Eviction.Policy`. Reserve at least `3 GiB + 48 MiB` (`3120 MiB`) to host a maximum-size 1 GiB durable actor.
