# Object Storage & Recovery

`godo` stores all durable actor state, ownership locks, and optional
point-in-time recovery (PITR) history in **Cloudflare R2 (`r2://`)**, **Amazon S3
(`s3://`)**, or **Azure Blob Storage (`az://`)**. No external database or
consensus cluster is needed; local disk is a disposable working cache.

New to this? [How an Actor's Data Works](actor-data.md) explains it step by step.

> **Local mode:** Running with `-local` uses an in-memory volatile store
> ([quick start](../../README.md#quick-start)), loses all state on exit, and
> rejects durable-only env vars.

## How `godo` stores an actor

1. **Claim:** A pod claims an actor by updating its manifest (`leader.json`) via
   Compare-And-Swap (CAS) and increments its `epoch`.
2. **Commit:** Each write batch captures changed SQLite WAL pages as a compact
   LTX delta (`superfly/ltx` v3). Small deltas (`<= 24 KiB` compressed) pack
   inline inside `leader.json` (**1 conditional PUT**); larger deltas upload as
   separate `.ltx` objects before the manifest CAS.
3. **Seal & compact:** When the inline journal tail fills, it seals into a
   single immutable `.seg` object. Background compaction periodically folds
   deltas into a fresh full snapshot so cold starts stay fast.
4. **Recover:** Any pod (or offline `doctl`) restores the actor by following
   hash-verified references from `leader.json`—never `LIST` order. Each `.seg`
   also lists the earlier ones that the snapshot does not cover, so a restore
   reads them at the same time. A pod starts to read the snapshot and the newest
   `.seg` during its claim, and throws them away if the claim fails.

Key terms: a **generation** is a random 128-bit ID isolating one lifetime of an
actor (reset by `DeleteAll`); an **epoch** increments on every claim/tombstone
to fence stale owners; a **TXID** is a committed LTX transaction number. See
[architecture](../architecture.md#2-core-concepts).

## Provider setup

Use **one exclusive bucket prefix per cluster**. `godo` appends `v1/`, checks
key lengths against R2's 1,024-byte limit, and runs a startup capability probe
under `meta/probes/` (testing `LIST`, readback, conditional create/update, and
tombstone semantics) before opening listeners. Daily GC deletes probe objects
older than 24 hours.

| Provider | `BUCKET_URL` | Required env vars | Optional env vars |
| --- | --- | --- | --- |
| **Cloudflare R2** | `r2://<bucket>[/<prefix>]` | `R2_ENDPOINT` (`https://<account-id>.r2.cloudflarestorage.com`), `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | — |
| **Amazon S3** | `s3://<bucket>[/<prefix>]` | `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `AWS_ENDPOINT_URL_S3` (or fallback `AWS_ENDPOINT_URL`), `AWS_SESSION_TOKEN`, `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` |
| **Azure Blob** | `az://<container>[/<prefix>]` | `AZURE_STORAGE_ACCOUNT` + `AZURE_STORAGE_KEY` or `AZURE_STORAGE_TOKEN` | `AZURE_STORAGE_SERVICE_ENDPOINT` (see [Running on Azure](azure.md) for Entra ID token hooks) |

Grant object `GET`, `LIST`, conditional `PUT`, and exact-key `DELETE` (for
immutable data, alarm hints, cleanup reminders, cluster notices, startup probes and the
heartbeats of dead nodes). Keep **both metadata and history** out of bucket lifecycle expiry rules, and back up the prefix independently (including
`meta/schemas/`).

Use the standard storage class: S3 Standard, R2 Standard or Azure Hot. `godo`
never sets one, so R2 and Azure use the default of the bucket or account.
Classes for infrequent access charge about twice as much per write and bill at
least 30 days, but `leader.json` is replaced on every commit and most other
objects are deleted after hours or days. S3 Standard-IA also bills every object as at least
128 KB, and most `godo` objects are smaller. Do not add lifecycle rules that
move objects to such a class.

Run the bundled server from the repository root (`go.work` enabled):

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo
```

## Ownership, commits & deletion

- **Node leases & fencing (`LEASE_TTL_S`, default `20`, range `15..60`):**
  Every pod renews its random boot ID heartbeat every `TTL/6` on a separate
  transport (use the same TTL across all pods). A cleanly released actor can be
  claimed immediately; after a crash, a contender must observe an unchanged
  heartbeat across a full local monotonic TTL before taking over. Clustered pods
  start that wait when a peer misses a renewal, so they can take its actors over
  within about 1.5 TTL of the crash. A pod that starts more than one TTL after the
  crash waits a full TTL from its first call for such an actor, and rejects calls
  for it until then. Missing heartbeats fail closed; lease expiry fences the
  process. Failed releases retry with 5 s attempts (up to 10 s backoff); at 256
  pending release retries, lease renewal stops so peers can recover ownership.
- **Group commit & journaling (`GROUP_COMMIT_WINDOW_MS`, default `10`, range `0..20`):**
  Only the conditional `PUT` of `leader.json` commits a batch. Clean reads
  validate locally while the lease is valid (`LEASE_BOUNDED_READS=1`), or
  against `leader.json` when disabled. Small deltas (`<= 24 KiB` compressed)
  inline in the 64 KiB `leader.json` trailer and seal into `"GSEG"` `.seg`
  objects when full; larger deltas (or all deltas when `JOURNAL_INLINE=0`) write
  a create-only `.ltx` object first. Explicit `429`s get two bounded retries;
  ambiguous outcomes reconcile conditionally and succeed only with positive
  evidence.
- **Logical deletion:** `Publisher.DeleteAll` requires a token from
  `Publisher.Generation` (retry only with that same token). It tombstones the
  current generation; the next activation creates a fresh one. Idempotency keys,
  streams, and PITR never cross deletion.

## Object-storage key layout

Every object sits under `<cluster-prefix>/v1/` (`internal/store/keys.go`):

```text
<prefix>/v1/
├── meta/
│   ├── probes/<boot-id>/...                   # startup conditional-write probes (deleted after 24 h)
│   ├── nodes/<boot-id>.json                   # CAS-renewed boot heartbeat (archived 24 h after the last renewal)
│   ├── dead/<boot-id>.json                    # archived heartbeat, read only by takeovers (never deleted)
│   ├── nodes/<boot-id>.cordoned               # cold-placement exclusion (swept after 10×TTL)
│   ├── nodes/<boot-id>.draining               # advisory drain notice (swept after 10×TTL)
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

`DeleteImmutable` permits deleting **only** `data/do/`, valid alarm hints, cleanup reminders,
valid `.cordoned` / `.draining` notices, startup probes, and node heartbeats, which GC
first copies to `meta/dead/`—never `leader.json`, `meta/schemas/`, or `meta/dead/`.

### Migration history

`meta/schemas/<ns-hash>.json` records digests of every migration a namespace has
committed (e.g. `{"format":1,"namespace":"orders","history":["1f0c…","9ab2…"]}`).
An app whose migrations conflict with it
[refuses to start](../reference/compatibility.md#sqlite-migrations).

- Written just before the first commit that uses a new migration (after it runs,
  so failing migrations are never recorded).
- Costs 1 `GET` per migrated namespace at startup, plus up to 1 `GET` + 1 `PUT`
  on the first commit of a new version.
- Capped at `16 KiB` (~800 migrations per namespace; in cluster mode, all
  namespaces share one `16 KiB` heartbeat, ~800 migrations total).

## Offline export and retention

Export any actor's SQLite database offline with read-only bucket credentials,
even when all pods are stopped:

```sh
CGO_ENABLED=1 go build -o doctl ./cmd/doctl
./doctl export counter demo -o latest.sqlite
```

`doctl` verifies every hash-bound object, LTX position, SQLite `user_version`,
and `integrity_check` without running migrations, probes, or claims. Write to a
fresh path on a filesystem supporting hard links; output includes `_do_requests`
and `_do_events`.

- **TXIDs & history:** TXIDs are decimal, generation-scoped, and align
  to published batch ends (grouped writes cannot be split). Latest state stays
  exportable indefinitely; historical TXIDs and `--at-time` need
  [history](#history-pitr_window_days).
- **Time selection (`--at-time`) & clocks:** Selects the last batch **confirmed
  by** the given RFC3339 time (recorded by the next write, release, or debounced
  idle `.ack`). Keep host UTC clocks within **1 second** (exporters and
  collectors apply a 1 s clock-skew margin). Ownership, CAS, and exact TXID
  matching do not depend on UTC.
- **Compaction (`COMPACTION_RATIO`, default `1`, range `1..4`):** Every 2 s, up
  to 32 workers check whether an actor's tail has reached
  `COMPACTION_MIN_OBJECTS` (default `32`, or 1 object per MiB of snapshot if
  more), `max(COMPACTION_MIN_KIB, ratio × snapshot size)` (default `1 MiB`),
  `352` batches, or `176 MiB`. Background compaction streams a folded LTX image,
  reads back and verifies the new snapshot + `.idx`, and stages it (`s.prepared`)
  to be installed by the manifest CAS of the **next write** or release (saving 1 PUT). A
  standalone manifest CAS runs only at the hard compaction barrier (`512` deltas
  or `240 MiB`).
- **Retention GC:** No node looks at all actors. Before an actor uploads a snapshot, and
  before it is deleted, a **reminder** is written:
  `meta/cleanup/{00..0f}/{asc-seconds}/{namespace-hash}/{encoded-id}`. It falls due at the
  first midnight (UTC) that comes at least an hour after everything that the snapshot
  replaces has left the window, so an actor adds about one a day at most. Each of the 16 shards belongs to one node, which lists it
  hourly, first one hour after boot, up to the first reminder that is not due, and cleans up
  to 32 actors at a time.
  - Cleaning an actor keeps one snapshot and every delta after it. Without history, it is
    the snapshot in use. With history, it is the one from which the oldest save in the window
    is restored, or an older one that the owner may still build on. Later snapshots stay
    only if a restore needs them. Snapshots are downloaded and
    verified only when there is an older object to delete.
  - Before it deletes history of an actor without an owner, GC writes `leader.json` once. A
    node that is just taking over the actor then fails to claim it and tries again.
  - If something is left for later, the next reminder is written before this one is deleted.
    After a failure, the actor is tried again the next day. Each pass logs its last
    failure as `retention failed`.
  - If the owner is dead, cleaning removes it from `leader.json`, and then deletes the
    snapshots that it uploaded and never used. A node has to look twice to know that an
    owner is dead, so it looks again the next day.
  - Five failed deletes in a row stop the pass. GC needs delete permission on `data/do/`,
    `meta/cleanup/`, `meta/nodes/` and `meta/probes/`. Without permission to write to
    `meta/cleanup/`, snapshots, and later writes, fail. One node removes what startup probes
    and dead nodes left behind, daily.
  - GC is best-effort. A change that a node uploaded just before it died can stay until the
    actor is used again and makes a snapshot. External backups have no physical erasure SLA.
- **Objects of quiet actors:** With history, GC deletes the `.ack`, log and segment objects of a
  write only once a later snapshot has left the window. A write followed by an idle
  period adds one small `.ack`, so an actor with one small write every 10 minutes
  keeps more than 1,000 with a window of 7 days. An actor that stops writing makes no new snapshot, and
  keeps those of its last writes, up to a few hundred. Its log and segment objects
  are part of its current state: never delete them by hand.

### History (`PITR_WINDOW_DAYS`)

By default, an actor keeps **only its newest version**. As soon as a new snapshot is in use,
the owner deletes the one before it and the changes that it contains. To restore earlier
saves, set `PITR_WINDOW_DAYS` to `1`–`30` on every node. In Go, set
`Config.Storage.Retention.PITRDays`.

```sh
PITR_WINDOW_DAYS=7
./doctl export counter demo --at-time 2026-12-14T02:05:06.123Z -o monday.sqlite
./doctl export counter demo --at-txid 2 -o second.sqlite
```

Each actor remembers its window in `leader.json` and takes the setting of a node when that
node claims it. **A save stays as long as any setting promised that covered it:**

| Change on day 20 | What happens |
| --- | --- |
| 7 → 10 days | Nothing more is deleted until there are 10 days, on day 23. |
| 7 → 3 days | New saves get 3 days. Older ones keep their 7, the last one until day 27. |
| 0 → 7 days | History starts now. |
| 7 → 0 days | Like 7 → 3: only the newest version is left from day 27. |

An actor that nobody uses keeps the window that it had. Its old files can stay longer if the
setting of the node that cleans is longer.

History keeps every change, but few snapshots: a new one replaces the one before it, unless
the changes up to the old one, since the last kept snapshot, are at least twice the size of
the old one. An actor whose snapshot is below 8 MiB then keeps at most one a day, or one for
every 16 MiB of changes. Restoring an earlier save replays at most 240 MiB of changes. This does not affect how fast an actor starts.

### Free pages

Deleting rows leaves free pages in the SQLite file, and every snapshot and restore copies
them. Once at least 1 MiB **and** a quarter of the file is free, each group of writes also
returns up to 1 MiB of it, until less than that is free.

* The change joins the group's own publication, so it needs no manifest `PUT` of its own.
  It can add one object `PUT`, and its latency, when it makes the group too large to store
  inline.
* It runs after the writes, in its own transaction. It usually takes 2 to 6 ms, but tens
  of milliseconds when hundreds of MiB are free. Until the group is published, its change
  log (about 1 MiB) counts against the actor's memory budget.
* An actor that is short of memory, or just had a very large write, skips it until a later
  group. If every write is larger than the WAL checkpoint limit (half of
  `ACTOR_GROWTH_RESERVE_MIB`, at most 8 MiB), the file does not shrink until a smaller one.
* Reads never shrink a file, and an idle actor keeps its free pages until its next write.
* A handler can return more at once with `PRAGMA incremental_vacuum(N)`. Run it with
  `QueryContext` and read every row: SQLite frees one page per row, so `ExecContext` frees
  only one page.

## Current bounds

| Limit | Default | Notes |
| --- | --- | --- |
| Resident actors / open DBs | `4096` / `1000` | `MAX_ACTORS_PER_POD`, `MAX_OPEN_DBS_PER_POD` |
| Mailbox queue / concurrent streams | `512` / `1024` | `MAX_REQUESTS_PER_ACTOR`, `MAX_STREAMS_PER_POD` |
| Pending budget (per-actor / pod) | `8 MiB` / `128 MiB` | Admission budgets (not RSS); `MAX_TOTAL_PENDING_MIB` |
| Mailbox wait / pending batch age | `5s` / `30s` | `MAX_WAIT_MS`, `MAX_PENDING_AGE_S` |
| Cold activation timeout | `15m` (`900s`) | `ACTIVATION_TIMEOUT_S`; bounds cold restore & maintenance |
| Concurrent uploads / restores | `64` / `32` | `MAX_CONCURRENT_UPLOADS`, `EVICTION_MAX_CONCURRENT_RESTORES` |
| Files read at once per restore | `16` | Read ahead in memory up to `4 MiB` per file and `256 MiB` per pod; other files stream one by one |
| Hard object & DB ceilings | `16 MiB` batch · `1,152 MiB` snapshot · `1 GiB` SQLite | `leader.json`: `64 KiB` inline target, `80 KiB` wire cap, `128 KiB` store cap; other metadata `16 KiB` |

At **512 deltas or 240 MiB** of uncompacted tail, `godo` drains the in-flight
group and runs required compaction before accepting the next write (note: during
a storage outage at this barrier, even exact mutation retries fail until storage
returns). Shutdown allows 30 s for pending activations to drain.

## Working-copy cache & eviction

`godo` separates closing an idle SQLite handle from releasing durable ownership:

- **Tier 1 (`Hot → WarmDormant`):** Closes the SQLite handle (`0` PUTs, frees
  `~5.4` FDs and growth reserve) while keeping the local file and lease (`~2–5 ms`
  reopen, `0` GETs).
- **Tier 2 (`WarmDormant → Cold`):** Releases the lease (`1` `PublishAndRelease`
  PUT) and deletes local files; next request cold-restores from object storage.

Active turns, queued calls, open streams, dirty write-behind buffers, and
in-flight alarms pin actors against eviction. Eviction never deletes bucket data.

- **Adaptive mode (`EVICTION_POLICY=adaptive`, the default):** Routes
  FD, `MaxOpenDBs`, and growth-reserve pressure to Tier-1 demotion (`0` PUTs)
  and write-behind early-flush, reserving Tier-2 eviction for container RAM or
  actual disk pressure. Cold restores use a Stage-1 reservation (`16 MiB` auto
  or `lastKnownSize`, bounded by `EVICTION_MAX_CONCURRENT_RESTORES`), raised
  once the manifest's snapshot shows the database is larger, followed by
  Stage-2 growth reservation (`ACTOR_GROWTH_RESERVE_MIB`, default `32 MiB`).
- **Static mode (`EVICTION_POLICY=static`):** Fixed timers
  (`IDLE_DB_CLOSE_DELAY_S` default `15s`, `IDLE_EVICT_DELAY_S` default `2×`
  close) and `1 GiB` cold-restore reservations (doubled for the folded image).
- **Disk budget (`DISK_HIGH_MIB` / `DISK_LOW_MIB`):** On a dedicated `10 GiB`
  disk, defaults reserve up to `7 GiB` (`7168 MiB`) and target `5 GiB` (`5/7`)
  under pressure. Each open writer in durable mode reserves `4.5 ×
  ACTOR_GROWTH_RESERVE_MIB + 3 × DB size` (including WAL, overhead, and the
  folded compaction image); WAL checkpoints trigger at `min(8 MiB, step/2)`.
  Embedders configure these via `Options.Cache` (`DiskHigh`, `DiskLow`,
  `MaxActors`, `MaxOpenDBs`, `IdleDBClose`, `IdleEvict`, `GrowthReserveBytes`,
  `RestoreReserveBytes`) and `Options.Eviction.Policy`—reserve at least
  `3 GiB + 48 MiB` (`3120 MiB`) to host a max-size 1 GiB durable actor.
