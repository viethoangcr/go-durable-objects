# Object storage and recovery

`godo` persists durable actors and their history in Cloudflare R2 (`r2://`),
Amazon S3 (`s3://`), or Azure Blob Storage (`az://`). Configuration and
credentials are centralized in `internal/config` (shared by `cmd/godo` and
`cmd/doctl`). The [local mode](../../README.md#quick-start) uses a volatile
in-memory publisher instead; stopping the process loses all state and rejects
all durable-only environment flags.

## R2 mode

> **Other providers:** For Amazon S3, set `BUCKET_URL=s3://bucket[/prefix]` with
> standard AWS env vars (`AWS_REGION`, `AWS_ACCESS_KEY_ID`,
> `AWS_SECRET_ACCESS_KEY`, optional `AWS_ENDPOINT_URL_S3` / `AWS_SESSION_TOKEN`
> / `AWS_VIRTUAL_HOSTED_STYLE_REQUEST`). For Azure Blob, set
> `BUCKET_URL=az://container[/prefix]` with `AZURE_STORAGE_ACCOUNT` and
> `AZURE_STORAGE_KEY` (or `AZURE_STORAGE_TOKEN`) and optional
> `AZURE_STORAGE_SERVICE_ENDPOINT`. For v2 binary journal, `.seg` seals,
> `LeaseBoundedReads`, `OpenFresh`, and opt-in `WRITE_BEHIND_WINDOWS`, see
> [reference/evolution-v1-to-v3.md](../reference/evolution-v1-to-v3.md).

Set `BUCKET_URL=r2://bucket-name/cluster`, `R2_ENDPOINT` to the account's
HTTPS S3 endpoint (`https://<account-id>.r2.cloudflarestorage.com`), and
provide `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` with object read, list
and write permissions. Run `CGO_ENABLED=1 go run ./cmd/godo` without flags.
Use one exclusive prefix per cluster. The runtime appends `v1/` and checks
the full encoded keys against R2's 1,024-byte limit. Startup writes a unique
probe under `meta/probes/` and verifies LIST, readback, conditional create,
update and tombstone semantics before opening listeners.

* `LEASE_TTL_S` defaults to 20 (15–60). Each process renews its random boot
  ID's heartbeat every TTL/6 on a separate transport. A released actor can be
  claimed immediately. After a crash, retries on the same contender must span
  a full local monotonic TTL with a fresh, unchanged heartbeat GET. A missing
  heartbeat fails closed. Expiry fences the process. Use the same TTL
  throughout the cluster. Peer routing requires the multi-replica deployment.
  Failed releases retry independently with 5s attempts and up to 10s backoff.
  At 256 outstanding retries, another failed release stops lease renewal so
  peers can recover ownership.
* `GROUP_COMMIT_WINDOW_MS` defaults to 10 (0–20). Only the conditional PUT of
  `leader.json` commits a batch. Reads validate the generation, owner, epoch,
  schema and head against this record (or validate via local lease when
  `LEASE_BOUNDED_READS=1`). In legacy v1 (`JOURNAL_ENABLED=0`), each delta
  costs two additional create-only PUTs: raw `.ltx` and a SHA-256-bound `.json`
  parent link. In v2 (`JOURNAL_ENABLED=1`, `JOURNAL_INLINE=1`), small deltas
  (`<= 12 KiB` compressed) inline directly in the 64 KiB binary-framed
  `leader.json` trailer (`1` PUT total) and roll over into single-object
  `"GSEG"` `.seg` seals when the open journal fills. The first batch is a
  snapshot. Recovery follows hash-bound references, never LIST order.
  [R2 limits concurrent writes per key](https://developers.cloudflare.com/r2/platform/limits/);
  explicit 429s get two bounded retries with backoff and jitter. Timeouts
  require [conditional reconciliation](https://developers.cloudflare.com/r2/api/s3/conditional-operations/).
  A lost response is successful only with positive evidence of that operation.
* Keep **both metadata and history** out of lifecycle expiry. Never delete
  manifests or heartbeat records. Back up the prefix independently. Logical
  `Publisher.DeleteAll` takes a token from `Publisher.Generation`; retry only
  with that same token. The next activation creates a fresh generation.
  Idempotency and recovery points do not cross deletion.

## Object-storage key layout

Every key sits under `<cluster-prefix>/v1/` (`internal/store/keys.go`):

```text
<prefix>/v1/
├── meta/
│   ├── probes/<boot-id>/<nonce>               # startup conditional-write capability probe
│   ├── nodes/<boot-id>.json                   # CAS-renewed boot heartbeat (never deleted)
│   ├── nodes/<boot-id>.cordoned               # cold-placement exclusion (swept after 10×TTL)
│   ├── nodes/<boot-id>.draining               # advisory drain notice (swept after 10×TTL)
│   ├── alarms/<00..0f>/<asc-ms>/<ns-hash>/<b64-id>/<gen>-<nonce>
│   │                                          # sharded wake-hint index
│   └── do/<ns-hash>/<b64-id>/leader.json      # CAS-fenced actor manifest (v1 JSON or v2 binary-framed)
├── data/
│   └── do/<ns-hash>/<b64-id>/<generation>/
│       ├── snapshot/<desc-epoch>/<desc-txid>-<op>.ltx  (+ .idx link, optional .ack)
│       ├── log/<desc-epoch>/<asc-txid>-<op>.ltx        (+ v1 .json link, optional .ack)
│       └── seg/<desc-epoch>/<asc-end-txid>-<op>.seg    # v2 single-object sealed journal segment
└── blobs/<ns-hash>/<b64-id>/<generation>/
    ├── <epoch>-<sha256>                       # immutable sidecar
    └── .retired                               # first observation of retirement
```

`DeleteImmutable` strictly allows deleting only `data/do/`, valid sidecar keys,
valid alarm hints, and valid `.cordoned` or `.draining` notices.

## Offline export and retention

**Roll out readers first.** Leave `PITR_ENABLED` unset or `0` while any
pre-PITR legacy binary can serve the prefix. This preserves legacy encoding and
its 65,536 batch limit. Once all readers support the format, set `PITR_ENABLED=1`
(`durable.Config.Format.EnablePITR` for embedders). Set it on fresh clusters too.
Existing legacy histories upgrade atomically with the next committed write,
including any required replacement snapshot. Reads, maintenance and exact
retries alone do not upgrade them. New actors created with PITR enabled use
the new format from their baseline. Disabling the gate does not downgrade
converted histories: those actors require compatible readers thereafter.

Use the same bucket settings and read credentials, even with all pods stopped:

```sh
go build -o doctl ./cmd/doctl
./doctl export counter demo -o latest.sqlite
./doctl export counter demo --at-txid 2 -o first.sqlite
./doctl export counter demo --at-time 2026-12-14T02:05:06.123Z -o prior.sqlite
```

`doctl` reads the manifest, follows exact hash-bound references and checks
the LTX positions, SQLite `user_version` and `integrity_check`. It runs no
migrations, probes or claims. Output includes the idempotency and stream
tables. Use a fresh destination on a filesystem supporting hard links.
An existing file or SQLite sidecar, missing history, tombstone or generation
change fails the export.

* TXIDs are decimal and scoped to the current generation. Only published
  batch ends are valid, including the initial runtime baseline. A grouped
  write cannot be split. The latest head remains available even after years
  of inactivity. Historical TXIDs have a seven-day window.
* `--at-time` selects the last boundary **confirmed by** the RFC3339 time
  within the last seven days, including a still-current value written before
  the window. Each new-format batch costs one extra create-only `.ack` PUT
  after the publication CAS. Its timestamp records observation of success,
  not the exact instant the store applied the CAS. During a delayed reply
  the preceding confirmed state can be returned. Missing or damaged evidence
  fails time selection and prevents advancing collection through that gap.
  Cold strong reads need only the verified head and ownership guard. A
  retry can repair a missing receipt using a later observation. Repair is
  mandatory before advancing the head or compacting it. **At 512 deltas
  or the byte barrier, an `.ack` outage can also block an exact mutation
  retry**: required compaction precedes the idempotency lookup. Strong reads
  can still validate. Restore receipt access and retry the original key.
  Use TXIDs for pre-upgrade history.
* Keep R2 hosts' UTC clocks within **one second**. Time selection adds one
  second to the post-CAS observation. Exporters (both time and historical
  TXID) and collectors subtract one second from their local seven-day
  cutoff to allow for a fast clock. These guarantees assume that
  bound; ownership, CAS and exact TXID matching are independent of UTC.
* `COMPACTION_RATIO` defaults to 1 (1–4). Every two seconds up to 32 workers
  check whether the encoded tail reaches both 128 KiB and the ratio times
  the snapshot size. Compaction streams a private, folded LTX page image,
  reads back the new snapshot and index and moves the snapshot pointer by
  manifest CAS. A new tail can commit during upload. No compaction input is
  discovered by LIST or taken from the live SQLite file.
* With delete permission on immutable actor data, collection runs after one
  hour and daily thereafter. LIST supplies candidates only. Keep the newest
  verified snapshot at or before the window start and every necessary delta
  since then. Keep live-generation predecessor receipts for ambiguous
  outcomes. A tombstone retires its generation immediately; subsequent
  passes can collect late uploads. Exact-key deletes may repeat. Collection
  is best effort: unproven orphans, receipts, interrupted scans, soft deletes
  and independent backups have **no physical erasure deadline**.

## Current bounds

The durable `godo` server defaults to 4,096 resident actors, 512 outstanding
requests per actor, and 1,024 concurrent streams (`MAX_STREAMS_PER_POD`; Go
embedders calling `actor.NewManager` with zero values default to 256, 128, and
256). Per-actor and total request/result/captured budgets default to 8 MiB and
128 MiB (`MAX_TOTAL_PENDING_MIB`), with a 5s mailbox wait (`MAX_WAIT_MS`) and
30s pending batch deadline (`MAX_PENDING_AGE_S`).
These are admission budgets, not RSS limits. The durable server allows up to
64 simultaneous publications (`MAX_CONCURRENT_UPLOADS`) and 32 restores per
publisher by default (`durable.Config` zero values remain 16 and 4). Batches
are limited to 16 MiB, compacted snapshots to
1,152 MiB including framing and index, metadata objects to 16 KiB, and
SQLite to 1 GiB per actor. Recovery streams each signed R2 object through the
LTX decoder into a temporary file, checking its hash and intermediate position
before advancing. The final file is hard-linked in place only at the exact head.
The publication and SQLite trackers each retain one checksum per database
page (2 MiB of checksums each at the actor limit).

With PITR enabled, before accepting another batch at 512 deltas or 240 MiB, the
publisher requires successful compaction, bounding new tails to 512 deltas
and less than 256 MiB. When one more batch could reach either bound, the
actor drains the in-flight group and validates leading reads separately.
Required maintenance then has its own activation timeout before the first
write starts the pending clock. Batch numbers continue across snapshots.
Activation reads one snapshot and one link and LTX per trailing delta.
Historical export skips older segments via one index per crossed snapshot.
Legacy uncompacted chains of up to 65,536 batches may still take hours on
first restore. The command allows 6h for cold activation by default
(`ACTIVATION_TIMEOUT_S`, default `21600`;
`actor.Options.Admission.ActivationTimeout` defaults to 15 minutes when embedding).
A caller may time out while the shared restore continues; retry with backoff.
Shutdown allows 30s for pending activations to drain.

## Large blob sidecars & streaming reads

To associate payloads larger than the unary (`8 MiB`) or stream frame (`16 KiB`)
caps without bloating SQLite WALs or LTX capture budgets, store immutable blobs
under the dedicated sidecar prefix:

```text
blobs/<nsHash>/<b64ID>/<generation>/<epoch>-<sha256>
```

- **Two-phase upload outside turns (`actor.WriteBlobAndCommit`):** Stream the
  blob into `durable.Publisher.PutBlobReader` (or `actor.NewVolatileBlobStore`
  in local dev) **outside** any SQLite transaction, then commit only the small
  `actor.BlobRef` metadata row inside an idempotent, generation-fenced actor
  turn. Activate the actor before a durable upload, then get the generation
  from `Publisher.ActorGeneration` or `Turn.Generation()`. On a commit error
  after upload, keep the returned ref and retry `actor.CommitBlob` with the
  original idempotency key and identical metadata payload.
- **Fenced streaming reads (`actor.StreamBlob`):** Reads the committed `BlobRef`
  through a fenced read-only turn and passes verified-size chunks to the caller
  outside the turn. The default chunk size is `64 KiB`; successful completion
  verifies the entire SHA-256 digest and exact byte count. Discard partial output
  after an error. This helper can back a custom endpoint.
- **Retired-generation collection:** Background retention (or an explicit
  `Publisher.CollectRetiredBlobs` call) records when it first sees a generation
  retired by `DeleteAll`. It waits at least seven days plus clock allowance
  before deleting that generation's blobs, regardless of PITR flags. All blobs
  of active generations are retained; SQLite history can still reference them
  even after the application's current rows change.
- **Backups and access:** Include `blobs/` in prefix backups, replication, and
  object-store permissions. `doctl export` writes the SQLite database only.
  Copy the sidecars and rewrite refs when moving an actor to a different key or
  generation.
- **Security:** Never expose raw object-storage credentials to untrusted clients.
  Proxy uploads/downloads or issue scoped presigned URLs behind trusted auth.

## Working-copy cache & eviction

`godo` separates closing an idle SQLite handle (**Tier 1:** `Hot → WarmDormant`,
`0` PUTs, `~2–5 ms` local reopen) from releasing durable ownership (**Tier 2:**
`WarmDormant → Evicted`, `1` `PublishAndRelease` PUT). See
[reference/configuration.md](../reference/configuration.md) for all tuning flags
and [rfcs/eviction-policies-comparison.md](../rfcs/eviction-policies-comparison.md)
for policy selection.

* **Adaptive / pluggable policies (`EVICTION_POLICY=adaptive` default, also `cost_wtinylfu|cost_s3fifo|s3fifo|wtinylfu|sieve|gdsf|hyperbolic`):**
  A dimension-routed pressure controller routes FD, `MaxOpenDBs`, and transient
  growth-reserve pressure exclusively to Tier-1 demotion (`0` PUTs) and
  write-behind early-flush, reserving Tier-2 cold eviction for actual memory or
  on-disk pressure. Cold restores use a Stage-1 reservation (`16 MiB` auto or
  `lastKnownSize`, capped by `EVICTION_MAX_CONCURRENT_RESTORES`) followed by
  Stage-2 growth reservation (`ACTOR_GROWTH_RESERVE_MIB`, default `32 MiB`,
  range `2..32 MiB`).
* **Static mode (`EVICTION_POLICY=static`):** `IDLE_DB_CLOSE_DELAY_S`
  defaults to 15 (5–300); idle eviction defaults to `2×` that delay, oldest-first
  (`IDLE_EVICT_DELAY_S`, must be `> IDLE_DB_CLOSE_DELAY_S`).
  A cold open reserves up to `2 GiB` (`1 GiB` DB doubled for the folded image)
  plus bootstrap overhead.
* `MAX_OPEN_DBS_PER_POD` defaults to 1,000 (500–10,000); the current resident
  and disk budgets can bind sooner. Handle pressure requests a Tier-1 close
  without dropping the session. A missing or corrupt idle copy fails the
  current request; a later request activates fresh from the manifest.
* Only idle actors qualify for eviction; streams, queued calls, turns,
  publication, dirty write-behind buffers, and active alarms pin them.
  Admission stops under the same lock as victim selection. Retry 429/503 with
  backoff and the original key during reclamation. Each actor retains its slot
  until release and local cleanup; eviction never deletes bucket data.
* On a **dedicated 10 GiB disk**, reserve up to 7 GiB (`DISK_HIGH_MIB`,
  default `0` → `7168 MiB`), targeting 5 GiB after pressure (`DISK_LOW_MIB`,
  default `0` → `5/7` of high). On open and after WAL truncation, reserve the DB plus up to
  `ACTOR_GROWTH_RESERVE_MIB` (default 32 MiB) growth, a full rewrite in the
  WAL, and overhead for the prior WAL prefix, frame headers, SHM and bootstrap.
  `max_page_count` enforces the granted DB ceiling. The runtime checkpoints
  after the WAL exceeds 8 MiB or half the growth step, whichever is smaller.
  Size the step for the largest single turn, including its events and receipts.
  Dirty pages stay in memory
  until commit; keep turns small. Charge an additional half of this working set
  for the folded image (one descriptor per resident actor). Idle close charges
  two checkpointed file sizes. Snapshot staging reserves at most 2 GiB
  separately across the publisher. Embedders can set `Options.Cache`
  (`DiskHigh`, `DiskLow`, `MaxOpenDBs`, `IdleDBClose`, `IdleEvict`) and
  `Options.Eviction.Policy`;
  reserve at least 3 GiB + 48 MiB for a maximum-size durable actor.
