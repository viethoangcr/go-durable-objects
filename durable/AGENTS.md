# `durable/` Agent Guide

This package implements object-storage durability for `godo`: node leases, peer
discovery, publication/restore, 64 KiB binary-framed manifests +
`.seg` seals, background compaction, optional PITR, GC, alarm delivery,
and offline `doctl export`.

## File Map

- `publisher.go` — `Config`, `Publisher`, `Open`, `Acquire`/`claim`, `Validate`/`ValidateLocal`, `Close`.
- `store_config.go` — `StoreConfig` and the R2, S3 and Azure Blob configs, with credential redaction.
- `schema.go` — `NamespaceSchema` versions and migration-chain digests, advertised by peers and stored in `meta/schemas/`; `canonicalMigration` must never change.
- `schema_guard.go` — `CheckSchemas` and `schemaGuard`: check at startup and claim; record after the migration ran, before the manifest CAS.
- `history.go` — Shared `reference`, `manifest.valid()`, `validSegment`, `openBatch`, `reader`, `stageParallel`, `committed`.
- `publish.go`, `journal_publish.go` — Publication checks, then inline binary journal + `.seg` seal + debounced `.ack`.
- `restore.go` — Inline/`.seg` restore with full `ParentHash` verification.
- `fetch.go` — `fetcher`: every read of a restore, started ahead of its use, with its limits.
- `journal.go` — Binary-framed manifest (`format` 2) & `"GSEG"` `.seg` encoder/decoder, `validJournal()`, zstd compression.
- `compact.go` — Folded compaction image (`s.image`), background maintenance loop, snapshot staging & CAS sharing.
- `cleanup.go` — Cleanup reminders (`meta/cleanup/`): written before the work, followed by the owner of the shard.
- `window.go` — `historyRule`: how much history one actor promises (`history` in `leader.json`).
- `sparse.go` — With history, which snapshots stay: `snapshotLink.Base` names the one to restore from.
- `replaced.go` — Without history, the owner deletes what a new snapshot replaced.
- `retention.go`, `export.go`, `confirmation.go` — PITR cutoff, GC `collect`/`floor`, `snapshotLink`, offline `Export`.
- `cluster.go` — `Publisher.Cluster`, the sealed operations for `internal/cluster`: placement, drain notices and routed alarms.
- `lease.go` — Node lease renewal and peer discovery.
- `scanner.go` — `RunAlarms`; `readShards` runs per-shard AIMD adaptive scans (`15s..60m`), single-node exact sleep, join-delta rescans, coalesced overflow sentinels, and optional `store.CursorWalker` (`WalkFrom`) resumption.
- `alarm_heap.go`, `alarm_queue.go`, `alarm_timers.go`, `alarm.go` — Single-timer EDF min-max heap (`100k` / `32 MiB`), multi-tenant fair bulkhead queue, Vegas/Gradient adaptive delivery limiter (`4..256`), jittered retry backoff, and auto-scaled retired-hint cleanup pool.

## Invariants

1. **CAS & generation fencing:** Every manifest transition uses strict `If-None-Match: *` or `If-Match: <etag>` with a fresh nonce; retries reuse identical guard, bytes, and nonce.
2. **`PublishAndRelease` vs `session.Close`:** `PublishAndRelease` sets `s.released = true` (never `s.closed = true`) so `session.Close` still closes `s.image`, clears `s.tracker`, and deletes `s.key` from `p.active`.
3. **One format & hash chains:** `decodeManifest` rejects every format but 2. Never treat an unreadable manifest as a missing actor: no claim, delete, collection or hint cleanup may follow. Verify `ParentHash`, `SourceHash`, and `DataHash` across every journal entry and `.seg` boundary. `earlier` in a `.seg` only says what to read ahead; never trust it instead of `prev_seg`.
4. **Retention GC & PITR safety:** Record `observed_ns` in `snapshotLink` on compaction; resolve timestamps via `confirmedByLink`. After GC deletes pre-snapshot `.seg` objects (`TXID <= floor`), `restore` and `Export` (latest, `--at-txid`, `--at-time`) must continue working without fetching deleted pre-snapshot segments. Whatever makes objects superfluous later must call `remind` **first**: nothing else finds them. Delete a replaced object only after the CAS that replaced it is known to have succeeded.
5. **Takeover `.ack` preservation:** On `claim()` takeover, check `p.observation(...)` before stamping wall-clock `Observed` so existing idle `.ack` timestamps are never overwritten.
6. **Alarm hints:** Write a hint before the save that needs it: nothing restores a lost one. A local session may show that an alarm is wanted, never that it is not. Delete an unwanted hint only if `leader.json` no longer has the transition stored in the hint.
7. **Concurrency:** `p.gcRouter` is an `atomic.Pointer` field. `TestDistributedSimulation` runs 5 seeds under `-short` and 50 seeds in full/CI runs.
8. **Deletes:** The cleanup reads the clock, then `leader.json`, and writes it before it deletes the history of an actor without an owner. An owner decides with a time from before its CAS. A claim reads `leader.json`, then the clock. Before a rule changes, change the [TLA+ specification](../spec/README.md) and run `./scripts/spec.sh`. Then play all stories of `TestEveryFailure` (`EVERY_FAILURE=0/16` to `15/16`), and check that it still finds a bug added on purpose.

## Recipe: Adding a Field to `manifest` or `snapshotLink`

1. Make the field optional (`omitzero` for numbers, bools and pointers, `omitempty` for strings, slices and maps) so existing canonical JSON digests stay valid.
2. Update `valid()` / `validJournal()` / `cloneManifest()` and `previous()` validation.
3. Verify rolling compatibility (`./scripts/test-kind.sh rolling`) and GC+export (`TestV2CompactRetentionGCRestoreAndExport`).
