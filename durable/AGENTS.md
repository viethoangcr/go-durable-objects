# `durable/` Agent Guide

This package implements object-storage durability for `godo`: node leases, peer
discovery, v1 and v2 publication/restore, 64 KiB binary-framed manifests +
`.seg` seals, background compaction, 7-day PITR retention GC, alarm scanning,
and offline `doctl export`.

## File Map

- `publisher.go` — `Config`, `Publisher`, `Open`, `Acquire`/`AcquireEphemeral`/`claim`, `Validate`/`ValidateLocal`, `Close`, `SetGCOwner`, `AlarmShards`.
- `history.go` — Shared `reference`, `manifest.valid()`, `validSegment`, `parent`, `openBatch`, `reader`, `stageParallel`, `committed`.
- `publish_v1.go`, `publish_v2.go` — v1 external-link publication and v2 inline binary journal + `.seg` seal + debounced `.ack`.
- `restore_v1.go`, `restore_v2.go` — v1 `.json`-chain restore and v2 inline/`.seg` restore with full `ParentHash` verification.
- `journal.go` — Binary-framed manifest v2 & `"GSEG"` `.seg` encoder/decoder, `validJournal()`, zstd compression.
- `compact.go` — Folded compaction image (`s.image`), background maintenance loop, snapshot staging & CAS sharing.
- `retention.go`, `export.go`, `confirmation.go` — 7-day PITR cutoff, GC `collect`/`floor` (including 15m `meta/handoff/` orphan sweep), `snapshotLink`, offline `Export`.
- `handoff.go`, `schema.go` — Temporary single-use ephemeral handoff blobs (`PutEphemeralHandoff`/`TakeEphemeralHandoff`/`DeleteEphemeralHandoff`) and per-namespace schema + `Ephemeral`/`Rendezvous` compatibility advertisements (`RegistrySchemas`, `Peer.SupportsNamespace`).
- `lease.go`, `alarm.go`, `scanner.go` — Node lease renewal, `Discover`, alarm hint scan/repair/cleanup.

## Invariants

1. **CAS & generation fencing:** Every manifest transition uses strict `If-None-Match: *` or `If-Match: <etag>` with a fresh nonce; retries reuse identical guard, bytes, and nonce.
2. **`PublishAndRelease` vs `session.Close`:** `PublishAndRelease` sets `s.released = true` (never `s.closed = true`) so `session.Close` still closes `s.image`, clears `s.tracker`, and deletes `s.key` from `p.active`.
3. **v1/v2 dual compatibility & hash chains:** Always preserve v1 (`Format == 0`) decoding. Verify `ParentHash`, `SourceHash`, and `DataHash` across every v2 journal entry and `.seg` boundary.
4. **Retention GC & PITR safety:** Record `observed_ns` in `snapshotLink` on v2 compaction; resolve timestamps via `confirmedByLink`. After GC deletes pre-snapshot `.seg` objects (`TXID <= floor`), `restoreV2` and `Export` (latest, `--at-txid`, `--at-time`) must continue working without fetching deleted pre-snapshot segments.
5. **Takeover `.ack` preservation:** On v2 `claim()` takeover, check `p.observation(...)` before stamping wall-clock `Observed` so existing idle `.ack` timestamps are never overwritten.
6. **Concurrency:** `p.gcOwner` and `p.alarmNamespaces` are `atomic.Pointer` fields. `TestDistributedSimulation` runs 5 seeds under `-short` and 50 seeds in full/CI runs.

## Recipe: Adding a Field to `manifest` or `snapshotLink`

1. Make the field optional (`omitempty`) so existing canonical JSON digests stay valid.
2. Update `valid()` / `validJournal()` / `cloneManifest()` and `previous()` validation.
3. Verify rolling compatibility (`./scripts/test-rollback.sh`, `./scripts/test-kind.sh rolling`) and GC+export (`TestV2CompactRetentionGCRestoreAndExport`).
