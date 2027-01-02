# Playbook: Rolling-Safe Storage Format Changes

Every change to `godo`'s object-storage layout (`leader.json` manifest, `.seg`
sealed journal segments, `.idx` snapshot links, `.ack` observation receipts) or
SQLite `_do_*` metadata must remain safe across mixed-version rolling upgrades
and rollbacks (`./scripts/test-kind.sh rolling`). For the full key layout and
storage model, see [storage guide](../guides/storage.md) and
[`durable/AGENTS.md`](../../durable/AGENTS.md).

## Rules

1. **Reject unknown formats:** Only format `2` exists. `decodeManifest` must
   return an error for any other value (including missing/v1), and callers must
   never treat that error as a missing actor. A new format number needs a
   release that reads it before any release writes it.
2. **Additive optional fields & manual JSON encoders:** When adding a JSON field
   to `manifest`, `reference`, `segRef`, `snapshotLink`, or `journalEntry`, use
   `omitzero` (numbers, bools, pointers) or `omitempty` (strings, slices, maps)
   so older objects remain canonically equal under `decodeManifest` /
   `digest(body)`. **Also update the hand-written JSON encoders in
   `durable/journal.go`** (`appendJSONReference`, `appendJSONSegRef`,
   `appendJSONJournalEntry`, `encodeManifestInto`) and their parity tests in
   `durable/journal_test.go`—adding a struct field alone silently drops it on
   write and breaks `ParentHash`.
3. **Gate new writers behind opt-in flags:** Keep new write formats behind a
   validated `0`/`1` flag in `internal/config/storage.go` (or the matching
   subsystem file) until all serving pods understand the format on read.
4. **Never weaken CAS or hash chains:** Every transition still binds
   `ParentHash` (`digest(json(prev))`), `SourceHash` (compacted snapshots), and
   `DataHash` (`sha256(ltx)`).
5. **Verify GC & offline `doctl export` together:** Whenever adding a new object
   extension or key prefix, update:
   - `internal/store/keys.go` (`ParseDataKey` / `ParseHint` / `ParseCleanup` / `ParseDrainNotice`
     and the centralized `Deletable` allowlist used by `s3api` for R2/S3 and by
     `azblob`)
   - `durable/retention.go` (`collect` / `floor`)
   - `durable/export.go` (`boundary` / `collectEntries`)
   - Regression tests covering **compact → GC (past the PITR window, and
     with `PITR_WINDOW_DAYS=0`) → cold restore → `doctl export` (latest, `--at-txid`, `--at-time`)**.

6. **Never change migration digests:** `canonicalMigration` and the digest seed
   in `durable/schema.go` decide what `meta/schemas/` records. Changing them
   makes every app conflict with its own history.

## Verification Commands

```sh
CGO_ENABLED=1 ./scripts/verify.sh
./scripts/test-integration.sh
./scripts/test-r2.sh
./scripts/test-kind.sh rolling
```
