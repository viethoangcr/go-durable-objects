# Playbook: rolling-safe storage format changes

Every change to `godo`'s object-storage layout (`leader.json` manifest, `.seg` sealed journal segments, `.idx` snapshot links, and `.ack` observation receipts) or SQLite `_do_*` metadata must remain safe across mixed-version rolling upgrades and rollbacks (`./scripts/test-kind.sh rolling`). For the full key layout and storage model, see the [object storage guide](../guides/storage.md) and [`durable/AGENTS.md`](../../durable/AGENTS.md).

## Rules

1. **Reject unknown formats.** Only format `3` exists. `decodeManifest` must return an error for any other value (including missing or v1 manifests), and callers must never treat that error as a missing actor. A new format number requires a release that reads it before any release writes it.
2. **Use additive optional fields and update manual JSON encoders.** When you add a JSON field to `manifest`, `reference`, `segRef`, `snapshotLink`, or `journalEntry`, add `omitzero` (for numbers, booleans, and pointers) or `omitempty` (for strings, slices, and maps) so older objects remain canonically equal under `decodeManifest` and `digest(body)`. Update the hand-written JSON encoders in `durable/journal.go` (`appendJSONReference`, `appendJSONSegRef`, `appendJSONJournalEntry`, and `encodeManifestInto`) along with their parity tests in `durable/journal_test.go`. Adding a struct field alone silently drops it on write and breaks `ParentHash`. Also update `valid()`, `validJournal()`, `cloneManifest()`, and `previous()`.
3. **Gate new writers behind opt-in flags.** Keep new write formats behind a validated `0` or `1` flag in `internal/config/storage.go` (or the matching subsystem file) until all serving pods understand the format on read.
4. **Never weaken compare-and-swap (CAS) or hash chains.** Every transition binds `ParentHash` (`digest(json(prev))`), `SourceHash` (for compacted snapshots), and `DataHash` (`sha256(ltx)`). A `.seg` `earlier` list is only a read-ahead hint. Verify `prev_seg` and the hashes instead.
5. **Verify reminder cleanup and offline `doctl export` together.** Whenever you add a new object extension or key prefix, update all of the following places:
   - `internal/store/keys.go`: update `ParseDataKey`, `ParseHint`, `ParseCleanup`, `ParseDrainNotice`, and the centralized `Deletable` allowlist used by `s3api` (R2 and S3) and `azblob` (Azure Blob).
   - `durable/retention.go`: update `collect` and `floor`.
   - `durable/export.go`: update `boundary` and `collectEntries`.
   - `durable/cleanup.go` (`remind` and `cleanupDue`) or `durable/replaced.go`: when an object can become unneeded, call `remind` before the upload or deletion, and write the next reminder before deleting the current one.
   - Regression tests: cover compaction, garbage collection, cold restore, and `doctl export` (latest, `--at-txid`, and `--at-time`) both with `PITR_WINDOW_DAYS=0` (the default) and with history past the configured window.
6. **Never change migration digests.** `canonicalMigration` and the digest seed in `durable/schema.go` decide what `meta/schemas/` records. Changing them causes every application to conflict with its own recorded schema history.

## Verification commands

If a change alters which objects are kept or deleted, update `spec/` first and run `./scripts/spec.sh` before changing Go code.

```sh
CGO_ENABLED=1 ./scripts/verify.sh
./scripts/test-integration.sh
./scripts/test-r2.sh
./scripts/test-kind.sh rolling
./scripts/spec.sh
```
