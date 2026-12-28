# Playbook: Rolling-Safe Storage Format Changes

Every change to `leader.json`, `.seg` segments, `.idx` snapshot links, `.ack`
confirmations, or SQLite `_do_*` metadata must remain safe across mixed-version
rolling upgrades and rollbacks (`./scripts/test-kind.sh rolling`).

## Rules

1. **Reject unknown formats:** Only format 2 exists. `decodeManifest` must return
   an error for any other value, including a missing one (v1), and callers must
   never take that error for a missing actor. A new format number needs a release
   that reads it before any release writes it.
2. **Additive optional fields first:** When adding a JSON field to `manifest`,
   `reference`, `snapshotLink`, or `journalEntry`, use `omitzero` for numbers,
   bools and pointers, and `omitempty` for strings, slices and maps, so older
   objects remain canonically equal under `decodeManifest` / `digest(body)`
   checks.
3. **Gate new writers behind opt-in flags:** Keep new write formats behind a
   validated `0`/`1` flag in `internal/config/storage.go` (or the matching
   subsystem file) until all serving pods understand the format on read.
4. **Never weaken CAS or hash chains:** Every transition still binds
   `ParentHash` (`digest(json(prev))`), `SourceHash` (for compacted snapshots),
   and `DataHash` (`sha256(ltx)`).
5. **Verify GC & offline `doctl export` together:** Whenever adding a new object
   extension or key prefix, update:
   - `internal/store/keys.go` (`ParseDataKey` / `ParseHint` / `ParseDrainNotice`)
   - `DeleteImmutable` allowlists in `r2`, `s3store`, and `azblob`
   - `durable/retention.go` (`collect` / `floor`)
   - `durable/export.go` (`boundary` / `collectEntries`)
   - Regression tests covering **compact → GC (`now + 8d`) → cold restore →
     `doctl export` (latest, `--at-txid`, `--at-time`)**.

6. **Never change migration digests:** `canonicalMigration` and the digest seed in
   `durable/schema.go` decide what `meta/schemas/` records. Changing them makes every
   app conflict with its own history.

## Verification Commands

```sh
CGO_ENABLED=1 ./scripts/verify.sh
./scripts/test-integration.sh
./scripts/test-r2.sh
./scripts/test-kind.sh rolling
```
