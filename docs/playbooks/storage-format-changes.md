# Playbook: Rolling-Safe Storage Format Changes

Every change to `leader.json`, `.seg` segments, `.idx` snapshot links, `.ack`
confirmations, or SQLite `_do_*` metadata must remain safe across mixed-version
rolling upgrades and rollbacks (`./scripts/test-kind.sh rolling` and
`./scripts/test-rollback.sh`).

## Rules

1. **Preserve canonical v1 decoding:** Any reader in `durable/` must continue
   decoding v1 (`Format == 0`) manifests, `.ltx`/`.json`/`.ack` chains, and
   legacy snapshots without requiring bucket migration.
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
   - `durable/export.go` (`boundary` / `collectV2Entries`)
   - Regression tests covering **compact → GC (`now + 8d`) → cold restore →
     `doctl export` (latest, `--at-txid`, `--at-time`)**.

## Verification Commands

```sh
CGO_ENABLED=1 ./scripts/verify.sh
./scripts/test-rollback.sh
./scripts/test-integration.sh
./scripts/test-r2.sh
./scripts/test-kind.sh rolling
```
