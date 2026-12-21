# `internal/store/` Agent Guide

This package defines the conditional object-storage contract shared by R2,
Amazon S3, Azure Blob Storage, instrumentation, and test fakes.

## File Map

- `store.go` — Core `Store` interface, sentinel errors (`ErrNotFound`, `ErrOutcomeUnknown`, `ErrThrottled`), size limits (`MaxBatchBytes`, `MaxSnapshotBytes`).
- `settle.go` — `PutIfSettled` ambiguous-outcome recovery with provider-aware `ContentionPause`.
- `keys.go` — Actor key encoding, `ParseLeader`, `ParseDataKey`, `AlarmSharded`/`HintSharded`/`ParseHint`, `ParseDrainNotice`.
- `probe.go` — Startup capability & conditional-write probe.
- `instrument.go` — Prometheus request/byte/duration wrapper (`InstrumentedStore`).
- `factory/` — Unified `r2` / `s3` / `az` constructor (`factory.Open`).
- `s3api/` — Shared S3-compatible conditional client used by `r2/` and `s3store/`.
- `r2/`, `s3store/`, `azblob/` — Cloud provider adapters (`r2` and `s3store` wrap `s3api.Client` with provider-specific conflict/pause options).
- `storetest/` — In-memory `Memory`, `Streaming`, and composable `FaultStore` (`Apply`, `FailBefore`, `FailAfter`, `Unknown`).

## Invariants

1. **Strict conditional semantics:** Never enable SDK automatic write retries that hide ambiguous outcomes. Return `(version, true, nil)` only with a valid quoted ETag; return `("", false, nil)` only on a **definite** conditional conflict; wrap network/5xx/timeout/ambiguous errors with `ErrOutcomeUnknown`.
2. **Match both HTTP status AND service error code:**
   - R2 / S3: `412` or `409 ConditionalRequestConflict` (and `404 NoSuchKey` on S3 `PutIfMatch`); never mask `404 NoSuchBucket` or `403 AccessDenied` as conflict or `ErrNotFound`.
   - Azure: `409 BlobAlreadyExists` (create) and `412 ConditionNotMet` (replace); normalize quoted ETags.
3. **`DeleteImmutable` allowlist:** Permit **only** `data/do/`, valid `ParseBlobKey(key)` (`blobs/<ns>/<id>/<gen>/<epoch>-<sha256>`), valid `ParseHint(key)`, and valid `ParseDrainNotice(key)` (`meta/nodes/<uuid>.draining` or `.cordoned`). Never allow deleting `leader.json`, blob `.retired` markers, or live `meta/nodes/<uuid>.json` heartbeats.
4. **Test embedding rule:** Never add `Open()` directly to `*storetest.Memory` (it would bypass `Get()` overrides in structs embedding `*Memory`); use `storetest.Streaming` or `storetest.FaultStore` when streaming `Open()` is needed.

## Recipe: Adding a New Cloud Storage Adapter

1. Add a new package under `internal/store/<provider>/` implementing `Store`, `Open`, `PutSnapshot`, `Walk` (honoring `ErrStopWalk`), `DeleteImmutable`, `ContentionPause`, and passive HTTP `Date` `ClockSkew`.
2. Register the scheme in `internal/config/config.go` (`parseBucket`), `internal/config/store.go` (`loadStore` and `storeSettingDocs`), and `internal/store/factory/factory.go`.
3. Add unit tests covering conditional conflicts, ambiguous errors, pagination/`ErrStopWalk`, `DeleteImmutable` allowlist, and `factory.Open`.
