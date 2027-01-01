# `internal/store/` Agent Guide

This package defines the conditional object-storage contract shared by R2,
Amazon S3, Azure Blob Storage, instrumentation, and test fakes.

## File Map

- `store.go` — `Store` interface (reads, conditional writes, `List`, `Walk`, `DeleteImmutable`, `PutSnapshot`), optional `Opener`, sentinel errors (`ErrNotFound`, `ErrOutcomeUnknown`, `ErrThrottled`), size limits (`MaxBatchBytes`, `MaxSnapshotBytes`).
- `settle.go` — `PutIfSettled` ambiguous-outcome recovery with provider-aware `ContentionPause`.
- `throttle.go` — `ThrottleWait` backoff shared by adapters and `PutIfSettled`; `WithoutThrottleWaits` turns it off in lease rounds.
- `keys.go` — Actor key encoding, `ParseLeader`, `ParseDataKey`, `SchemaKey`, `AlarmSharded`/`HintSharded`/`ParseHint`, `ParseDrainNotice`, per-key rules (`MaxObjectBytes`, `IsSnapshot`, `Deletable`).
- `probe.go` — Startup capability & conditional-write probe.
- `instrument.go` — Prometheus request/byte/duration wrapper (`InstrumentedStore`).
- `factory/` — Typed instrumented store constructors (`OpenR2`, `OpenS3`, `OpenAzure`).
- `s3api/` — Shared S3-compatible conditional client used by `r2/` and `s3store/`.
- `r2/`, `s3store/`, `azblob/` — Cloud provider adapters (`r2` and `s3store` wrap `s3api.Client` with provider-specific conflict/pause options). `azblob/token.go` caches the tokens of a caller's hook; a request without a valid token fails before it is sent, so a write gets neither `ErrOutcomeUnknown` nor `ErrThrottled`.
- `storetest/` — In-memory `Memory`, `Streaming`, and composable `FaultStore` (`Apply`, `FailBefore`, `FailAfter`, `Unknown`).

## Invariants

1. **Strict conditional semantics:** Never enable SDK automatic write retries that hide ambiguous outcomes. Return `(version, true, nil)` only with a valid quoted ETag; return `("", false, nil)` only on a **definite** conditional conflict; wrap network/5xx/timeout/ambiguous errors with `ErrOutcomeUnknown`.
   A 503, or Azure `500 OperationTimedOut`, on a write is both `ErrThrottled` and `ErrOutcomeUnknown`; only a 429 is a definite rejection. Test `ErrOutcomeUnknown` first. Adapters retry these only for reads, lists and deletes.
2. **Match both HTTP status AND service error code:**
   - R2 / S3: `412` or `409 ConditionalRequestConflict` (and `404 NoSuchKey` on S3 `PutIfMatch`); never mask `404 NoSuchBucket` or `403 AccessDenied` as conflict or `ErrNotFound`.
   - Azure: `409 BlobAlreadyExists` (create) and `412 ConditionNotMet` (replace); normalize quoted ETags.
3. **`DeleteImmutable` allowlist:** Adapters check `Deletable`, which permits **only** `data/do/`, valid `ParseHint(key)`, valid `ParseCleanup(key)`, valid `ParseDrainNotice(key)` (`meta/nodes/<uuid>.draining` or `.cordoned`), `IsProbe(key)`, and `ParseNodeKey(key)`, which only `archiveHeartbeats` uses. Never allow deleting `leader.json` or `meta/dead/<uuid>.json`.
4. **Test embedding rule:** Never add `Open()` directly to `*storetest.Memory` (it would bypass `Get()` overrides in structs embedding `*Memory`); use `storetest.Streaming` or `storetest.FaultStore` when streaming `Open()` is needed. A struct that embeds `store.Store` or `*Memory` passes `Walk`, `DeleteImmutable` and `PutSnapshot` straight through: override them too if it injects faults, delays or counts.

## Recipe: Adding a New Cloud Storage Adapter

1. Add a new package under `internal/store/<provider>/` implementing `Store` (`Walk` honors `ErrStopWalk`), `Opener`, `ContentionPause`, and passive HTTP `Date` `ClockSkew`.
2. Register the scheme in `internal/config/config.go` (`parseBucket`), `internal/config/store.go` (`loadStore` and `storeSettingDocs`), `internal/store/factory/factory.go` (`Open<Provider>`), and `durable/store_config.go` (`<Provider>Config`).
3. Add unit tests covering conditional conflicts, ambiguous errors, pagination/`ErrStopWalk`, `DeleteImmutable` allowlist, and `factory.Open<Provider>`.
