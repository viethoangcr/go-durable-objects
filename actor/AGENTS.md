# `actor/` Agent Guide

This package implements the per-actor SQLite runtime: lifecycle registry,
serialized turns, group-commit output gate, opt-in write-behind, admission &
disk cache, resumable streams, and alarms.

## File Map

- `actor.go` — Public API (`Registry`, `Definition`, `LifecycleContext`, `Method`, `Turn`, `Head`, `Options`, `Publisher`, `Session`, `WithRequireDurable`).
- `manager.go` — Admission, activation, `Invoke` / `InvokeAt`, `LocalEpoch`, `HasResident`, `Sync`, `InstallEphemeral`, `DrainRendezvousEphemeral`, `DrainEphemeral`, `Evict`, `DrainErr`, provisional byte accounting.
- `ephemeral.go` — Ephemeral actor runtime (`runEphemeral`) supporting both pure-RAM (`Migrations == nil`) and local disk-SQLite (`Migrations != nil`, Tier-1 `IdleDBClose`) modes with default lazy `leader.json` claim (`AcquireEphemeral`) or opt-in zero-store `RendezvousRouting`.
- `ephemeral_kv.go` — Opt-in strictly RAM-only `EphemeralKV` & `EphemeralKVDefinition` (TTL, `SetIfAbsent`, `GetAndDelete`, RAM zeroing on delete/expiry/`OnDeactivate`).
- `turn.go` — Serialized SQLite turn execution, `_do_requests` idempotency table, `_do_request_meta` pruning, `OpenFresh` preview.
- `gate.go` — Turn loop, group-commit batching, output gate, `LeaseBoundedReads`, `RequireDurable` / `Sync` barriers, checkpointing, `PublishAndRelease` handoff.
- `writebehind.go` — `wbState` deadline/flush/dirty-gauge logic and `markProvisional`.
- `cache.go` — `MaxOpenDBs` / `DiskHigh` / `DiskLow` slot reclamation, per-namespace `IdleTTL`, and background `sweep()`.
- `eviction.go` — Adapter over `internal/eviction` (`Controller` + non-nil pluggable `Policy` implementations including `static.go`: `static`, `adaptive`/`cost_wtinylfu`, `cost_s3fifo`, `wtinylfu`, `s3fifo`, `sieve`, `gdsf`, `hyperbolic`), dimension-routed Tier-1/Tier-2 sweeping, `actualDisk` tracking, write-behind early-flush triggers, and bounded Stage-1 restore reservations (`MaxConcurrentRestores`).
- `alarm.go` — Alarm scheduling (`HintSharded`), retry bookkeeping, and `TriggerAlarm`.
- `events.go`, `hub.go`, `stream.go`, `websocket.go`, `server.go` — Durable `EmitBroadcast` + zero-sequence `EmitEphemeral`/`BroadcastEphemeral`, WebSocket/gRPC streams, and HTTP/gRPC server handlers (`X-Actor-Sync`).
- `auth.go` — Client `AuthOptions` hooks, identities, per-frame stream authorization, and denial metrics.

## Invariants

1. **Lock order:** `Manager.mu` (`m.mu`) guards `m.actors`, `m.alarms`, `m.open`, `m.disk`, `m.bytes`, and instance flags (`closed`, `closing`, `open`, `disk`, `calls`). Never perform SQLite work, object-store I/O, or wait on `<-a.done` while holding `m.mu`.
2. **No external I/O inside turns:** Handler turns run serially inside `BEGIN IMMEDIATE` (durable / SQL-backed ephemeral) or the single-writer mailbox (pure-RAM ephemeral). Side effects use `Turn.AfterCommit` (best-effort) or an outbox persisted in SQLite.
3. **Dirty write-behind safety & manual sync:**
   - Dirty actors (`a.dirty.Load() == true`) must never be considered `idle()` for DB close.
   - If `case <-a.closeDB:` declines a close, it **must** reset `a.closing = false` under `m.mu`.
   - Provisional replies transfer captured LTX bytes into `batch.retainedBytes` (`replyProvisional` / `releaseRetained`) so memory budgets hold until flushed.
   - `errCaptureBudget` must flush queued `pending.files` before exiting (`len(pending.results) == 0 && len(pending.files) == 0`).
   - Clean reads in write-behind namespaces must not arm the write-behind flush timer.
   - `WithRequireDurable` (`X-Actor-Sync` / `x-actor-sync`) must travel in `context.Context` / transport headers only — never mutate `Request.Metadata` (which is hashed into `_do_requests` idempotency fingerprints). `Turn.EmitEphemeral` is permitted on provisional turns without forcing a CAS flush; `Turn.RequireDurable()` and `Manager.Sync` force an immediate CAS flush.
4. **Lease-bounded reads:** Never bypass `s.Validate` for `RequireDurable: true` or `alarmHint != ""` reads; always invoke `ValidateLocal` (0 RTTs) when the session supports it.
5. **Ephemeral actor & `EphemeralKV` safety:**
   - Ephemeral namespaces must make 0 per-turn `Publish`/`Validate` calls (and 0 `Publisher` calls altogether when `RendezvousRouting: true`), and reject durable-only options (`Alarm`, `WriteBehindWindow`, `IdempotencyWindow`, `RequireDurable`, `LeaseBoundedRead`, `Sync`, stream `AfterSeq > 0`) as well as `RendezvousRouting: true` on durable namespaces.
   - `EphemeralKVDefinition` must keep `Migrations: nil` and `Snapshot: nil` (never touching SQLite, disk, or handoff blobs) and zero value bytes (`clear`) on delete, expiry, and `OnDeactivate`.
6. **Library defaults:** An empty `Eviction.Policy` means `adaptive`, like the server. Keep default `MaxActors = 256`, `GrowthReserveBytes = 32 MiB`, and `RestoreReserveBytes = 0` (`16 MiB`, or `1 GiB` with the `static` policy) unchanged so `scripts/kind/single.py` and `actor/cache_test.go` bounds hold.

## Recipe: Adding a New `actor.Options` Field

1. Add the field and exported doc comment to the matching scoped sub-struct in `actor/actor.go` (`CacheOptions`, `AdmissionOptions`, `DurabilityOptions`) or `actor/eviction.go` (`EvictionConfig`) + default in `Options.defaults()`.
2. Add env parsing, validation, and catalog metadata in the matching subsystem file under `internal/config/` (`actor.go`, `eviction.go`, `storage.go`, `alarms.go`, or a new subsystem file wired into `runtime.go` and `catalog.go` — never flat on `config.Runtime`). Set `durableOnly: true` on durable-only specs so `DurableOnlyEnvVars` and `godo -help-config` stay in sync automatically.
3. Wire the mapping in root `config.go` (`fromRuntime`); touch `cmd/godo/main.go` only if the field also needs CLI-level behavior.
4. Add unit/regression tests in `internal/config/runtime_test.go` and `actor/`.
