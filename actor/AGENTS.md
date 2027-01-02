# `actor/` Agent Guide

This package implements the per-actor SQLite runtime: lifecycle registry,
serialized turns, group-commit output gate, opt-in write-behind, admission &
disk cache, resumable streams, and alarms.

## File Map

- `actor.go` — Public API (`Registry`, `Definition`, `Method`, `Turn`, `Head`, `Options`).
- `publisher.go` — `Publisher`, `Session` and their optional capabilities, resolved once per manager or activation.
- `manager.go` — Admission, activation, `Invoke`, `Evict`, `Drain`, provisional byte accounting.
- `cluster.go` — `Manager.Cluster`, the sealed operations for `internal/cluster`. Never add a public method that only the router needs.
- `turn.go` — Serialized SQLite turn execution, `_do_requests` idempotency table, `_do_request_meta` pruning (24 hours by default), preview of absent actors.
- `gate.go` — `turnLoop`: `run` owns the one `select`; `admission`, `startPublish`, `closeDB`, `handleCall` and `finishFlight` are its steps. Group-commit batching, vacuum before publication, output gate, lease-bounded reads (`fastRead`), checkpointing, `PublishAndRelease` handoff. A step's error ends the loop; only the loop goroutine touches its fields.
- `writebehind.go` — `wbState` deadline/flush/dirty-gauge logic and `markProvisional`.
- `cache.go` — `MaxOpenDBs` / `DiskHigh` / `DiskLow` slot reclamation and background `sweep()`.
- `eviction.go` — Adapter over `internal/eviction` (`Controller` + the `adaptive` and `static` `Policy`), dimension-routed Tier-1/Tier-2 sweeping, `actualDisk` tracking, write-behind early-flush triggers, and bounded Stage-1 restore reservations (`MaxConcurrentRestores`).
- `alarm.go` — Alarm scheduling, retry bookkeeping, and `triggerAlarm`.
- `stream.go`, `websocket.go`, `server.go` — WebSocket/gRPC streams and HTTP/gRPC server handlers.
- `events.go` — `Turn.EmitBroadcast` / `EmitEphemeral` and the client-side `Cursor`.
- `hub.go` — `StreamConfig`, stream tags and the per-actor subscriber hub.
- `size.go` — Large-database warning levels and `noteSize`.
- `volatile.go` — `NewVolatile`, the bounded in-memory publisher for local mode and tests.
- `failure.go` — Logs panics and errors of handlers, `AfterCommit` callbacks and alarms, which callers never see. Log a panic's type and stack, never its value.
- `auth.go` — Client `AuthOptions` hooks, identities, per-frame stream authorization, and denial metrics.

## Invariants

1. **Lock order:** `Manager.mu` (`m.mu`) guards `m.actors`, `m.alarms`, `m.open`, `m.disk`, `m.bytes`, and instance flags (`closed`, `closing`, `open`, `disk`, `calls`). Never perform SQLite work, object-store I/O, or wait on `<-a.done` while holding `m.mu`.
2. **No external I/O inside turns:** Handler SQL runs inside `BEGIN IMMEDIATE`. Side effects use `Turn.AfterCommit` (best-effort) or an outbox persisted in SQLite.
3. **Dirty write-behind safety:**
   - Dirty actors (`a.dirty.Load() == true`) must never be considered `idle()` for DB close.
   - If `case <-a.closeDB:` declines a close, it **must** reset `a.closing = false` under `m.mu`.
   - Provisional replies transfer captured LTX bytes into `batch.retainedBytes` (`replyProvisional` / `releaseRetained`) so memory budgets hold until flushed.
   - `errCaptureBudget` must flush queued `pending.files` before exiting (`len(pending.results) == 0 && len(pending.files) == 0`).
   - Clean reads in write-behind namespaces must not arm the write-behind flush timer.
4. **Lease-bounded reads:** Never bypass `s.Validate` for `RequireDurable: true` or `alarmHint != ""` reads; always invoke `ValidateLocal` (0 RTTs) when the session supports it, and `s.Validate` when it does not.
5. **Library defaults:** An empty `Eviction.Policy` means `adaptive`, like the server. Every other zero value also means the server default (`TestServerMatchesZeroOptions`). Keep default `GrowthReserveBytes = 32 MiB`, and `RestoreReserveBytes = 0` (`16 MiB`, or `1 GiB` with the `static` policy) unchanged so `scripts/kind/single.py` and `actor/cache_test.go` bounds hold.

## Recipe: Adding a New `actor.Options` Field

1. Add the field and exported doc comment to the matching scoped sub-struct in `actor/actor.go` (`CacheOptions`, `AdmissionOptions`, `DurabilityOptions`) or `actor/eviction.go` (`EvictionConfig`) + default in `Options.defaults()`.
2. Add env parsing, validation, and catalog metadata in the matching subsystem file under `internal/config/` (`actor.go`, `eviction.go`, `storage.go`, `alarms.go`, or a new subsystem file wired into `runtime.go` and `catalog.go` — never flat on `config.Runtime`). Set `durableOnly: true` on durable-only specs so `DurableOnlyEnvVars` and `godo -help-config` stay in sync automatically.
3. Wire the mapping in root `config.go` (`fromRuntime`); touch `examples/cmd/godo/main.go` only if the field also needs CLI-level behavior.
4. Add unit/regression tests in `internal/config/runtime_test.go` and `actor/`.
