# Playbook: pre-merge invariant review checklist

Use this checklist before opening or merging any non-trivial change to `actor/`, `durable/`, `internal/store/`, `internal/cluster/`, or `cmd/`. For deeper package invariants, see [`actor/AGENTS.md`](../../actor/AGENTS.md), [`durable/AGENTS.md`](../../durable/AGENTS.md), and [`internal/store/AGENTS.md`](../../internal/store/AGENTS.md).

Start with the [design and review questions](../engineering.md#design-and-review-questions) and verify alignment with [`VISION.md`](../../VISION.md). If a change conflicts with the vision, update `VISION.md` in its own pull request first.

## 1. Ownership, fencing, and lifecycle

- [ ] Does `PublishAndRelease` leave `session.Close` able to close `s.image`, clear `s.tracker`, and remove `s.key` from `p.active`?
- [ ] Do read-only fast paths (lease-bounded reads) still enforce strong `Validate` for `RequireDurable: true` and non-empty `alarmHint` calls, and call `ValidateLocal` to check `!closed`, `!released`, `tracker != nil`, `expected == s.m.Latest.Head`, and `lease.live()`?
- [ ] Does `claim()` takeover preserve any existing `.ack` timestamp rather than overwriting it with late wall-clock time?

## 2. Retention garbage collection, compaction, and restore

- [ ] Does every path that can leave an object unneeded call `remind` (`durable/cleanup.go`) before the upload or deletion? Does cleanup write the next reminder before it deletes the current one?
- [ ] Does a `PITR_WINDOW_DAYS` change go through `apply` (`durable/window.go`) without shortening an earlier promise? Does `claim` read `leader.json` before the clock, while cleanup reads the clock before `leader.json` and writes `leader.json` before deleting history of an ownerless actor?
- [ ] With `PITR_WINDOW_DAYS=0` (the default), does `deleteOlder` (`durable/replaced.go`) delete replaced objects only after the installing compare-and-swap (CAS) succeeds? With history enabled, do `historyBase` (`durable/sparse.go`) and `collect` keep all promised saves?
- [ ] Do `floor` and `collect` in `durable/retention.go` work on compacted actors without requiring per-batch `.ack` files?
- [ ] After garbage collection deletes pre-snapshot `.seg` and `.ltx` objects (`TXID <= floor`), do cold restore (`restore`) and `doctl export` (latest, `--at-txid`, and `--at-time`) still succeed?
- [ ] Are `ParentHash`, `SourceHash`, and `DataHash` verified across every journal entry and `.seg` boundary? Is `earlier` treated only as a read-ahead hint and never trusted instead of `prev_seg`?

## 3. Write-behind, admission, and concurrency

- [ ] Are dirty write-behind actors excluded from `idle()`, and does a declined `case <-a.closeDB:` reset `a.closing = false`?
- [ ] Do eviction changes preserve the `adaptive` default, `static` legacy timers, dimension-routed zero-`PUT` Tier-1 demotion, pinned and dirty exclusions, `IsMemSaturated` at 92% container RAM for `429` admission shedding, early-flush for dirty write-behind actors, lease and fencing invariants, and the 8-scenario simulation matrix (`0` unexpected `429` responses)?
- [ ] On `errCaptureBudget`, are queued provisional `pending.files` flushed instead of dropped? Are retained LTX bytes charged against `a.bytes` and `m.bytes` until publication finishes?
- [ ] Do clean reads in write-behind namespaces avoid arming the write-behind flush timer, and does `pending.deadline` exceed `wbState.window` (`actor/writebehind.go`)?
- [ ] Is the shared `Publisher` hook `gcRouter` accessed atomically with no `-race` warnings?
- [ ] Does `Router.ownerShared` (`internal/cluster/router.go`) isolate caller cancellation and clean up on panic?

## 4. Client authorization and telemetry

- [ ] Does every new client action or WebSocket frame type pass `AuthOptions` (`actor/auth.go`) before admission with its own `Action`, while peer, alarm, and `App.Invoke` traffic stay outside client authorization?
- [ ] Do all logs, metrics, and spans go through the runtime's `telemetry.Telemetry` (`internal/telemetry/telemetry.go`), with fixed label sets and no credentials?

## 5. Storage adapters and configuration

- [ ] Are HTTP `409`, `404`, and `412` responses classified by both HTTP status and service error code (`ConditionalRequestConflict`, `NoSuchKey`, `BlobAlreadyExists`, and `ConditionNotMet`)?
- [ ] Are all new environment variables centralized in `internal/config` (split by subsystem, such as `actor.go`, `storage.go`, and `alarms.go`) with strict `0` or `1` validation and `-local` rejection where applicable?
- [ ] Is an alarm hint written before the save that needs it, and deleted only after `leader.json` shows that no save can need it? No repair pass restores a lost hint. Alarm shards are fixed at 16, and timers use `alarmHorizon` (5 minutes and 30 seconds).
