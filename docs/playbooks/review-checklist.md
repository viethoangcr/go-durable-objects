# Playbook: Pre-Merge Invariant Review Checklist

Use this checklist before opening or merging any non-trivial change to `actor/`,
`durable/`, `internal/store/`, `internal/cluster/`, or `cmd/`. For deeper
package invariants, see [`actor/AGENTS.md`](../../actor/AGENTS.md),
[`durable/AGENTS.md`](../../durable/AGENTS.md), and
[`internal/store/AGENTS.md`](../../internal/store/AGENTS.md).

Start with the [vision](../../VISION.md#questions-for-a-design-or-review): a change that
conflicts with it needs a vision change first, however correct the code is.

## 1. Ownership, Fencing & Lifecycle
- [ ] Does `PublishAndRelease` leave `session.Close` able to close `s.image`,
  clear `s.tracker`, and remove `s.key` from `p.active`?
- [ ] Do read-only fast paths (lease-bounded reads) still enforce strong
  `Validate` for `RequireDurable: true` and `alarmHint != ""` calls, and call
  `ValidateLocal` (checking `!closed && !released && tracker != nil && lease.live()`)?
- [ ] Does `claim()` takeover preserve any existing `.ack` timestamp rather than
  overwriting it with late wall-clock time?

## 2. Retention GC, Compaction & Restore
- [ ] Does `durable/retention.go` (`floor` / `collect`) work on compacted
  actors without requiring per-batch `.ack` files?
- [ ] After GC deletes pre-snapshot `.seg` / `.ltx` objects (`TXID <= floor`),
  do cold restore (`restore`) and `doctl export` (latest, `--at-txid`,
  `--at-time`) still succeed?
- [ ] Are `ParentHash`, `SourceHash`, and `DataHash` verified across every
  journal entry and `.seg` boundary?

## 3. Write-Behind, Admission & Concurrency
- [ ] Are dirty write-behind actors excluded from `idle()` and does a declined
  `case <-a.closeDB:` reset `a.closing = false`?
- [ ] Do eviction changes preserve `EVICTION_POLICY=static` legacy timers,
  pinned/dirty exclusions, zero-PUT Tier-1 demotion, lease/fencing invariants,
  and the 8-scenario simulation matrix (`0` unexpected 429s)?
- [ ] On `errCaptureBudget`, are queued provisional `pending.files` flushed
  rather than dropped, and are retained LTX bytes charged against `a.bytes` /
  `m.bytes` until publication finishes?
- [ ] Do clean reads in write-behind namespaces avoid arming the write-behind
  flush timer, and does `pending.deadline` exceed `wbState.window`
  (`actor/writebehind.go`)?
- [ ] Is the shared `Publisher` hook `gcRouter` accessed atomically with no `-race`
  warnings?
- [ ] Does `Router.ownerShared` (`internal/cluster/router.go`) isolate caller
  cancellation and clean up on panic?

## 4. Client Auth & Telemetry
- [ ] Does every new client action or frame type pass `AuthOptions`
  (`actor/auth.go`) before admission, with its own `Action`, while peer, alarm
  and `App.Invoke` traffic stays outside client auth?
- [ ] Do logs, metrics and spans go through the runtime's `telemetry.Telemetry`
  (`internal/telemetry/telemetry.go`), with fixed label sets and no credentials?

## 5. Storage Adapters & Configuration
- [ ] Are HTTP `409` / `404` / `412` classified by **both** status and service
  error code (`ConditionalRequestConflict`, `NoSuchKey`, `BlobAlreadyExists`,
  `ConditionNotMet`)?
- [ ] Are all new env vars centralized in `internal/config` (split by subsystem,
  e.g. `actor.go`, `storage.go`, `alarms.go`) with strict `0`/`1` validation and
  `-local` rejection?
- [ ] Is an alarm hint still written before the save that needs it, and deleted only
  after `leader.json` showed that no save can need it? Nothing restores a lost hint.
