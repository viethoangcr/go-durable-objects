# Implicit State Machines

`godo` encodes most lifecycle state in flags, timestamps, and immutable
records rather than explicit `status` enums. This reference collects the state
machines that are **not** already drawn in
[`architecture.md`](../architecture.md) (actor residency and the v2
publication path), [`reference/evolution-v1-to-v3.md`](evolution-v1-to-v3.md)
(resident lifecycle), or [`rfcs/adaptive-eviction.md`](../rfcs/adaptive-eviction.md)
and [`rfcs/eviction-policies-comparison.md`](../rfcs/eviction-policies-comparison.md)
(policy selection, pressure bands, and comparison).

The table lists the source files for every state machine. Transition labels
show the event and its guard; failure and ambiguous-outcome edges are included
so the diagrams match the recovery behavior in the code.

| Area | State machine | Sources |
| --- | --- | --- |
| Runtime | Request call | `actor/manager.go`, `actor/gate.go`, `actor/turn.go` |
| Runtime | Idempotency record | `actor/turn.go` |
| Runtime | Write-behind dirty buffer | `actor/writebehind.go`, `actor/gate.go` |
| Runtime | Stream subscription | `actor/stream.go`, `actor/hub.go`, `actor/events.go`, `internal/cluster/stream.go` |
| Runtime | Alarm | `actor/alarm.go`, `actor/gate.go`, `durable/scanner.go` |
| Runtime | Alarm hint index | `durable/publish_v1.go`, `durable/publish_v2.go`, `durable/alarm.go` |
| Runtime | Eviction pressure band | `internal/eviction/pressure.go` |
| Runtime | Eviction policy entry queues | `internal/eviction/s3fifo.go`, `internal/eviction/wtinylfu.go`, `internal/eviction/sieve.go` |
| Runtime | SQLite working copy | `internal/sqlite/db.go`, `internal/sqlite/wal.go`, `internal/ltxlog/tracker.go` |
| Runtime | Schema bootstrap and migration | `actor/turn.go`, `actor/actor.go`, `internal/sqlite/db.go` |
| Runtime | Actor handle close and release handshake | `actor/cache.go`, `actor/gate.go`, `actor/manager.go` |
| Storage | Manifest, generation, and deletion | `durable/publisher.go`, `durable/publish_v1.go`, `durable/publish_v2.go` |
| Storage | Manifest journal entry placement | `durable/publish_v2.go`, `durable/journal.go`, `durable/history.go` |
| Storage | Durable session, compaction, and release | `durable/publisher.go`, `durable/compact.go`, `durable/publish_v1.go`, `durable/publish_v2.go` |
| Storage | PITR observation receipt | `durable/confirmation.go`, `durable/publish_v2.go`, `durable/publisher.go`, `durable/compact.go` |
| Storage | Conditional write settlement | `internal/store/settle.go` |
| Cluster | Node lease, drain, and fence | `durable/lease.go`, `internal/cluster/router.go`, `cmd/godo/server.go` |
| Cluster | Owner takeover observation | `durable/lease.go` |
| Cluster | Peer membership and route cache | `durable/lease.go`, `internal/cluster/router.go`, `internal/cluster/peer.go` |
| Cluster | Router call attempt and retry | `internal/cluster/router.go`, `internal/cluster/peer.go` |
| Cluster | Peer connection pool | `internal/cluster/router.go`, `internal/cluster/peer.go` |

## Runtime

### 1. Request call

A `call` is admitted into an actor's bounded mailbox, claimed by the single
turn loop, and either answered directly or held in a pending publication
batch. The `claimed` CAS and the buffered `result` channel are the implicit
state transitions.

```mermaid
stateDiagram-v2
    [*] --> Queued: enqueue clones request and charges bytes
    Queued --> Executing: turn loop wins claimed CAS before expiry
    Queued --> Abandoned: caller timeout wins claimed CAS or caller cancels
    Queued --> Replied: gate rejects expired or write-behind-missed call before execute
    Abandoned --> Done: turn loop discards queued call and releases bytes
    Executing --> AwaitingGate: result held in pending batch for validation or CAS
    Executing --> ProvisionalReplied: safe write-behind mutation or dirty read replies provisional=true
    AwaitingGate --> Replied: batch gate succeeds after stream events broadcast
    AwaitingGate --> Failed: publish/validate error or incarnation exit
    Executing --> Failed: turn loop exits (broken SQLite, capture budget, lease fence)
    ProvisionalReplied --> [*]
    Replied --> [*]
    Failed --> [*]
    Done --> [*]
```

- `Queued` calls are capped by `MaxRequests`, `MaxBytes`, and
  `MaxTotalBytes`. `MaxWait` only bounds the queue wait: once the turn loop
  wins `claimed`, a timed-out caller stops timing out and waits for the
  publication gate.
- `Abandoned` means the caller returned early; the call remains in the
  mailbox until the turn loop discards it (or the incarnation finishes) so
  byte accounting and ordering stay intact.
- `ProvisionalReplied` is the opt-in write-behind path: the caller already has
  a response with `provisional=true` without entering `AwaitingGate`. Safe
  mutations retain their captured LTX bytes in the batch until CAS completes;
  safe reads while dirty reply directly. See the dirty-buffer diagram below.
- `Replied` from `AwaitingGate` happens only after stream events on the batch
  are dispatched in order. `AfterCommit` effects run on the caller goroutine
  after the gate; lease loss can turn a would-be success into `ErrUnavailable`
  before the final reply.

### 2. Idempotency record

Mutation keys are stored in `_do_requests` in the same SQLite transaction as
the handler's writes. `Definition.IdempotencyWindow` adds the optional
monotonic pruning watermark in `_do_request_meta` and
`_do_request_watermark`.

```mermaid
stateDiagram-v2
    [*] --> Unseen
    Unseen --> Unseen: handler, migration, or commit error rolls back
    Unseen --> Bound: mutation commits key, fingerprint, and response in one transaction
    Bound --> Bound: same key and same fingerprint replays stored response
    Bound --> Bound: same key and different fingerprint returns ErrConflict
    Bound --> Unseen: window elapsed, pruned on a later new-key mutation
    Bound --> Unseen: DeleteAll or a new generation resets SQLite state
```

- A replay never re-executes the handler, `AfterCommit` effects, or stream
  event emission.
- Pruning runs only when a new key enters the mutation path and
  `IdempotencyWindow > 0`. The cutoff is `now - window`, never moves backward,
  and deletes at most 16 expired keys per transaction.
- A provisional reply is not durable until its batch CAS commits. A crash
  before flush restores the prior manifest, so the key and response are gone
  together with the provisional write.

### 3. Write-behind dirty buffer

In a write-behind namespace (`WriteBehindWindow > 0`), safe mutations return
before publication while the actor accumulates a dirty batch. The actor's
`dirty`, `dirtySince`, and `wbState.deadline`/`missed` fields are the state.

```mermaid
stateDiagram-v2
    [*] --> Clean
    Clean --> Dirty: safe mutation replies provisional, dirty=true, deadline=now+window
    Dirty --> Dirty: more safe mutations retain LTX bytes (keep first dirty deadline)
    Dirty --> Dirty: safe read replies provisional=true directly without arming a timer
    Dirty --> Missed: now > wb.deadline at next call sets missed and rejects that call
    Dirty --> Flushing: deadline, byte cap, early flush, non-provisional call, or drain
    Missed --> Flushing: dirty batch is selected for publication
    Flushing --> Clean: CAS succeeds with no pending dirty files, clearing dirty and missed
    Flushing --> Dirty: CAS succeeds with a newer pending dirty group
    Flushing --> Failed: publish error or outcome unknown, releasing retained bytes
    Clean --> Flushing: non-provisional turn, validation read, or drain with pending batch
    Clean --> Clean: read-only turn validates without becoming dirty
    Failed --> [*]
```

- `canProvisional` requires a live manager, unchanged schema and alarm
  hint, no stream events, no `AfterCommit` effects, no handler error, no
  `RequireDurable`, and capacity under `MaxDirtyActors` when clean. Any turn
  rejected by these guards, or by pressure/admission, travels the durable
  `Clean --> Flushing` path.
- The first dirty mutation arms one timer for `deadline` minus
  `min(1s, window/5)`. Every dirty mutation ensures `pending.deadline` is at
  least `wb.deadline + 10s` and retains captured LTX bytes in
  `batch.retainedBytes`; subsequent mutations do **not** reset `wb.deadline`.
- Hitting half of `MaxBatchBytes` or half of `MaxBytes` removes the timer
  (force flush). Pressure sweeps can also send `flushWB` to the oldest dirty
  actors. `Dirty` actors are never considered idle for handle close or
  eviction.
- `Missed` rejects the call that crossed the deadline; while `missed` stays
  set, later mutations reject early with `ErrOverloaded`. `onFlightDone`
  clears `dirty` and `missed` when the in-flight batch completes with no
  pending files, even if no new call arrives.
- When a publication finishes and another dirty group is still pending,
  `onFlightDone` sets the new deadline from `pending.firstDirtyAt + window`,
  not from the acknowledgment time. `failed` covers a failed or ambiguous
  publication; the actor loop exits and `retainedBytes` is released.

### 4. Stream subscription

A `subscription` moves from handshake and ownership resolution into a fixed
snapshot replay, then into a bounded live queue. The `out` channel (64 frames
and 256 KiB), `cursor`, fixed `head`, and replay `page` are the implicit state.

```mermaid
stateDiagram-v2
    [*] --> SlotReserved: ServeStream admits under MaxStreams
    SlotReserved --> Handshaking: wait up to 10s for a valid subscribe frame
    Handshaking --> Closed: bad frame, timeout, invalid key, unknown namespace, fenced
    Handshaking --> Routing: subscribe frame valid, 30s routing deadline starts
    Routing --> Closed: route fails, owner moves, handshake timeout, or invalid epoch
    Routing --> Replaying: local subscribe registers in actor hub before snapshot read
    Replaying --> Replaying: serve 16-row pages up to fixed head
    Replaying --> Live: cursor reaches head
    Replaying --> Closed: invalid cursor, missing sequence, owner lost, or slow consumer
    Live --> Live: deliver seq == cursor+1, skip seq <= cursor, pass seq 0 control frames
    Live --> Live: owner handles ping, attach, ephemeral.broadcast, and invoke
    Live --> Closed: client cancel, owner loss, drain, application error, slow queue
    Closed --> [*]: remove stream slot and hub membership
```

- The first `Recv` returns `subscribed` with `HeadSeq`; it does not advance the
  cursor. Replay is capped at the head observed during registration, even if
  newer commits arrive while pages are read.
- `offerLocked` never blocks a writer. A frame larger than 32 KiB, a queue
  over 256 KiB, or a full 64-frame queue removes the member and cancels it.
- A proxy transport failure after the handshake closes the owner-side
  subscription as well; losing the owner epoch or draining also cancels it.
  Only the read-only handshake is retried by `Router.Stream` (up to five
  attempts); after `subscribed`, reconnect and cursor advancement belong to
  the client. A client cursor step ignores `seq <= cursor`, applies
  `seq == cursor+1` before advancing, and returns `ErrUnavailable` without
  moving the cursor on a gap.

### 5. Alarm

One durable alarm per actor is stored in `_do_meta` (due time, retry count
`0..6`, and the exact hint) and mirrored in `Head.Alarm`. Delivery is at least
once; an unconfirmed attempt leaves the old schedule intact for rediscovery.

```mermaid
stateDiagram-v2
    [*] --> Unscheduled
    Unscheduled --> Scheduled: SetAlarm in a committed turn (retry_count=0, fresh hint)
    Scheduled --> Scheduled: SetAlarm replaces schedule and resets retries
    Scheduled --> Unscheduled: DeleteAlarm commits
    Scheduled --> Running: due hint discovered, epoch and SQLite hint match
    Scheduled --> Scheduled: stale hint or not yet due is a no-op
    Running --> Running: duplicate TriggerAlarm is ignored while attempt is in flight
    Running --> Scheduled: context canceled (fence, drain, or caller cancel), old schedule remains
    Running --> Committing: external AlarmHandler returns success with AlarmTurn, or fails
    Committing --> Unscheduled: success deletes old schedule and commits AlarmTurn
    Committing --> Scheduled: AlarmTurn reschedules via SetAlarm
    Committing --> Scheduled: failure with retry_count < 6 schedules 2s<<retry_count and new hint
    Committing --> Unscheduled: failure at retry_count 6 is exhausted and clears schedule
    Committing --> UnknownOutcome: publish error with unknown outcome
    UnknownOutcome --> Unscheduled: CAS landed (delete/apply or exhausted commit)
    UnknownOutcome --> Scheduled: CAS did not land (old schedule) or retry/reschedule CAS landed
    Committing --> Scheduled: concurrent SetAlarm leaves new schedule in place
    Committing --> Unscheduled: concurrent DeleteAlarm leaves cleared schedule in place
    Scheduled --> Scheduled: RepairAlarms recreates a missing hint from the manifest
```

- `TriggerAlarm` runs a fenced strong read first, then the external handler
  outside SQLite under a 15-minute deadline, then a short mutation turn that
  rechecks the exact hint. A concurrent replacement or cancellation makes the
  old attempt stale, so it commits nothing.
- After a confirmed handler rollback, `AlarmTurn` error, `Turn.Abort()`, or
  panic, the turn loop runs `retryAlarm` in a fresh transaction under the same
  epoch and hint. An abort or panic in `AlarmTurn` also drains and evicts the
  incarnation. A lost publication reply does not prove rollback; the loop does
  not issue a second retry turn, but if the retry or delete CAS landed the
  schedule state is already committed (a lost reply can consume a retry).
- The final success commit calls `DeleteAlarm` before `AlarmTurn`, so an
  `AlarmTurn` that calls `SetAlarm` leaves a fresh scheduled alarm; a stale
  commit caused by concurrent `DeleteAlarm` leaves the actor unscheduled.
- Retry counts are `0` for the initial attempt; failures schedule delays of
  `2, 4, 8, 16, 32, 64` seconds for retry counts `0..5`, and failure at count
  `6` clears the alarm (seven failed attempts total).

### 6. Alarm hint index

The wake index under `meta/alarms/` is advisory: SQLite `_do_meta` and the
published manifest are authoritative. Each hint object is immutable and its
body is the manifest transition guard that protects the pre-commit wake.

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> StagedPrecommit: publish stages hint body=pre-transition guard before manifest CAS
    StagedPrecommit --> Active: manifest CAS commits Head.Alarm=hint
    StagedPrecommit --> StagedPrecommit: scanner keeps hint while body matches manifest transition
    StagedPrecommit --> Deleted: a different transition commits, so scanner deletes stale hint
    Active --> Retired: publish or DeleteAll retires replaced head alarm after CAS
    Retired --> Deleted: cleanHints deletes retired key, or due scan collects it
    Active --> Missing: manifest references hint, but object is absent
    Missing --> Active: RepairAlarms recreates hint with body=manifest transition
    Active --> Deleted: deleted generation, replaced head, or mismatched guard is cleaned up
    Deleted --> [*]
```

- A hint key includes ascending due milliseconds, namespace hash, actor ID,
  generation, and a fresh nonce, so a delayed unconditional delete cannot
  remove a later schedule.
- `scanAlarms` walks only hints at or before `now` (the ascending prefix lets
  it stop early). For an unreferenced hint it reads the body and deletes only
  when the body differs from the current manifest transition, leaving a
  pre-commit wake alone while its CAS guard is still live.
- `retireHint` uses a 256-slot queue. Overflow is harmless: the due scan also
  deletes abandoned and superseded hints. `RepairAlarms` runs on the shard-zero
  owner at startup and every minute, independent of the hint index.

### 7. Eviction pressure band

For non-static policies, `internal/eviction.Controller` smooths the maximum
dimension score with EWMA (`alpha=0.3`) and tracks a `Band` with asymmetric
hysteresis. Upward changes jump directly to the target band; downward changes
step one band at a time after three consecutive evaluations below the current
band's exit threshold. The RFC summarizes band actions; this section adds the
exact EWMA hysteresis transitions.

```mermaid
stateDiagram-v2
    [*] --> Abundant: NewController starts at Abundant (first Evaluate sets EWMA and may jump up)
    Abundant --> Elevated: ewma >= 0.50 and < 0.75
    Abundant --> Scarce: ewma >= 0.75 and < 0.90
    Abundant --> Critical: ewma >= 0.90
    Elevated --> Critical: ewma >= 0.90
    Elevated --> Scarce: ewma >= 0.75 and < 0.90
    Elevated --> Elevated: ewma >= 0.42 holds below-exit count at zero
    Elevated --> Elevated: ewma < 0.42 for fewer than 3 sweeps
    Elevated --> Abundant: ewma < 0.42 for 3 consecutive sweeps
    Scarce --> Critical: ewma >= 0.90
    Scarce --> Scarce: ewma >= 0.67 holds below-exit count at zero
    Scarce --> Scarce: ewma < 0.67 for fewer than 3 sweeps
    Scarce --> Elevated: ewma < 0.67 for 3 consecutive sweeps
    Critical --> Critical: ewma >= 0.82 holds below-exit count at zero
    Critical --> Critical: ewma < 0.82 for fewer than 3 sweeps
    Critical --> Scarce: ewma < 0.82 for 3 consecutive sweeps
```

- Thresholds are `Abundant < 0.50`, `Elevated 0.50..0.75`, `Scarce
  0.75..0.90`, `Critical >= 0.90`; exit thresholds are `0.42`, `0.67`, and
  `0.82` respectively. Each evaluation updates `belowExitCount`; a rise or a
  value not below the exit threshold resets it.
- The smoothed band is exposed as telemetry and hysteresis state; it does
  **not** gate the sweep. The returned `SweepPlan` is computed from raw
  percentage thresholds on the same snapshot: FD/open-DB/growth-reserve
  pressure routes only to Tier-1 demotion and early flush, while instantaneous
  memory or actual-disk pressure can trigger Tier-2 eviction. Instantaneous
  memory saturation (`>= 92%`) also sheds cold admission without waiting for
  the smoothed band.

### 8. Eviction policy entry queues

Non-static Tier-2 policies keep implicit per-entry queue states even though
the public lifecycle is still `Hot -> WarmDormant -> Evicted`. `s3fifo` and
`cost_s3fifo` share S3-FIFO; `wtinylfu`, `adaptive` (`cost_wtinylfu`) share
W-TinyLFU; `sieve` uses one visited bit per tier.

```mermaid
stateDiagram-v2
    [*] --> ProbationS: OnAdmit when ID not in Ghost G
    ProbationS --> MainM: victim scan promotes freqS3>0 entry, freq resets to 0
    ProbationS --> ProbationS: hit increments freqS3 up to 3
    MainM --> MainM: hit increments freqS3 up to 3
    MainM --> MainM: victim scan decrements freqS3>0 and moves entry to front
    ProbationS --> GhostG: evicted from S (freqS3==0 or cost-sampled), ID enters ghost FIFO
    MainM --> Evicted: evicted from M when freqS3==0 or cost-sampled
    GhostG --> MainM: re-admitted while still in ghost FIFO
    GhostG --> [*]: dropped when ghost FIFO exceeds capacity
    Evicted --> [*]
```

```mermaid
stateDiagram-v2
    [*] --> Window: OnAdmit and CMS increment
    Window --> Window: hit moves to LRU front and increments CMS
    Window --> Probation: window exceeds winCap, oldest entry demoted
    Probation --> Protected: hit moves to protected front, CMS increment
    Protected --> Protected: hit moves to LRU front and increments CMS
    Protected --> Probation: protected exceeds protCap, oldest entry demoted
    Window --> Evicted: evicted (CMS <= probation) or probation has no eligible candidate
    Probation --> Evicted: evicted (CMS < window) or window has no eligible candidate
    Protected --> Evicted: fallback when window and probation have no eligible candidate, or cost-sampled
    Evicted --> [*]
```

```mermaid
stateDiagram-v2
    [*] --> Unvisited: OnAdmit enters FIFO with visited=false
    Unvisited --> Visited: hit sets visited=true
    Visited --> Visited: further hits keep visited=true
    Visited --> Unvisited: eviction hand clears visited for a second chance
    Unvisited --> Evicted: eligible unvisited entry selected
    Evicted --> [*]
```

- S3-FIFO promotes from `ProbationS` to `MainM` during an eviction scan, not
  on the hit itself; only evictions from `S` enter `GhostG`. The cost variant
  samples eligible entries by cost density when `actualDisk` is binding, so it
  can evict a `ProbationS` or `MainM` entry with nonzero frequency directly,
  then falls back to the same queue scan.
- Base W-TinyLFU compares the oldest eligible `Window` and `Probation` entries
  by Count-Min Sketch estimate and evicts `Protected` only when neither
  exists; the cost variant bypasses queue ordering when `diskPressure` samples
  all eligible entries (so it can evict a `Protected` entry directly). The
  sketch is 4-bit saturating and halves all counters after
  `max(1000, 10*capacity)` increments.
- SIEVE Tier 1 and Tier 2 each have their own visited bit. Warming a
  `WarmDormant` actor clears its Tier-1 visited bit and re-inserts it at the
  front; Tier 2 prefers already-warm (`!Open`) entries before hot entries.
- `gdsf`, `hyperbolic`, `cost_s3fifo`, and `cost_wtinylfu` also keep score
  timestamps or sample rings, but victim choice is a scoring rule rather than
  another persistent entry state.

### 9. SQLite working-copy incarnation

Each actor has one `sqlite.DB` working copy. Its `inTurn`, `broken`,
`readOnly`, and WAL `tail` fields enforce the single-writer, capture-before-
publish contract.

```mermaid
stateDiagram-v2
    [*] --> HealthyIdle: Open verifies sidecars absent and tracker checksum matches head
    HealthyIdle --> ReadOnlyTurn: Read starts read-only or Preview starts writable setup then flips read-only
    HealthyIdle --> WriteTurn: Turn begins SQLite transaction
    ReadOnlyTurn --> HealthyIdle: Read commits no-op tx or Preview always rolls back
    ReadOnlyTurn --> Broken: commit, rollback, or capture error
    WriteTurn --> HealthyIdle: handler error or context cancel rolls back cleanly
    WriteTurn --> Broken: rollback failure sets broken and returns ErrBroken
    WriteTurn --> Capturing: handler and context OK, broken=true guard before Commit
    Capturing --> HealthyIdle: Commit and WAL capture succeed, tracker position advances
    Capturing --> Broken: Commit or capture fails, ErrBroken returned
    HealthyIdle --> Checkpointing: Checkpoint at durable position when WAL tail > 8 MiB
    Checkpointing --> HealthyIdle: TRUNCATE checkpoint succeeds and tail resets
    Checkpointing --> Broken: busy, incomplete, or checkpoint error
    HealthyIdle --> Closed: Close at durable position, or Discard
    Broken --> Closed: Discard, caller must restore from manifest
    Closed --> [*]
```

- `Preview` permits setup writes, flips to read-only for the callback, and
  always returns a sentinel error so SQLite rolls the whole transaction back.
  This is how first reads see migrations without committing user schema.
- While `inTurn` is true, the authorizer allows only reads in read-only mode
  and blocks transactions, savepoints, attach/detach, and non-allowlisted
  pragmas. The commit hook blocks implicit commits from `INSERT OR ROLLBACK`
  style statements.
- `broken` is set **before** `tx.Commit()` and cleared only after WAL capture
  and LTX encoding succeed. Any error after that commit/capture boundary
  returns `ErrBroken` and forces the incarnation to discard its working
  directory and restore again; a failed rollback also sets `broken`.
- `HealthyIdle` after `WriteTurn` returns to the same directory; the WAL tail
  retains speculative frames until `Checkpoint` is called with the exact
  manifest-confirmed position. Checkpoint with a mismatched position returns
  `ErrPending`.

### 10. Schema bootstrap and migration

A manifest head carries `Head.Schema`, the committed SQLite `user_version`.
`OpenFresh`, read-only previews, eager baselines, and first-mutation
migrations are the implicit states around schema zero.

```mermaid
stateDiagram-v2
    [*] --> Uninitialized: acquire returns empty head with position zero and schema zero
    [*] --> BaselinePublished: restore existing schema-zero head with position
    [*] --> SchemaCommitted: restore existing migrated head
    Uninitialized --> Previewing: OpenFresh check or first read previews migrations
    Previewing --> Uninitialized: rollback discards schema and setup, schema stays zero
    Previewing --> BaselinePublished: rollback preserves batch-1 head and schema zero
    Uninitialized --> BaselinePublished: eager activation commits _do_requests and publishes batch 1
    BaselinePublished --> Previewing: read-only turn with schema zero previews migrations and rolls back
    Uninitialized --> SchemaCommitted: first mutation creates _do_requests and commits migrations atomically
    BaselinePublished --> SchemaCommitted: first new mutation commits migrations atomically
    SchemaCommitted --> SchemaCommitted: new mutation upgrades if len(Migrations) > Schema, replay never migrates
    [*] --> Rejected: restored manifest schema exceeds registry migrations
    Rejected --> [*]
```

- Cold activation rejects `head.Schema > len(Def.Migrations)` before opening
  SQLite. `db.Preview` runs migration setup with write permission, flips to
  read-only, executes the read callback, and always rolls back; a read never
  commits user schema or `_do_requests`.
- Without `OpenFresh`, activation eagerly commits an empty `_do_requests`
  table and publishes batch 1 (still schema 0, no user migrations). With
  `OpenFresh`, even that runtime table is deferred until the first mutation.
  A cold read on an absent actor then skips the baseline PUT, but the initial
  claim CAS still writes `leader.json` (one PUT, not zero).
- A mutation with an existing idempotency key is a replay: it runs before
  `mutate` and therefore does not migrate. The first new mutation runs all
  pending migrations and the handler in one SQLite transaction, verifies
  `PRAGMA user_version == next.Schema`, and publishes the updated schema in
  the same manifest CAS.
- Once a schema version is published, rolling back to a binary whose
  `len(Migrations)` is smaller fails activation with "committed schema exceeds
  supported version"; keep compatible owners for committed schema versions.

### 11. Actor handle close and release handshake

The residency diagram in [`architecture.md`](../architecture.md) shows the
coarse `Hot`/`IdleClosed`/`Draining` lifecycle. The per-instance `open`,
`closing`, `closed`, and `releasing` flags add a declined-close loop and a
separate final release signal.

```mermaid
stateDiagram-v2
    [*] --> HandleOpen: activation claims slot (open=true), restores, and opens SQLite
    HandleOpen --> CloseRequested: idle close, Tier-1 demotion, or handle pressure sets closing=true
    CloseRequested --> HandleOpen: dirty, pending batch, or flight exists -> closing=false
    CloseRequested --> HandleClosed: clean at published position -> db.Close and closedDB
    HandleClosed --> HandleOpen: next call reopens local SQLite (0 GETs) and reclaims slot
    HandleOpen --> Releasing: Evict, Drain, or capacity sets releasing=true and drains inbox
    HandleClosed --> Releasing: Evict, Drain, or capacity
    HandleOpen --> Finished: fatal loop error or lease fence exits turn loop
    HandleClosed --> Finished: fatal loop error or lease fence exits turn loop
    Releasing --> Finished: inbox drained, final dirty flight uses PublishAndRelease
    Finished --> [*]: finish deletes actor, releases slots, fails remaining calls
```

- `CloseRequested` must either close the handle or reset `closing=false`; a
  declined close that leaves `closing=true` would permanently reject new
  calls as overloaded. Dirty write-behind actors and actors with pending or
  in-flight publication never accept a close.
- `HandleClosed` still keeps the actor's disk reservation, generation, and
  session; a later call reopens the local SQLite file and checks its checksum
  without object-store GETs. A missing or corrupt idle copy fails the current
  request with `ErrUnavailable`; a later request activates again from the
  manifest.
- `Releasing` requires an idle, stream-empty actor for `Evict`; `Drain` marks
  every actor releasing after streams are stopped and publishes any final
  dirty batch with `PublishAndRelease`. `finish` releases warm and cold restore
  slots, updates eviction policy callbacks, removes `m.actors[key]`, and sends
  the failure result to any calls still queued.

## Storage

### 12. Manifest, generation, and deletion

One `leader.json` manifest identifies an actor generation, ownership epoch,
format, snapshot, and journal/tail. `Deleted` is a tombstone, not a delete of
history; the next ordinary claim starts a new generation.

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> EmptyOwned: claim creates generation, epoch 1, format=v2 if EnableJournal else v1
    EmptyOwned --> EmptyOwned: OpenFresh reads or Warm with OpenFresh skips baseline publish
    EmptyOwned --> LiveOwned: first published batch becomes Snapshot batch 1
    EmptyOwned --> EmptyUnowned: release before any batch
    EmptyUnowned --> EmptyOwned: claim same generation and increment epoch
    LiveOwned --> LiveOwned: Publish advances Latest, compact moves Snapshot pointer
    LiveOwned --> LiveUnowned: Close release or PublishAndRelease clears Owner
    LiveUnowned --> LiveOwned: claim same generation and increment epoch
    EmptyOwned --> Tombstoned: DeleteAll with matching generation token
    EmptyUnowned --> Tombstoned: DeleteAll with matching generation token
    LiveOwned --> Tombstoned: DeleteAll with matching generation token
    LiveUnowned --> Tombstoned: DeleteAll with matching generation token
    Tombstoned --> Tombstoned: DeleteAll again is a no-op
    Tombstoned --> EmptyOwned: next ordinary claim creates fresh generation and increments epoch
```

- A manifest is valid only with non-zero `Transition`, `Generation`, and
  `Epoch`; a deleted manifest must have an empty `Owner`. Every transition
  stamps a fresh `Transition` nonce and uses `If-None-Match: *` or
  `If-Match: <etag>` with identical bytes on retries.
- New generations choose `Format=2` (binary-framed v2 journal) only when
  `EnableJournal` is enabled; otherwise they use legacy format `0`. Existing
  manifests keep their format across claims and publications.
- `DeleteAll` requires the caller's generation token to match the current
  manifest, checks owner eligibility, then sets `Deleted=true`, clears
  `Owner`, `Journal`, and `PrevSeg`, increments `Epoch`, and retires the
  current alarm hint. Old-generation objects are collected later by retention
  GC. A tombstoned generation is never resurrected; the next ordinary claim
  creates a fresh `Generation` and increments `Epoch` again.
- An ambiguous claim or release is fenced by the exact expected guard.
  `session.attempted` records the exact manifest sent; release may adopt only
  that exact body to clear ownership, never an arbitrary newer manifest.
- Alarm-triggered claims reject a tombstoned actor or a manifest whose
  `Head.Alarm` is not the requested hint; a delayed wake cannot recreate a
  deleted actor.

### 13. Manifest journal entry placement

In v2 (`Format=2`), each batch has a manifest journal entry whose payload can
be spilled externally, inlined in the manifest trailer, or packed into an
immutable `.seg` object when the open journal fills.

```mermaid
stateDiagram-v2
    [*] --> NewBatch: publish prepares LTX payload
    NewBatch --> ExternalObject: batch 1, inline disabled, compressed entry > 12 KiB, or anti-thrash spill
    NewBatch --> InlineJournal: EnableInline, batch > 1, compressed entry <= 12 KiB, manifest fits
    InlineJournal --> InlineJournal: later publish appends another entry and still fits open journal
    ExternalObject --> ExternalObject: later publish appends another entry and still fits open journal
    InlineJournal --> SealedPacked: later publish would exceed 64 KiB or 32 entries, seals entry into .seg
    ExternalObject --> SealedExternalRef: later publish would exceed limits, seal indexes entry in .seg
    SealedPacked --> [*]: immutable .seg referenced by PrevSeg chain
    SealedExternalRef --> [*]: immutable .seg index plus external .ltx object
```

- Journal entries hold a `reference` and physical placement flags. Inline
  entries store compressed bytes in the manifest's length-prefixed binary
  trailer; zstd is used only when the raw payload is at least 256 bytes and
  compression saves more than 16 bytes.
- When appending a new batch would exceed 64 KiB encoded manifest or 32
  entries, an inline new entry with fewer than `minSealEntries` (4) open
  entries spills externally instead of sealing, avoiding one-object segments.
  Otherwise `sealOpenJournal` encodes the existing open entries into one
  `"GSEG"` object, reads it back and verifies its SHA-256, installs the
  `segRef` as `PrevSeg`, clears `Journal`, and then appends the new batch into
  a fresh open journal (inline or external).
- Sealing converts inline entries to `Packed=true` payloads in the segment;
  entries that were already external keep `Inline=false,Packed=false` and stay
  in the `.ltx` object while the segment index carries their descriptors.
  Restore and export reconstruct batches from inline trailer, journal entries,
  and `PrevSeg` segments without relying on LIST order.

### 14. Durable session, compaction, and release

A `session` binds one owner epoch and generation. Its `closed`, `released`,
`compacting`, `prepared`, `tracker`, and `attempted` fields form the implicit
lifecycle below; the batch publication path is in
[`architecture.md`](../architecture.md).

```mermaid
stateDiagram-v2
    [*] --> Acquiring: p.active.LoadOrStore reserves local activation
    Acquiring --> Restoring: claim CAS commits Owner and Epoch
    Acquiring --> Closing: claim error or ambiguous claim cleanup
    Restoring --> Active: restore, cache image, and Validate succeed; p.active stores session
    Restoring --> Closing: restore, cache, or Validate error cleanup
    Active --> Compacting: background due every 2s, full PrepareWrite, or full publish makeRoom
    Compacting --> Active: stage error or direct snapshot CAS succeeds
    Compacting --> Prepared: staged snapshot held for next CAS (legacy or share CAS not full)
    Compacting --> Fenced: install fenced, generation or epoch changed, or outcome unknown
    Prepared --> Active: next publish CAS installs prepared snapshot and clears it
    Prepared --> Released: PublishAndRelease installs snapshot and clears Owner
    Prepared --> Fenced: publish CAS fenced or outcome unknown
    Active --> Released: PublishAndRelease CAS succeeds and sets released=true
    Active --> Fenced: lease loss, publish/validate/compact fenced, or outcome unknown
    Active --> Closing: session.Close
    Prepared --> Closing: session.Close
    Compacting --> Closing: session.Close
    Released --> Closing: session.Close still closes image and removes active entry
    Fenced --> Closing: actor loop exits and defers Close
    Closing --> Done: no owner or release CAS succeeds or returns ErrFenced
    Closing --> ReleaseRetry: release error non-fenced and release queue has room
    Closing --> LeaseCancel: 256 release retries already outstanding
    ReleaseRetry --> Done: release succeeds, ErrFenced, or Publisher.Done
    LeaseCancel --> Done: lease.cancel fences boot so peers can recover
    Done --> [*]
```

- `p.active` admits one local activation per actor, including during restore.
  Claim errors leave `attempted` set only for ambiguous outcomes; cleanup
  releases that exact attempted manifest when it is the current one.
- Compaction freezes one confirmed boundary, releases `s.mu` while staging
  and verifying the private folded image, then re-acquires it to install.
  `Prepared` holds the staged snapshot for the next mutation CAS when
  `Latest.Started == 0` (legacy/upgraded-v1 path) or when CAS sharing is
  enabled and the hard replay barrier is not reached; reads, warmups, failed
  turns, or exact retries do not install it.
- An ambiguous publish proven committed by `committed()` returns success, but
  the session still has no live tracker for further writes; the actor finishes
  and closes it.
- `PublishAndRelease` clears `Owner` in the same CAS as the final batch and
  sets `released=true`, never `closed=true`; `session.Close` must still close
  the image, drop the tracker, and delete the active entry.
- On `Close`, a non-fenced release error retries in a background goroutine
  with 1s-to-10s backoff. If the bounded 256-slot release queue is full, the
  publisher cancels its lease so peers can recover after TTL instead of
  stranding ownership.
- `Released` and `Fenced` sessions are unusable for further publication or
  validation; `Close` clears `tracker`, and `attempted` preserves the exact
  final transition when needed.

### 15. PITR observation receipt

For a timestamped batch (`Started != 0`), the timestamp is only a lower fence;
time-based PITR needs an observation made after positive proof of publication.
That observation lives in memory (`s.confirmed`), a manifest journal entry
(`Observed`), a snapshot link, or a create-only `.ack` receipt.

```mermaid
stateDiagram-v2
    [*] --> InMemoryOnly: manifest CAS commits batch with Started set
    InMemoryOnly --> Persisted: next v2 CAS, release CAS, or compaction link records Observed
    InMemoryOnly --> Persisted: v2 idle .ack or v1 immediate .ack commits receipt
    InMemoryOnly --> Persisted: successor claim copies .ack or stamps max(Started, now)
    InMemoryOnly --> InMemoryOnly: v1 receipt write fails and confirmed=0, strong reads succeed
    Persisted --> Persisted: later takeovers preserve existing nonzero Observed
```

- After a successful CAS, `observed = max(Started, now)` is recorded in memory
  and piggybacked on the next v2 manifest CAS for zero extra PUTs. A warm v2
  actor schedules one debounced `.ack` after `IdleConfirmDelay`; the timer is
  stopped by the next publish or `Close`, and `emitIdleAck` rechecks session
  generation and latest reference before writing. Compaction writes the same
  observation into `snapshotLink.Observed`.
- v1 upgraded writes call `confirm` immediately after CAS. If that receipt
  write fails, `confirmed` resets to `0`; the next publication, required
  compaction, or `PrepareWrite` repair attempts to observe or write it before
  advancing the head. On v2 takeover, `claim` preserves an existing `.ack`
  timestamp; if absent it stamps `max(Started, now)` as a conservative upper
  bound (never backdated).
- A missing or damaged receipt fails time selection and stops GC floor
  advancement through that gap, but strong reads need only the verified head
  and ownership guard. At 512 deltas or the byte barrier, required compaction
  precedes the idempotency lookup, so even an exact mutation retry can fail
  until receipt access is repaired.

### 16. Conditional write settlement

`internal/store.PutIfSettled` classifies conditional PUT outcomes. A lost
response is never treated as failure; identical body readback proves the
exact operation, while a changed guard fails closed as `ErrGuardLost`.

```mermaid
stateDiagram-v2
    [*] --> Attempt: PutIfAbsent or PutIfMatch with fixed body and guard
    Attempt --> Applied: nil error, applied, valid new version different from guard
    Attempt --> DefiniteConflict: nil error, not applied on attempt 0
    Attempt --> DefiniteError: non-ambiguous error on attempt 0
    Attempt --> Reconcile: nil error not applied on retry, or ErrOutcomeUnknown
    Attempt --> Unknown: non-ambiguous error on retry, or applied with missing/unchanged version
    Reconcile --> Applied: GET returns identical body with valid different version
    Reconcile --> GuardLost: guard changed or disappeared, so original may have committed
    Reconcile --> Unknown: GET error, invalid/unchanged proof, or retry limit reached
    Reconcile --> Attempt: guard unchanged and attempts remain, wait 10ms<<attempt or provider pause
    Reconcile --> Unknown: context ends during backoff wait
    Applied --> [*]
    DefiniteConflict --> [*]
    DefiniteError --> [*]
    GuardLost --> [*]
    Unknown --> [*]
```

- Only `attempt == 0` trusts a nil-error `applied=false` as a definite
  conflict. On later attempts a conflict may be caused by the first delayed
  PUT, so `PutIfSettled` performs a readback of the key.
- `maxRetries = 3` means four PUT attempts (`0..3`); backoff is
  `10ms << attempt` for attempts `0..2`, optionally overridden by provider
  `ContentionPause`. After the final attempt, `ErrOutcomeUnknown` is returned.
- `GuardLost` wraps `ErrOutcomeUnknown`: the original write may have
  committed, but the guard is no longer usable. Lease keepers stop on this
  result even while history remains unknown.

## Cluster

### 17. Node lease, drain, and fence

Each boot publishes a fresh random node ID heartbeat under `meta/nodes/`.
Lease validity gates admission only; manifest CAS remains the ownership
authority. Draining is advertised through a `.draining` marker and the
heartbeat's `Draining` flag, then finalized with `Stopped=true`.

```mermaid
stateDiagram-v2
    [*] --> Starting: Open probes control store and writes seq 1
    Starting --> Active: initial heartbeat applied and local deadline set
    Starting --> FailedStart: probe/write error or initial lease not live
    FailedStart --> [*]: Open returns error and Done is not closed
    Active --> Active: renew every TTL/6 with CAS on previous version
    Active --> Draining: BeginDrain or AnnounceDrain(false) writes marker and Draining=true
    Draining --> Draining: renewals keep Draining=true, AnnounceDrain(true) refused while releases pending
    Draining --> Stopped: AnnounceDrain(true) commits Stopped=true and final result
    Active --> Fenced: deadline reached, guard lost, failed round with <=timeout left (clustered), or Close
    Draining --> Fenced: deadline reached, guard lost, failed round near deadline, final announce error, or Close
    Stopped --> Done: keeper exits after Stopped=true
    Fenced --> Done: keeper closes Done on ownership loss or shutdown
    Done --> [*]: admission stops, sessions and streams fence
```

- Local deadline is `start + TTL` (`TTL - 5s` when a peer address is set).
  Renewal context is capped by remaining deadline and
  `min(4s, TTL/5)`. A successful round extends from its **start** time and
  advances the heartbeat CAS version; an expired boot is never revived by a
  delayed success.
- `Ready()` requires more than 1s left; `Live()` requires more than 0s; both
  read the deadline synchronously. The process watchdog samples the clock and
  exits if the hard deadline passes (or if a pause lasts at least three TTLs
  without renewal).
- `BeginDrain` flips the router's draining flag and writes the immutable
  `.draining` notice through the data store before the heartbeat update.
  `admit` rejects new forwarded calls with a `RequestNotDelivered` trailer
  (peers mark the node draining), while existing peer execution and handoff
  continue. If `AnnounceDrain(true)` sees unresolved actor-release retries,
  it refuses to stop the heartbeat and leaves it to expire so peers cannot
  take over too early.
- `Done` closes on both graceful `Stopped=true` shutdown and ownership loss;
  the manager drains streams on the signal, `Live()` rejects new calls and
  publication checks, and the watchdog exits the process on missed deadline.
  `Discover` sweeps `.draining` markers older than `10*TTL`.

### 18. Owner takeover observation

Before claiming an actor owned by another boot, `lease.eligible` requires a
full local monotonic TTL observation of an unchanged heartbeat. The `seen`
map stores the last heartbeat copy and when it was first observed.

```mermaid
stateDiagram-v2
    [*] --> Unseen
    Unseen --> Observing: first GET returns heartbeat B, record since=now
    Unseen --> Unseen: missing or invalid heartbeat GET fails closed
    Observing --> Observing: same B and GET starts < TTL after since returns ErrOwned
    Observing --> Observing: heartbeat changed, replace B and reset since=now
    Observing --> Observing: missing or invalid heartbeat GET fails closed
    Observing --> Eligible: same B and GET starts >= TTL after since returns nil
    Eligible --> Eligible: later GET sees unchanged heartbeat
    Eligible --> Eligible: GET error returns error, cached observation unchanged
    Eligible --> Observing: later GET sees changed heartbeat, reset observation
```

- Empty owner or self owner bypasses observation and is immediately eligible.
  A missing heartbeat fails closed; dead-owner takeover only proceeds after
  the second GET passes the full TTL check.
- Observation time is recorded after the first heartbeat read completes, and
  eligibility compares the **start** of the second GET, so slow reads cannot
  shorten the full-TTL window. The cache is bounded at 4096 entries and clears
  itself on overflow; a changed heartbeat resets the observation.
- The first `observe` call returns `ErrOwned` even when it is the first sight
  of an expired boot; callers must retry after the TTL window. The same boot
  ID is still seen as the same heartbeat until its sequence, transition, or
  any peer/drain field changes.

### 19. Peer membership and route cache

Peer discovery and route caching are separate advisory state machines. Peers
stay in the membership map until a later `Discover` omits them; cached routes
have their own 30-second validity and invalidation rules.

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Discovered: Discover lists valid heartbeat with an address
    Discovered --> Draining: .draining marker, Observe Draining, or drain trailer
    Draining --> Draining: later Discover preserves sticky Draining while peer present
    Discovered --> Wrong: WrongNode marks wrong+draining and retires connections
    Draining --> Wrong: WrongNode rejection marks wrong and retires connections
    Wrong --> Wrong: Discover still lists peer, wrong stays set
    Discovered --> Gone: next Discover omits peer
    Draining --> Gone: next Discover omits peer
    Wrong --> Gone: next Discover omits peer, wrong entry cleared
    Gone --> [*]: detach connections and streams, drop non-self routes
```

```mermaid
stateDiagram-v2
    [*] --> Uncached
    Uncached --> Cached: successful resolution or local epoch pin stores peer, epoch, timestamp
    Cached --> Cached: route hit requires age <30s, not refresh, not wrong, self or present and not draining
    Cached --> RefreshNeeded: age >=30s, refresh attempt, or peer missing, draining, or wrong
    RefreshNeeded --> Cached: owner lookup returns live owner route
    RefreshNeeded --> Placement: owner empty or owner observation expired
    Placement --> Cached: successful local epoch pin stores route
    Placement --> Uncached: cold candidate fails or remote placement succeeds with epoch 0
    Cached --> Uncached: failed ErrMoved/ErrUnavailable attempt deletes key, or map clear at 16384 entries
    RefreshNeeded --> Uncached: failed ErrMoved/ErrUnavailable attempt deletes key
```

- `Discover` filters node objects whose LIST timestamp is older than TTL,
  invalid IDs, and entries without an address; it includes `Self()` but does
  not filter schema/binary compatibility (placement does). A `readBeat` error
  for a newly listed peer aborts the scan rather than skipping it.
  `peer.Draining` is monotonic while the peer remains listed, and the
  `.draining` marker is deleted after `10*TTL`. `wrong` is monotonic until a
  `Discover` omits the peer.
- When a peer disappears from `Discover`, `detachMissingLocked` removes its
  control connection and stream pools, drops non-self cached routes whose peer
  is gone, and clears its `wrong` entry. In-flight forwarding keeps its
  detached connection until its last borrower releases it.
- A route's 30-second TTL is not ownership: a stale cached route is refreshed
  through the manifest owner lookup, and the receiving pod still fences local
  epochs and manifest CAS. Cache capacity is 16,384 keys; overflow clears the
  whole map rather than evicting one entry.

### 20. Router call attempt and retry

`Router.Invoke` runs at most five attempts within a 30-second context.
Route resolution uses a 30-second cache and singleflight owner lookup;
forwarding uses pooled peer connections and returns explicit moved or
ambiguous errors.

```mermaid
stateDiagram-v2
    [*] --> Resolve
    Resolve --> DispatchLocal: route is self from cache, owner lookup, or placement
    Resolve --> ForwardRemote: route is peer from cache, owner lookup, or placement
    Resolve --> Failed: not ready, draining, no eligible peer, or lookup error
    DispatchLocal --> Succeeded: local invocation returns response, pins local epoch
    ForwardRemote --> Succeeded: peer returns response, caches route if epoch != 0
    DispatchLocal --> Ambiguous: ErrUnavailable from local attempt sets unknown=true
    ForwardRemote --> Ambiguous: transport error or unknown outcome after send
    DispatchLocal --> Rejected: ErrMoved or definite local rejection
    ForwardRemote --> Rejected: confirmed pre-dispatch rejection or mapped definite error
    Rejected --> RetryWait: retryable and attempt < 4
    Ambiguous --> RetryWait: method Retryable and attempt < 4
    Rejected --> Failed: overloaded, non-retryable, attempt >= 4, or earlier unknown outcome
    Ambiguous --> Failed: non-retryable or attempt >= 4
    RetryWait --> Resolve: delete cached route, mark cold peer failed, refresh=true
    RetryWait --> Failed: context ends during backoff
    Succeeded --> [*]
    Failed --> [*]
```

- `resolve` returns a cached route only while age `<30s`, the peer is self
  or present and not draining, and the peer is not marked `wrong`. Otherwise
  `ownerShared` coalesces concurrent `Owner` reads with a detached 10-second
  timeout. A remote owner is observed only when refreshing, when its peer
  entry is missing/wrong/draining, or after a route failure; a missing or
  expired owner falls back to rendezvous `preferred` placement excluding
  failed cold candidates.
- `ForwardInvoke` maps `WrongNode`, `ActorMoved`, and `RequestNotDelivered`
  to `ErrMoved`; `WrongNode` sets `wrong[id]` and retires its connections;
  drain trailer or `WrongNode` marks the peer draining. `ResourceExhausted`
  with the overloaded trailer maps to `ErrOverloaded`; without that trailer
  it returns a peer transport error without retry or route deletion. Other
  gRPC statuses map as documented in `peer.go`. Transport failures after
  send are ambiguous (`ErrUnavailable`).
- Local definite rejections (`ErrOverloaded`, `ErrInvalid`, `ErrConflict`,
  `ErrNotFound`) return immediately; a local `ErrUnavailable` sets `unknown`
  like a remote transport failure, so any later rejection becomes
  `ErrUnavailable`.
- `retry` permits `ErrMoved` for any method and `ErrUnavailable` only when
  the method is `Retryable`; `ErrOverloaded` stops immediately. If any
  earlier attempt may have committed, a later definite rejection still
  returns `ErrUnavailable` (never a false non-delivery). Backoff is
  `250ms << attempt` plus jitter; attempt 4 is the final attempt after four
  retries.
- On a failed cold placement attempt (`epoch == 0`), the peer is added to the
  caller's `failed` set and observed; a live draining peer is cached as
  draining. A real manifest owner on the next read still wins even if a cold
  candidate timed out. On success with an epoch, the route is cached
  (cleared at 16,384 entries).
- `Router.Stream` uses the same resolution/forwarding rules for the
  read-only subscription handshake only, with up to five attempts; after the
  first owner acknowledgement, reconnect and cursor handling move to the
  client.

### 21. Peer connection pool

The router keeps one control connection per boot ID and four lazy stream
connections sharded by `FNV-1a(namespace, actor ID) % 4`. Connections are
reference-counted; discovery removal detaches them so in-flight work can
finish before close.

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Active: borrow creates control connection or stream shard, active=1
    Active --> Idle: release active=0 while peer remains discovered
    Idle --> Active: borrow reuses connection, active=1
    Active --> Detached: peer omitted from discovery, WrongNode, or Router.Close while borrowed
    Idle --> Closed: peer omitted from discovery, WrongNode, Router.Close, or stream pool shrink
    Detached --> Closed: last borrower releases and active=0
    Closed --> [*]
```

- A new stream pool is refused with `ErrOverloaded` at 64 stream peers,
  including detached pools that still have active borrowers. On release of
  the last stream borrower, an attached pool is retired when `streamPeers`
  reaches 32; a detached pool decrements `streamPeers` when its last borrower
  finishes.
- Retiring deletes the pool or connection from the router map; connections
  with `active > 0` are closed by their last release, while idle ones close
  immediately. `Router.Close` detaches all maps, waits for discovery to stop,
  and closes idle connections; later borrows fail with `ErrMoved` because the
  maps are nil.
- `WrongNode` marks the peer `wrong`, retires both control and stream
  connections, and makes future borrows return `ErrMoved`. Discovery clears
  `wrong` entries once the peer is absent from a scan. Cached non-self routes
  are dropped when discovery omits their peer.

## Related Existing Diagrams

- [`docs/architecture.md`](../architecture.md): actor residency/output gate,
  v2 publication path, and the system data flow.
- [`docs/reference/evolution-v1-to-v3.md`](evolution-v1-to-v3.md): resident
  hot/warm/cold lifecycle, publication/compaction pipeline, and measured
  evolution trade-offs.
- [`docs/rfcs/adaptive-eviction.md`](../rfcs/adaptive-eviction.md) and
  [`docs/rfcs/eviction-policies-comparison.md`](../rfcs/eviction-policies-comparison.md):
  eviction tiers, pressure bands, and policy selection.
