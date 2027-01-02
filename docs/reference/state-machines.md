# Implicit state machines

`godo` encodes most lifecycle state in struct flags, timestamps, and immutable
object-storage records rather than explicit `status` enums. This reference
documents the implicit state machines **not** already drawn in:

- [`docs/architecture.md`](../architecture.md): coarse actor residency
  (`Cold`, `Activating`, `Hot`, `WarmDormant`, `Draining`) and the publication
  pipeline (`Speculate`, `Provisional`/`GroupWait`, `Flush`, `CAS`).
- [`docs/reference/evolution-v1-to-v3.md`](evolution-v1-to-v3.md): two-tier
  eviction lifecycle and storage pipeline.
- [`docs/rfcs/adaptive-eviction.md`](../rfcs/adaptive-eviction.md) and
  [`docs/rfcs/eviction-policies-comparison.md`](../rfcs/eviction-policies-comparison.md):
  eviction tiers, pressure bands, and policy benchmarks.

> **Reading guide and key terms:** New to `godo`? Read the
> [architecture glossary](../architecture.md#2-core-concepts) first
> (`generation`, `epoch`, `manifest CAS`, `turn`, `fencing`). Operators
> debugging failover or drain only need **section 1**. Application developers
> only need **2.1, 2.2, 2.5, and 2.6**. Runtime contributors use all three
> sections.

Diagrams are organized top-down along the request path: **Cluster**, then
**Actor Runtime**, then **Durable Storage**. Edge labels stay short so diagrams
remain readable. Exact guards, timeouts, and invariants sit directly beneath
each diagram.

## Index

| Layer | State machine | Key source files |
| --- | --- | --- |
| **1. Cluster** | [Node lease & graceful drain](#11-node-lease--graceful-drain) | `durable/lease.go`, `cluster.go`, `godo.go` |
| **1. Cluster** | [Owner takeover observation](#12-owner-takeover-observation) | `durable/lease.go` |
| **1. Cluster** | [Router call attempt & retry](#13-router-call-attempt--retry) | `internal/cluster/router.go`, `internal/cluster/peer.go` |
| **1. Cluster** | [Peer membership, route cache & connection pool](#14-peer-membership-route-cache--connection-pool) | `durable/lease.go`, `internal/cluster/router.go`, `internal/cluster/peer.go` |
| **2. Runtime** | [Request call & idempotency](#21-request-call--idempotency) | `actor/manager.go`, `actor/gate.go`, `actor/turn.go` |
| **2. Runtime** | [Write-behind dirty buffer](#22-write-behind-dirty-buffer) | `actor/writebehind.go`, `actor/gate.go` |
| **2. Runtime** | [Actor handle close & release handshake](#23-actor-handle-close--release-handshake) | `actor/cache.go`, `actor/gate.go`, `actor/manager.go` |
| **2. Runtime** | [SQLite working copy & schema bootstrap](#24-sqlite-working-copy--schema-bootstrap) | `internal/sqlite/db.go`, `actor/turn.go` |
| **2. Runtime** | [Stream subscription](#25-stream-subscription) | `actor/stream.go`, `actor/hub.go`, `actor/events.go`, `actor/auth.go` |
| **2. Runtime** | [Alarm & wake-hint index](#26-alarm--wake-hint-index) | `actor/alarm.go`, `durable/alarm.go`, `durable/alarm_timers.go`, `durable/scanner.go` |
| **2. Runtime** | [Eviction pressure hysteresis & policy queues](#27-eviction-pressure-hysteresis--policy-queues) | `internal/eviction/pressure.go`, `adaptive.go`, `sieve.go` |
| **3. Storage** | [Manifest generation & journal placement](#31-manifest-generation--journal-placement) | `durable/publisher.go`, `durable/journal_publish.go`, `durable/journal.go` |
| **3. Storage** | [Durable session, compaction & release](#32-durable-session-compaction--release) | `durable/publisher.go`, `durable/compact.go`, `durable/publish.go`, `durable/journal_publish.go` |
| **3. Storage** | [PITR observation receipt](#33-pitr-observation-receipt) | `durable/confirmation.go`, `durable/journal_publish.go`, `durable/publisher.go`, `durable/compact.go` |
| **3. Storage** | [Conditional write settlement (`PutIfSettled`)](#34-conditional-write-settlement-putifsettled) | `internal/store/settle.go` |

---

## 1. Cluster

### 1.1 Node lease & graceful drain

Each boot registers a random node ID under `meta/nodes/<id>.json` and renews
its heartbeat via CAS. Lease validity gates admission only; manifest CAS
remains the sole ownership authority.

```mermaid
stateDiagram-v2
    [*] --> Starting: Open()
    Starting --> FailedStart: probe or seq 1 error
    Starting --> Active: seq 1 applied
    Active --> Active: renew every TTL/6
    Active --> Cordoned: SIGTERM / Router.Cordon
    Cordoned --> Cordoned: renew (Draining=false)
    Active --> Draining: BeginDrain / AnnounceDrain(false)
    Cordoned --> Draining: BeginDrain / AnnounceDrain(false)
    Draining --> Draining: renew (Draining=true)
    Draining --> Stopped: AnnounceDrain(true)
    Active --> Fenced: expired, guard lost, or Close
    Cordoned --> Fenced: expired, guard lost, or Close
    Draining --> Fenced: expired, error, or Close
    Stopped --> Done: keeper exits
    Fenced --> Done: keeper exits
    FailedStart --> [*]
    Done --> [*]
```

- **Deadlines:** Local hard fence is `start + TTL` (`start + TTL - 5s` in
  clustered mode), extended from each renewal's **start** time. A delayed
  success never revives an expired boot. `Ready()` requires more than `1s` left;
  `Live()` requires more than `0s`. The App lease watchdog (`cluster.go`) fails
  the app and invokes `OnLeaseLoss` on expiry or a scheduler pause of at least
  `3×TTL`. The `examples/cmd/godo` server exits when that fires outside normal
  shutdown.
- **Clustered failure guard:** A failed renewal with remaining time at most
  `min(4s, TTL/5)` fences immediately so peers can take over cleanly. Lease
  renewal wraps its context with `store.WithoutThrottleWaits` so storage
  throttle backoff never steals time from the next renewal tick.
- **Cordon:** `Router.Cordon` immediately rejects cold placements and handoffs.
  The `.cordoned` notice is advisory and does not change the heartbeat or
  block routing to a pinned owner epoch. After endpoint removal and public
  shutdown, `BeginDrain` writes `.draining` and sets `Draining=true` in the
  heartbeat. It still announces full drain if the cordon write failed.
  `Discover` sweeps both immutable notices after `10×TTL`.
- **Drain:** The manager releases resident actors before sending best-effort
  handoffs. A definite pre-dispatch rejection from a draining, cordoned, or
  saturated successor allows a retry against another eligible peer within the
  same five-second budget. If `AnnounceDrain(true)` sees pending actor release
  retries, it returns an error and leaves the node in `Draining` until retries
  finish or the lease expires.
- **Archived heartbeats:** Daily GC on one node moves a heartbeat from
  `meta/nodes/<id>.json` to `meta/dead/<id>.json` when it is not this node's
  heartbeat and its LIST timestamp is at least `24h` behind the newest object in
  the scan. It compares store timestamps, never its own clock. It copies the
  heartbeat with a conditional create, checks that an existing archived copy has
  the same body, then deletes the live object. `readBeat` falls back to
  `meta/dead/` when the live object is missing. `DeleteImmutable` allows
  deleting live node heartbeats but not archived ones, so archived heartbeats
  stay.
- **Termination:** `FailedStart` returns an error from `Open` without closing
  `Done`. Both `Stopped` and `Fenced` close `Done`, which drains streams and
  rejects new calls and publications.

### 1.2 Owner takeover observation

Before claiming an actor owned by another boot, `lease.eligible` requires two
reads of the owner's heartbeat separated by at least one full local monotonic
TTL with no change.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Unseen
    Unseen --> Observing: first GET returns beat B
    Observing --> Observing: same B before TTL, or B changed
    Observing --> Eligible: same B after full TTL
    Eligible --> Eligible: unchanged B or GET error
    Eligible --> Observing: B changed (reset timer)
```

- **First GET:** Peer discovery sends it once a heartbeat is older than TTL/4, so the
  wait usually starts before the first call for one of the owner's actors.
- **Archived fallback:** `readBeat` reads `meta/dead/<id>.json` when the live
  heartbeat is missing, so a takeover still waits a full TTL from the archived
  copy.
- **Bypass:** Empty owner or self owner is immediately eligible without a GET.
- **Fail-closed:** A missing or malformed heartbeat fails closed without
  advancing state. The first sight of even a dead boot returns `ErrOwned`.
- **Clock safety:** `since` is recorded when the first GET **completes** and
  compared against the **start** of the second GET, so slow reads cannot
  shorten the TTL window. Any change to sequence, transition, or peer/drain
  fields resets `since`. The `seen` map clears at 4,096 entries.

### 1.3 Router call attempt & retry

`Router.Invoke` allows up to five ordinary attempts within a 30-second
budget. `Router.Stream` uses the same placement rules for the read-only
subscription handshake only. Both have a separate, peer-count-bounded budget
for immediate cold-placement spillover.

```mermaid
stateDiagram-v2
    [*] --> Resolve
    Resolve --> Dispatch: local or peer route
    Resolve --> Failed: terminal lookup error, not ready, or all eligible peers saturated

    Dispatch --> Succeeded: response OK
    Dispatch --> Spillover: definite cold placement rejection from cordon, drain, or saturation
    Dispatch --> Rejected: ErrMoved or definite error
    Dispatch --> Ambiguous: local or transport ErrUnavailable

    Rejected --> RetryWait: ErrMoved & attempt < 4
    Ambiguous --> RetryWait: Retryable & attempt < 4
    Rejected --> Failed: terminal, overloaded, or max
    Ambiguous --> Failed: non-retryable or max
    Spillover --> Resolve: try an eligible peer without backoff
    Spillover --> Failed: budget exhausted or context canceled
    RetryWait --> Resolve: backoff (refresh=true)
    RetryWait --> Failed: context canceled

    Succeeded --> [*]
    Failed --> [*]
```

- **Success caching:** Local success pins `LocalEpoch` into the route cache;
  remote success caches the route when `epoch != 0`.
- **Ambiguity latch (`unknown`):** Any ambiguous `ErrUnavailable` (local or
  remote) sets `unknown = true`. If a later retry receives a definite rejection,
  `Router.Invoke` still returns `ErrUnavailable` rather than falsely claiming
  non-delivery.
- **Retry policy:** `ErrMoved` retries for any method; `ErrUnavailable` retries
  only when `Method.Retryable` is true, or for a stream, whose handshake is
  read-only; `ErrOverloaded` never retries. Backoff
  is `250ms × 2^attempt` plus jitter. `ResourceExhausted` without the
  `overloaded` trailer returns `ErrUnavailable` immediately (from the peer
  transport-limit error) without retry or route deletion.
- **Cold placement:** Rendezvous hashing selects a compatible eligible peer by
  default. `STICKY_LOCAL_PLACEMENT=1` prefers the receiving pod if eligible.
  A definite cold rejection (`epoch == 0`) caused by cordon, drain, or
  saturation skips ordinary backoff. For remote rejections, trailers update
  peer eligibility. Other retryable cold failures exclude the failed candidate for
  that request; unary routing also refreshes the remote heartbeat. A unary
  cold call that never got a connection counts as `ErrMoved`, so any method moves
  on to another peer. A live manifest owner still takes precedence.

### 1.4 Peer membership, route cache & connection pool

These three advisory structures live under `Router.mu`. Discovery controls
placement only; manifest CAS and local epoch checks remain authoritative.

#### Peer membership

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Discovered: Discover lists valid peer
    Discovered --> Cordoned: .cordoned notice or x-node-cordoned trailer
    Discovered --> Draining: .draining, Observe, or trailer
    Cordoned --> Draining: .draining, Observe, or trailer
    Discovered --> Wrong: WrongNode rejection
    Cordoned --> Wrong: WrongNode rejection
    Draining --> Wrong: WrongNode rejection
    Discovered --> Gone: omitted by Discover
    Cordoned --> Gone: omitted by Discover
    Draining --> Gone: omitted by Discover
    Wrong --> Gone: omitted by Discover
    Gone --> [*]
```

- `Discover` filters out node objects with LIST timestamps older than TTL,
  invalid IDs, or empty addresses (a `readBeat` error on a new peer aborts the
  scan). Schema/binary compatibility is checked during `preferred` placement,
  not discovery.
- `Cordoned` and `Draining` are sticky while listed. Cordon blocks only cold
  placement and handoffs; pinned routes can still use the peer. The
  `x-node-saturated: 1` trailer sets a separate 10-second placement backoff,
  cleared on expiry or discovery omission. It does not change membership or
  invalidate pinned routes. `WrongNode` sets both `wrong` and
  `Draining` and retires the peer's connections; `wrong` clears only when
  `Discover` omits the peer.

#### Route cache

```mermaid
stateDiagram-v2
    [*] --> Uncached
    Uncached --> Cached: owner lookup or local pin
    Cached --> Cached: hit (age < 30s, still routable)
    Cached --> RefreshNeeded: stale, refresh, or no longer routable
    RefreshNeeded --> Cached: live owner found
    RefreshNeeded --> Placement: owner empty or expired
    Placement --> Cached: local epoch pinned
    Placement --> Uncached: cold fail or remote epoch 0
    Cached --> Uncached: retry invalidation or cache eviction
    RefreshNeeded --> Uncached: lookup or attempt failed
```

- A cached route is valid only when `age < 30s`, `!refresh`, `!wrong`, and the
  peer is self or present and not draining.
- `ownerShared` singleflights `Publisher.Owner` with a detached 10s context.
  `Observe` is called on a remote owner only when `refresh`, missing from
  `peers`, `wrong`, or `Draining`. At 65,536 entries, the cache removes
  expired routes, or evicts a quarter of the entries if still full.

#### Peer connection pool

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Active: borrow (active = 1)
    Active --> Idle: release (active = 0)
    Idle --> Active: borrow (active++)
    Active --> Detached: omitted, WrongNode, or Close
    Idle --> Closed: retired or pool shrink
    Detached --> Closed: last release (active = 0)
    Closed --> [*]
```

- Each peer has 1 control connection plus 4 lazy stream shards
  (`FNV-1a(namespace, id) % 4`). Stream pools are capped at 64 peers (including
  detached pools with active borrowers); idle pools shrink once `streamPeers`
  reaches 32.
- **Certificate reload:** Peer TLS credentials (`tls.crt`, `tls.key`, `ca.crt`)
  are read again for every new client or server handshake. If a file is
  unreadable or the key does not match, the last good credentials stay in use
  and the node logs `peer certificate not reloaded`. A valid certificate from
  the wrong CA is not detected when the files load.

---

## 2. Runtime

### 2.1 Request call & idempotency

#### Request call

A `call` is admitted into an actor's bounded mailbox, claimed via atomic CAS by
the single turn loop, and either answered directly or held until publication.

```mermaid
stateDiagram-v2
    [*] --> Queued: enqueue (charge bytes)
    Queued --> Abandoned: caller timeout or cancel
    Queued --> Replied: pre-turn reject
    Queued --> Executing: loop wins claimed CAS
    Abandoned --> Done: loop discards & frees bytes
    Executing --> AwaitingGate: queued in pending batch
    Executing --> ProvisionalReplied: safe write-behind reply
    Executing --> Failed: fatal turn-loop exit
    AwaitingGate --> Replied: gate OK & events sent
    AwaitingGate --> Failed: gate error or exit
    ProvisionalReplied --> [*]
    Replied --> [*]
    Failed --> [*]
    Done --> [*]
```

- **Mailbox bounds:** `MaxRequests`, `MaxBytes`, and `MaxTotalBytes`. `MaxWait`
  only bounds the wait in `Queued` and, before it, for an idle eviction (2.3);
  once the loop wins `claimed`, the caller waits for the output gate.
- **Pre-turn rejects:** Calls past their mailbox deadline (`expires`) return
  `ErrOverloaded` before the handler runs.
- **Post-gate effects:** Stream events dispatch in order before `Replied`.
  `AfterCommit` callbacks run on the caller goroutine afterward; losing the
  lease turns the return into `ErrUnavailable` without undoing the commit.

#### Idempotency record

Mutation keys live in `_do_requests` in the same SQLite transaction as handler
writes.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Unseen
    Unseen --> Unseen: turn rolls back
    Unseen --> Bound: mutation commits
    Bound --> Bound: same fingerprint replays / mismatch returns ErrConflict
    Bound --> Unseen: pruned after window, or DeleteAll
```

- Replays never re-run the handler, `AfterCommit`, or `EmitBroadcast`.
- Unless `IdempotencyWindow` is negative (`0` means 24 hours), each new-key mutation
  deletes at most 16 rows older than `now - window`.
- Provisional write-behind keys are lost together with the provisional write if
  the pod crashes before the batch CAS lands.

### 2.2 Write-behind dirty buffer

In namespaces with `WriteBehindWindow > 0`, safe mutations reply with
`provisional=true` immediately while captured LTX bytes accumulate in a dirty
batch.

```mermaid
stateDiagram-v2
    [*] --> Clean
    Clean --> Clean: read-only validation
    Clean --> Flushing: non-provisional turn or drain
    Clean --> Dirty: first safe mutation (arm timer)
    Dirty --> Dirty: safe mutation or dirty read
    Dirty --> Missed: call arrives past wb.deadline
    Dirty --> Flushing: timer, byte cap, early flush, or drain
    Missed --> Flushing: dirty batch published
    Flushing --> Clean: CAS OK, no pending files
    Flushing --> Dirty: CAS OK, newer dirty batch pending
    Flushing --> Failed: publish error or unknown
    Failed --> [*]
```

- **Provisional eligibility (`canProvisional`):** Requires a live manager, no missed flush deadline,
  unchanged schema and alarm hint, no stream events or `AfterCommit` effects,
  no handler error, `!RequireDurable`, not a stream `invoke`, and `< MaxDirtyActors` when clean.
- **Timers & caps:** The first dirty mutation sets `wb.deadline = now + window`
  and schedules a flush `min(1s, window/5)` before that deadline, with up to
  `min(500ms, window/10)` of additional jitter toward earlier flushes. Later mutations
  retain their LTX bytes in `batch.retainedBytes` and keep `pending.deadline`
  at least `wb.deadline + 10s`, without resetting `wb.deadline`. Reaching half
  of `MaxBatchBytes` or `MaxBytes`, or receiving a `flushWB` pressure hint,
  forces an immediate flush.
- **Missed deadline:** When a call arrives past `wb.deadline`, the actor requests
  an immediate flush and disables provisional replies. Calls wait for the durable
  gate until `onFlightDone` clears `dirty` and `missed`.

### 2.3 Actor handle close & release handshake

This refines the coarse residency diagram in [`architecture.md`](../architecture.md)
with the per-instance `open`, `closing`, `closed`, and `releasing` flags.

```mermaid
stateDiagram-v2
    [*] --> HandleOpen: claim slot, restore, open DB
    HandleOpen --> CloseRequested: idle or T1 demote (closing=true)
    CloseRequested --> HandleOpen: busy or dirty (closing=false)
    CloseRequested --> HandleClosed: clean db.Close
    HandleClosed --> HandleOpen: local reopen (0 GETs)
    HandleOpen --> Releasing: Evict, Drain, or capacity
    HandleClosed --> Releasing: Evict, Drain, or capacity
    HandleOpen --> Finished: fatal error or lease fence
    HandleClosed --> Finished: fatal error or lease fence
    Releasing --> Finished: inbox drained & released
    Finished --> [*]
```

- **Declined close invariant:** If `case <-a.closeDB:` sees `a.dirty`, a pending
  batch, an in-flight publish, or a waiting call, it **must** reset
  `a.closing = false` under `Manager.mu`; otherwise the actor is never idle
  again, so it is never closed or evicted.
- **Call during a close:** It is queued. If the close has already started, the
  actor keeps its slot and reopens the file.
- **Warm reopen:** `HandleClosed` keeps the session and disk reservation. A
  corrupt or missing idle file fails the current call with `ErrUnavailable`; a
  subsequent call activates fresh from the manifest.
- **Release:** `Evict` requires an idle, stream-empty actor. A request that
  arrives while an idle eviction is releasing waits for `Finished`, bounded by
  `MaxWait`, then activates the actor again. If `MaxWait` expires first, the
  request returns `ErrOverloaded` before dispatch, so a retry with the same
  idempotency key is safe. `Drain` closes streams first, sets `releasing = true`,
  and lets the final dirty batch use `PublishAndRelease`. `finish` deletes
  `m.actors[key]`, frees warm and cold restore slots, notifies the eviction
  policy, and fails remaining queued calls.

### 2.4 SQLite working copy & schema bootstrap

#### SQLite working copy (`sqlite.DB`)

Single-writer connection (`MaxOpenConns=1`, `wal_autocheckpoint=0`) with
pure-Go `-shm`/`-wal` frame capture.

```mermaid
stateDiagram-v2
    [*] --> HealthyIdle: Open() verifies checksum
    HealthyIdle --> ReadOnlyTurn: Read or Preview
    HealthyIdle --> WriteTurn: Turn (BEGIN IMMEDIATE)
    ReadOnlyTurn --> HealthyIdle: commit no-op or Preview rollback
    ReadOnlyTurn --> Broken: tx or capture error
    WriteTurn --> HealthyIdle: handler error or cancel rollback
    WriteTurn --> Broken: rollback error
    WriteTurn --> Capturing: Commit & WAL capture
    Capturing --> HealthyIdle: capture OK (Pos advances)
    Capturing --> Broken: commit or capture error
    HealthyIdle --> Checkpointing: WAL exceeds checkpoint limit at durable Pos
    Checkpointing --> HealthyIdle: TRUNCATE OK
    Checkpointing --> Broken: busy or incomplete
    HealthyIdle --> Closed: Close or Discard
    Broken --> Closed: Discard
    Closed --> [*]
```

- While `inTurn` is true, SQLite's authorizer blocks nested transactions,
  savepoints, `ATTACH`/`DETACH`, and non-allowlisted pragmas; the commit hook
  blocks implicit autocommits. `Preview` runs schema setup writable, flips to
  read-only for the handler, and always rolls back.
- The checkpoint limit is the smaller of 8 MiB and half the growth reservation.
  Truncation at the durable position lets the actor renew its SQLite page ceiling.
- `broken` is set **before** `tx.Commit()` and cleared after commit and, for
  writable turns, successful WAL capture and LTX encoding. Any `Broken` DB must
  be discarded and restored from the manifest.

#### Schema bootstrap & migration

```mermaid
stateDiagram-v2
    [*] --> Uninitialized: empty head (Pos=0, Schema=0)
    [*] --> BaselinePublished: restore Schema=0 with Pos
    [*] --> SchemaCommitted: restore Schema > 0
    [*] --> Rejected: head.Schema > len(Migrations)
    Uninitialized --> Previewing: read or check
    BaselinePublished --> Previewing: read at Schema=0
    SchemaCommitted --> Previewing: read with migrations pending
    Previewing --> Uninitialized: rollback (if Pos=0)
    Previewing --> BaselinePublished: rollback (if Schema=0, Pos>0)
    Previewing --> SchemaCommitted: rollback (if Schema>0)
    Uninitialized --> SchemaCommitted: first mutation
    Uninitialized --> BaselinePublished: first mutation, no migrations
    BaselinePublished --> SchemaCommitted: first new mutation
    SchemaCommitted --> SchemaCommitted: newer binary migrates on new mutation
    Rejected --> [*]
```

- Activation publishes no batch: a cold read of an absent actor performs only
  the 1 claim CAS PUT on `leader.json`. `BaselinePublished` actors have no
  migrations, or were opened by a release up to `v0.1.0-rc.2` with `OPEN_FRESH=0` or
  the old Go zero value.
- Idempotency replays run before `mutate`, so replays never migrate. Migrations
  commit atomically with the first new mutation and verify
  `PRAGMA user_version == next.Schema`.
- A group with writes can gain one more local transaction before it is published, which
  [returns free pages](../guides/storage.md#free-pages). It changes only the position.
- Every handler read with migrations pending previews them from the committed
  version. Internal reads (stream replay, `Warm`) use only `_do_*`
  tables and skip the preview.
- Before a claim at `Schema > 0`, and before a commit that needs a new schema
  version, the publisher compares the namespace's migration history with
  `meta/schemas/`. It records a new version after its migrations ran and before
  the manifest CAS.
- A failing script returns `ErrMigration`: the turn rolls back, no key is recorded
  and the actor stays loaded.

### 2.5 Stream subscription

```mermaid
stateDiagram-v2
    [*] --> SlotReserved: admit under MaxStreams
    SlotReserved --> Handshaking: await subscribe (10s)
    Handshaking --> Routing: valid subscribe (30s)
    Handshaking --> Closed: invalid, denied, timeout, or fenced
    Routing --> Replaying: hub register + snapshot read
    Routing --> Closed: route, epoch, or handshake error
    Replaying --> Replaying: 16-row pages up to head
    Replaying --> Live: cursor == head
    Replaying --> Closed: bad cursor, gap, or slow queue
    Live --> Live: live frames, ping, attach, invoke
    Live --> Closed: cancel, denied, expired, owner loss, drain, or overflow
    Closed --> [*]
```

- With [auth hooks](../guides/transports-and-auth.md#authorize-callers), the
  credentials are verified before a slot is reserved, and each frame is
  authorized before it is handled. The 10s limit covers the first frame and its
  `Authorize` calls: a missing frame closes as `ErrInvalid`, a slow hook as
  `ErrUnavailable`. An expired identity cancels the stream.
- The first `Recv` sends `subscribed` (`HeadSeq`) without advancing `cursor`.
  Replay stops at that fixed `head`; once in `Live`, `s.out` drains and skips
  any live event with `seq <= cursor`.
- `offerLocked` never blocks: frames `> 32 KiB`, a full 64-frame channel, or
  `> 256 KiB` queued evict and cancel only that slow subscriber.
- After `subscribed`, reconnect and cursor tracking belong to the client
  (`Cursor.Apply` ignores `seq <= cursor`, advances on `seq == cursor+1`, and
  returns `ErrUnavailable` on a gap). A proxy break closes the owner-side
  subscription too.

### 2.6 Alarm & wake-hint index

#### Alarm lifecycle

One alarm per actor lives in `_do_meta` (`alarm_at_ms`, `retry_count` `0..6`,
`indexed_hint_key`) and is projected into `Head.Alarm`.

```mermaid
stateDiagram-v2
    [*] --> Unscheduled
    Unscheduled --> Scheduled: SetAlarm commits
    Scheduled --> Scheduled: SetAlarm or no-op wake
    Scheduled --> Unscheduled: DeleteAlarm commits
    Scheduled --> Running: due hint matches epoch & SQLite
    Running --> Running: duplicate TriggerAlarm ignored
    Running --> Scheduled: context canceled
    Running --> Committing: AlarmHandler returns or fails
    Committing --> Unscheduled: applied, exhausted, or stale delete
    Committing --> Scheduled: rescheduled, retry < 6, or stale set
    Committing --> UnknownOutcome: publish outcome unknown
    UnknownOutcome --> Unscheduled: delete/exhaust CAS landed
    UnknownOutcome --> Scheduled: CAS missed or retry CAS landed
```

- `TriggerAlarm` runs a fenced read, invokes `AlarmHandler` outside SQLite
  (15m deadline), then commits a short mutation turn fenced by the exact hint.
- On confirmed handler error, `AlarmTurn` error, `Turn.Abort()`, or panic, the
  turn loop runs `retryAlarm` in a fresh transaction: delays are `2, 4, 8, 16,
  32, 64s` for retry counts `0..5`, and count `6` clears the alarm (7 failed
  attempts total). `Turn.Abort()` or panic in `AlarmTurn` also evicts the
  incarnation.
- When a turn fails by itself before publication, such as at commit, the
  incarnation is evicted and `retryAlarm` runs in a fresh activation, fenced by
  the same hint. It waits out overload until the alarm's 15m deadline, unless
  the retry record is itself too large to save. Memory pressure from other
  actors uses up no retry.
- A lost publication reply does not issue a second `retryAlarm`, though if the
  CAS landed it may already have consumed a retry or cleared the alarm.
- A delivery for an actor that is already running another alarm waits up to
  `1s` (`alarmTurnaround`) for the running delivery to finish. If it is still
  running after that, delivery fails with `ErrOverloaded` and is retried after
  `5s`. A duplicate trigger for the same running hint is ignored.

#### Wake-hint index (`meta/alarms/`)

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Staged: pre-CAS hint PUT
    Staged --> Active: manifest CAS commits hint
    Staged --> Deleted: other transition commits
    Active --> Retired: replaced or DeleteAll
    Retired --> Deleted: cleanHints, or when due
    Active --> Deleted: superseded or deleted gen
    Deleted --> [*]
```

- Each hint body stores the pre-CAS manifest transition ID. A due hint that the
  manifest does not name is deleted only when its body no longer matches the
  manifest's `Transition`. Until then, the save may still succeed.
- Nothing recreates a hint, so it is always written before the CAS that needs it.

#### Delivery

```mermaid
stateDiagram-v2
    [*] --> Listed: hint written
    Listed --> Timer: due within 5 min 30 s
    Timer --> [*]: alarm replaced or node stopped
    Timer --> Queued: due
    Queued --> Delivering: one of 64 slots is free
    Delivering --> [*]: ran, or not wanted
    Delivering --> Timer: failed, again in 5 s
```

- A node sets a timer when it saves an alarm or takes over an actor, and when it
  reads the hint in a list (`scanAlarms`).
- `readShards` reads each list that the node owns at the start, every 5 minutes and
  when `Router.MembersChanged` reports that a node joined, drains or is gone. It
  tries a failed read again after 5 s.
- `scanAlarms` stops at the first hint due after the `5 min 30 s` horizon, or
  when the node has 100,000 timers. It sets no timer for namespaces without an
  alarm handler, and warns when due hints belong to them. If a list has more due
  hints than timer slots, the read retries after `5 s`.

### 2.7 Eviction pressure hysteresis & policy queues

#### Pressure band hysteresis (`internal/eviction.Controller`)

`Controller` smooths `max(p_mem, p_disk, p_fd, p_actors, p_dirty)` with EWMA
(`α = 0.3`). Upward transitions jump immediately; downward transitions step one
band at a time after 3 consecutive sweeps below the exit threshold.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Abundant: start (first Evaluate may jump)
    Abundant --> Elevated: ewma ≥ 0.50
    Abundant --> Scarce: ewma ≥ 0.75
    Abundant --> Critical: ewma ≥ 0.90
    Elevated --> Scarce: ewma ≥ 0.75
    Elevated --> Critical: ewma ≥ 0.90
    Scarce --> Critical: ewma ≥ 0.90
    Critical --> Scarce: < 0.82 (3×)
    Scarce --> Elevated: < 0.67 (3×)
    Elevated --> Abundant: < 0.42 (3×)
```

- **Placement vs. sweep routing:** The smoothed band is exported as telemetry
  and tells the cluster router to shed cold placements and handoffs at `Scarce`
  or `Critical`. `SweepPlan` itself uses raw percentage thresholds from the same
  snapshot. FD / open-DB / reserved-disk pressure routes **only** to Tier-1
  demotion and write-behind early-flush, never to Tier-2 cold eviction.
  Instantaneous memory at or above `92%` sheds cold admission immediately.

#### Policy entry queues

The `adaptive` policy keeps implicit per-entry states under `Manager.mu`:

**Tier 2: W-TinyLFU**

```mermaid
stateDiagram-v2
    [*] --> Window: admit (CMS++)
    Window --> Probation: window full (demote oldest)
    Probation --> Protected: hit (CMS++)
    Protected --> Probation: protected full (demote oldest)
    Window --> Evicted: CMS ≤ probation or fallback
    Probation --> Evicted: CMS < window or fallback
    Protected --> Evicted: fallback or cost-sampled
    Evicted --> [*]
```

**Tier 1: SIEVE**

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Unvisited: admit (visited=false)
    Unvisited --> Visited: hit (visited=true)
    Visited --> Unvisited: hand clears (second chance)
    Unvisited --> WarmDormant: hand selects victim
    WarmDormant --> [*]
```

- **Cost sampling:** When actual on-disk bytes are binding (`diskPressure`),
  Tier 2 samples eligible entries by cost density and bypasses queue ordering (so
  a `Protected` entry can be evicted directly), falling back to the queue scan if
  needed.
- **Warm reopen:** resets the `visited` bit and pushes the entry at the front.

---

## 3. Storage

### 3.1 Manifest generation & journal placement

#### Manifest, generation & deletion (`leader.json`)

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> EmptyOwned: claim (epoch 1)
    EmptyOwned --> EmptyUnowned: release
    EmptyUnowned --> EmptyOwned: claim (epoch++)
    EmptyOwned --> LiveOwned: batch 1 published
    LiveOwned --> LiveOwned: publish or compact
    LiveOwned --> LiveUnowned: release
    LiveUnowned --> LiveOwned: claim (epoch++)
    EmptyOwned --> Tombstoned: DeleteAll
    EmptyUnowned --> Tombstoned: DeleteAll
    LiveOwned --> Tombstoned: DeleteAll
    LiveUnowned --> Tombstoned: DeleteAll
    Tombstoned --> EmptyOwned: new claim (fresh gen, epoch++)
```

- Every transition stamps a fresh `Transition` nonce and uses strict
  `If-None-Match: *` or `If-Match: <etag>`. Every manifest has `Format=2`; any
  other value is rejected with an error, never treated as absent.
- A claim also writes the setting of its node into `history`, the window of this
  actor. Older promises stay: see [history](../guides/storage.md#history-pitr_window_days).
- `EmptyOwned` stays empty across reads and `Warm` calls.
- `DeleteAll` checks the caller's generation token and owner eligibility, sets
  `Deleted=true`, clears `Owner`/`Journal`/`PrevSeg`, and increments `Epoch`.
  Before the tombstone CAS it writes a cleanup reminder due at the next midnight
  UTC at least one hour ahead, so GC removes the actor's data. It retires any
  alarm hint. Calling `DeleteAll` on an already-tombstoned matching generation
  is a no-op. Alarm claims reject tombstoned or mismatched-hint manifests.

#### Journal entry placement

```mermaid
stateDiagram-v2
    direction LR
    [*] --> NewBatch: encode LTX
    NewBatch --> InlineOpen: batch > 1, inline fits (at most 24 KiB)
    NewBatch --> ExternalOpen: batch 1, over 24 KiB, JOURNAL_INLINE=0, or spill
    InlineOpen --> SealedPacked: overflow seals .seg
    ExternalOpen --> SealedPacked: up to 1 MiB, uploaded by this session
    ExternalOpen --> SealedExternalRef: larger, or from an earlier session
    SealedPacked --> [*]
    SealedExternalRef --> [*]
```

- Inline entries use zstd only when raw size is at least `256` bytes and
  compression saves more than `16` bytes.
- Batch 1 is always external. With `JOURNAL_INLINE=0` (`Format.DisableInline`)
  every batch is external.
- When the open journal is nearly full, `startPreSeal` seals it in the background. The
  sealed segment waits (`preparedSeg`) for the save that needs the room.
- When appending a new entry would exceed 64 KiB or 32 entries:
  - If a segment waits, the save points `PrevSeg` to it, and only later entries stay open.
  - If the new entry is inline and fewer than 4 entries are open, it spills
    externally instead of sealing (anti-thrash).
  - Otherwise `sealOpenJournal` writes and verifies one `"GSEG"` `.seg` object
    for the existing open entries, sets `PrevSeg`, clears `Journal`, and
    appends the new batch into a fresh open journal.
- Sealing packs the payloads into one zstd frame (`Packed=true`), except files that a snapshot already covers. The owner deletes the
  `.ltx` objects that it packed once the manifest CAS is known to have succeeded. Other
  external entries keep their `.ltx` objects and are only indexed in the `.seg` header.
- The header links to the previous segment (`prev_seg`) and lists all segments
  that the snapshot in use does not cover (`earlier`, newest first). A restore
  follows and verifies `prev_seg`; `earlier` only tells it what to read ahead.

### 3.2 Durable session, compaction & release

A `session` binds one ownership epoch and generation. Grouping the live states
under `LiveSession` shows that `session.Close` can enter `Closing` from any
live or fenced state.

```mermaid
stateDiagram-v2
    [*] --> Acquiring: active.LoadOrStore
    Acquiring --> Restoring: claim CAS OK
    Acquiring --> Closing: claim error
    Restoring --> LiveSession: restore, cache, Validate OK
    Restoring --> Closing: restore or Validate error

    state LiveSession {
        [*] --> Active
        Active --> Compacting: due (2s) or barrier
        Compacting --> Active: stage error or CAS OK
        Compacting --> Prepared: hold for next CAS
        Prepared --> Active: next publish installs
        Active --> Released: PublishAndRelease
        Prepared --> Released: PublishAndRelease
        Active --> Fenced: fence or unknown
        Compacting --> Fenced: fence or unknown
        Prepared --> Fenced: fence or unknown
    }

    LiveSession --> Closing: session.Close
    Closing --> Done: released or fenced
    Closing --> ReleaseRetry: transient error (< 256)
    Closing --> LeaseCancel: 256 retries full
    ReleaseRetry --> Done: released, fenced, or Done
    LeaseCancel --> Done: lease.cancel()
    Done --> [*]
```

- **Reads during the claim:** If a restore slot is free, `claim` starts to read the
  snapshot and the newest segment while its CAS is under way. A failed claim stops
  these reads and gives the slot back. If a read ahead fails, `restore` reads this
  file again and then one file at a time, because reads at the same time share the
  connection. If that fails too, `Restoring` fails.
- **Compaction and `Prepared`:** `compact()` freezes one boundary, drops `s.mu`
  during `stage()`, and re-acquires it to install. `Prepared` holds the verified
  snapshot for the next publish or release to install. At the hard 2048-delta or
  240 MiB barrier, compaction installs it with its own CAS. `Close` does not
  wait for a snapshot that is still uploading; GC deletes an uninstalled upload
  once the manifest has no owner. Before the upload, `stage()` writes a
  [cleanup reminder](../guides/storage.md#offline-export-and-retention) when
  this session has not yet written one for that due time, and it stops the
  upload after 30 minutes.
- **`PublishAndRelease` vs. `Close`:** `PublishAndRelease` sets
  `s.released = true` (never `s.closed = true`) so `Close` still closes
  `s.image`, clears `s.tracker`, and deletes `s.key` from `p.active`.
- **Ambiguous commits:** If `ErrOutcomeUnknown` is resolved by `committed()`,
  `Publish` returns `nil`, but `s.tracker` is already `nil` so the session
  cannot be reused and closes. `s.attempted` retains the exact manifest bytes
  so `release()` can clear ownership only if that exact manifest is current.
  A `PublishAndRelease` resolved this way has cleared the owner, so it also sets
  `s.released` and `Close` sends nothing.
- **Bounded release retries:** Non-fenced release errors retry with 1 to 10
  seconds of backoff. Up to 256 retries run at once; when that limit is reached,
  the publisher cancels the node lease so peers can recover ownership.

### 3.3 PITR observation receipt

Each batch records `Started` before its CAS. That is only a lower bound;
time-based PITR requires an observation recorded **after** CAS succeeds.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> InMemory: CAS OK (observed = max(Started, now))
    InMemory --> InMemory: idle .ack PUT fails
    InMemory --> Persisted: next CAS, release, compact, .ack, or takeover
    Persisted --> Persisted: later takeovers preserve Observed
```

| Path | How `observed_ns` is persisted |
| --- | --- |
| **Next publish or release** | Stamped on the newest open journal entry in the manifest CAS (0 extra PUTs). The batch written by `PublishAndRelease` gets its time at the next takeover. |
| **Idle actor** | Only with history: debounced `.ack` PUT after `IdleConfirmDelay`, or up to 60 s if the next save usually comes within about 40 s (stopped by the next publish or `Close`). The timer is not re-armed: if the PUT still fails after the conditional-write retries (3.4), the next publish, release or takeover records the time. |
| **Compaction** | Copied into `snapshotLink.Observed`. |
| **Takeover (`claim`)** | Uses the time in an existing `.ack`; if there is none, stamps `max(Started, now)` as a conservative upper bound. Any other failure to read it fails the claim. |

- A missing observation blocks `--at-time` export, only for times after the
  unproven batch started, and can stop the GC floor from advancing. It never
  blocks reads or writes.

### 3.4 Conditional write settlement (`PutIfSettled`)

`PutIfSettled` runs up to 4 attempts (`0..3`) with identical body and guard.

```mermaid
stateDiagram-v2
    [*] --> Attempt: PutIfAbsent / PutIfMatch
    Attempt --> Applied: applied + new valid version
    Attempt --> DefiniteConflict: not applied (attempt 0)
    Attempt --> DefiniteError: non-ambiguous error (attempt 0)
    Attempt --> Reconcile: retry conflict or ErrOutcomeUnknown
    Attempt --> Unknown: retry error or bad returned version

    Reconcile --> Applied: GET body matches + new version
    Reconcile --> GuardLost: guard changed or missing
    Reconcile --> Attempt: guard unchanged & retries left
    Reconcile --> Unknown: GET error, cancel, invalid version, or retries exhausted

    Applied --> [*]
    DefiniteConflict --> [*]
    DefiniteError --> [*]
    GuardLost --> [*]
    Unknown --> [*]
```

- Only `attempt == 0` treats `applied=false, err=nil` as a definite conflict.
  On retries, a conflict may be caused by the first delayed PUT, so `Reconcile`
  reads the key back.
- Backoff between retries is `10ms × 2^attempt` (or the provider's
  `ContentionPause`); when `errors.Is(err, ErrThrottled)`, backoff uses
  `max(delay, ThrottleWait(ctx, attempt))` unless `WithoutThrottleWaits` is set
  on the context (as in lease renewal).
- `GuardLost` wraps `ErrOutcomeUnknown`: the original write may have committed,
  so lease keepers stop immediately.
