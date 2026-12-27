# RFC: Ephemeral Actors, Server-Side `EmitEphemeral`, `EphemeralKV` & Write-Behind Manual Sync

> **Status:** Implemented (Issue #34 Part 1 on `feat/ephemeral-actor`) · 2026-12-26  
> **Tracks:** Issue #34 (Part 1 of 2; Part 2 adds actor-to-actor `Client` / `FanOut` / `ShardedBroadcaster`)  
> **Related:** [architecture.md](../architecture.md) · [reference/state-machines.md](../reference/state-machines.md) · [guides/embedding.md](../guides/embedding.md) · [guides/streams.md](../guides/streams.md) · [guides/storage.md](../guides/storage.md) · [guides/kubernetes.md](../guides/kubernetes.md) · [reference/compatibility.md](../reference/compatibility.md)

## 1. Motivation & Use Cases

Prior to this change, every namespace in a durable `godo` cluster paid the full
durability pipeline—temp directory creation, SQLite WAL + LTX capture,
`leader.json` CAS lease acquisition, and manifest publication—even for
transient coordination workloads. At the same time, two closely related gaps
affected durable actors as well:

1. **No server-side ephemeral broadcasts on durable actors:** Connected clients
   could send `ephemeral.broadcast` frames (`actor/hub.go`), but server-side
   handlers only had `Turn.EmitBroadcast`, which unconditionally creates
   `_do_events`, writes SQLite, captures LTX, and waits for manifest CAS.
   Transient room signals (presence rosters, typing indicators, live token
   streams) should never bloat `_do_events` or trigger object-storage PUTs.
2. **No per-namespace ephemeral actors:** Workloads that want a single-writer
   addressable actor (`Key{Namespace, ID}`) that disappears after an idle TTL
   (e.g., 30 minutes) without streaming backups to object storage had no native
   mode:
   - **Pure-RAM ephemeral (`Migrations == nil`):** live presence rooms, WebRTC
     signaling, exact single-writer rate limiters / concurrency semaphores,
     circuit breakers, matchmaking lobbies, single-hub control signals, and
     secret-safe one-time tokens / nonces (`EphemeralKV`).
   - **Local disk-SQLite ephemeral (`Migrations != nil`):** multi-megabyte
     scratchpad workspaces, session caches, or queryable transient state that
     reuses `Turn.SQL` and Tier-1 `IdleDBClose` (0 RAM and 0 FDs while idle
     during a long `IdleTTL`) with 0 object-storage streaming.
3. **No manual sync barrier for long-running write-behind tasks:** Coding-agent
   sessions and similar multi-step workflows run for tens of seconds, emitting
   dozens of intermediate updates (token chunks, tool outputs, partial diffs)
   before wanting one durable checkpoint when the prompt completes. Previously,
   `Method.RequireDurable` was static per method, there was no caller-triggered
   `Sync` barrier, and `Turn.EmitBroadcast` forced a durable flush on every
   intermediate step.

### Why Issue #34 Was Split Into Two PRs

Although #34's sharded broadcast tree (`durable root -> N ephemeral shards ->
subscribers`) composes ephemeral actors with actor-to-actor RPC, the two halves
have a clean implementation and review boundary:

| Part | Scope | Review / Invariant Surface |
| --- | --- | --- |
| **Part 1 (this PR)** | Per-namespace `Ephemeral: true` + `IdleTTL`, local SQLite (`OpenLocal`) vs. pure RAM (`NewState`), `OnActivate`/`OnDeactivate`, `Turn.EmitEphemeral` + `Manager.BroadcastEphemeral`, `EphemeralKV`, Write-Behind manual sync (`Turn.RequireDurable`, `Sync`, `X-Actor-Sync`), Rendezvous ephemeral routing, `NamespaceSchema.Ephemeral`, and Transfer-Before-Drain blob handoff. | Proving **0 object-storage calls** on ephemeral turns/activations, safe Tier-1/Tier-2 eviction, `A → B → A` disk hygiene, rolling-upgrade compatibility, and RAM-only privacy for `EphemeralKV`. |
| **Part 2 (follow-up PR)** | First-class actor-to-actor `actor.Client` / `Stub`, `x-actor-call-depth` propagation across mTLS, runtime no-I/O-inside-turns guard, bounded `actor.FanOut`, lifecycle-bound `Client.Subscribe`, `BroadcastRelayDefinition` + `ShardedBroadcaster`, and multi-replica `kind` sharded broadcast tree test. | Hop-depth safety without mutating `_do_requests` fingerprints, cycle/deadlock prevention, stream cancellation on drain, and multi-replica `kind` chaos testing. |

---

## 2. Design & Key Decisions

### 2.1 Cloudflare DO (`workerd`) Comparison & Synchronous Two-Phase Model

Cloudflare Durable Objects run a single-threaded JS isolate with **input gates**
and **output gates**: synchronous code and `sql.exec` serialize cleanly, and
async KV storage keeps the input gate closed by default. However, when a DO
`await`s non-storage I/O (such as `fetch()` or a DO-to-DO RPC), Cloudflare
**opens the input gate** so other requests interleave—avoiding head-of-line
blocking and `A → B → A` deadlocks (which is why holding `blockConcurrencyWhile`
across RPCs is an anti-pattern), at the cost of TOCTOU state-interleaving bugs
across every `await`.

`godo` preserves **one uniform two-phase model across both durable and ephemeral
actors**:

1. **Inside a turn (`Method.Handle`):** Strictly synchronous, single-writer,
   lock-free local state transitions (`Turn.SQL` or `Turn.State()`) plus
   non-blocking `Turn.EmitEphemeral(...)` (`streamHub.broadcast` is a bounded
   non-blocking channel offer). No blocking network I/O is permitted inside any
   turn—neither durable nor ephemeral.
2. **Outside the mailbox:** External side effects run in `Turn.AfterCommit`
   (caller goroutine, mailbox unlocked), `AlarmHandler` (durable actors), or
   incarnation lifecycle hooks (`OnActivate`/`OnDeactivate`).

This keeps user handlers lock-free and race-free while avoiding both
Cloudflare's open-input-gate interleaving bugs and `blockConcurrencyWhile`
mailbox deadlocks.

### 2.2 Unified `actor.Definition` / `Turn` API & 3-Tier Durability Spectrum

Rather than splitting `godo` into separate actor managers or servers, all three
durability tiers share one `actor.Definition`, one `actor.Turn`, one
`actor.Manager`, shared admission/eviction budgets (`MaxActors`, `MaxStreams`,
`MaxTotalBytes`), and one HTTP/gRPC/WebSocket server:

| Tier | Local Storage | Object Storage (R2/S3/Azure) | Sync / Flush Trigger | Idle Behavior | Rolling Restart | Crash (`SIGKILL`) |
| --- | --- | --- | --- | --- | --- | --- |
| **1. Durable Sync** *(default)* | Disk SQLite (`emptyDir`) | LTX + manifest CAS on every mutation | Every mutation | Tier-1 `IdleDBClose` → Tier-2 `IdleEvict` | Flush + release + warm handoff | Full recovery (0 loss) |
| **2. Durable Write-Behind** (`WriteBehindWindow > 0`) | Disk SQLite (`emptyDir`) | Provisional local turns (0 PUTs); compacted CAS on flush | `Turn.RequireDurable()`, `Manager.Sync` / `App.Sync`, `X-Actor-Sync: true` (`x-actor-sync`), window timer, 8 MiB batch cap, or drain | Flushes dirty batch before close/evict | Flushes dirty batch to store + handoff | Recovers to last synced point |
| **3. Ephemeral — Lazy Claim** *(default: `Ephemeral: true`, `RendezvousRouting: false`)* | Disk SQLite (`emptyDir`, `OpenLocal`) when `Migrations != nil`; pure Go RAM (`NewState`) when `Migrations == nil` | `1G+1P` lazy `leader.json` claim on activation, **`0` calls on turns**, `1P` release on eviction/drain (`0` LTX) | Never streams turns to object storage | Disk SQLite: Tier-1 `IdleDBClose` → deleted after `IdleTTL`; Pure RAM: evicted after `IdleTTL` | Release `leader.json` + blob handoff to successor (epoch `N → N+1`, **0 rebalance window**) | Lost; next invoke starts fresh after TTL |
| **4. Ephemeral — Rendezvous** *(opt-in: `Ephemeral: true`, `RendezvousRouting: true`)* | Same (`OpenLocal` if `Migrations != nil`; pure Go RAM if `nil`) | **`0` calls** on activations, turns, and failover (`0 leader.json`, `0 LTX`) | Never streams turns to object storage | Same (`IdleDBClose` / `IdleTTL`) | Transfer-Before-Drain blob handoff + local redirect before `AnnounceDrain` | Lost; immediate failover (`<3s`) to next peer |

#### Key API additions
- **`Definition`:** `Ephemeral`, `RendezvousRouting` (default `false`; rejected
  in `NewManager` when `!Ephemeral`), `IdleTTL`, `NewState`,
  `Snapshot`/`Restore`, `OnActivate`/`OnDeactivate` (ephemeral namespaces also
  reject `Alarm`, `WriteBehindWindow`, `IdempotencyWindow`, `RequireDurable`,
  `LeaseBoundedRead`, and mismatched `Snapshot`/`Restore`; `IdempotencyKey` is
  optional on ephemeral mutations since no `_do_requests` table exists).
- **`EphemeralKVOptions`:** exposes `RendezvousRouting` (default `false`) so
  callers choose between lazy-claim fencing (`leader.json` stores only
  `(owner, epoch, schema)` routing metadata—never KV keys/values) or zero-store
  Rendezvous routing for high-churn one-time tokens.
- **`Turn` & `LifecycleContext`:** `Turn.Key()`, `Turn.State()`,
  `actor.StateAs[T](*Turn)`, `Turn.Streams(tag)`, `Turn.EmitEphemeral(tag, kind,
  payload)`, `Turn.RequireDurable()`, and `LifecycleContext`
  (`BroadcastEphemeral`, `Streams`).
- **Write-Behind manual sync (coding-agent workflow):**
  - Provisional write-behind turns **allow `Turn.EmitEphemeral`** without
    forcing a durable flush (unlike `Turn.EmitBroadcast`), dispatching `Seq: 0`
    frames right after local SQLite commit.
  - When a multi-step task completes, the handler calls `t.RequireDurable()`,
    or the caller invokes `App.Sync(ctx, key)` / `Manager.Sync(ctx, key)` or
    attaches `X-Actor-Sync: true` (HTTP) / `x-actor-sync: true` (gRPC) via
    `actor.WithRequireDurable(ctx)`. Sync flags travel in `context.Context` and
    transport headers—**never** mutating `InvokeRequest.Metadata`, so
    `_do_requests` SHA-256 idempotency fingerprints remain unchanged across
    retries.
  - `Sync` on a clean or non-resident durable actor is a 0-RTT no-op (0
    Validate GETs, 0 PUTs); `Sync` or `WithRequireDurable` on an ephemeral
    namespace returns `actor.ErrInvalid`.
- **Why local disk SQLite for SQL-backed ephemeral actors (`Migrations != nil`):**
  With `:memory:` SQLite, an actor with `IdleTTL: 30m` cannot close its handle
  without discarding state—pinning 1,000 idle 2 MiB actors at 2 GiB RAM. Using
  local `emptyDir` SQLite (`sqlite.OpenLocal`, `wal_autocheckpoint=1000`, no
  `ltxlog.Tracker`) lets Tier-1 `IdleDBClose` reclaim FDs and SQLite page cache
  RAM after 15s idle while reopening in `<1 ms` on any request within `IdleTTL`,
  and deletes the temp dir after `IdleTTL`. Pure-RAM namespaces
  (`Migrations == nil`) still skip SQLite and disk completely.

### 2.3 Why Rendezvous Hashing (HRW) & Rolling-Restart Hot-Replica Dynamics

`internal/cluster/router.go` routes both durable cold placements and ephemeral
namespaces using **Highest Random Weight (Rendezvous) hashing**:
`SHA-256(namespace + NUL + actor_id + NUL + node_id)`.

| Algorithm | Key movement on scale `N → N+1` | Arbitrary boot IDs (`store.ID`) | Per-call filtering (`Draining`, `Cordoned`, `Saturated`, `SupportsNamespace`) | State / ring maintenance |
| --- | --- | --- | --- | --- |
| `hash % N` (modulo) | `~N/(N+1)` (massive churn) | Requires dense `0..N-1` indexing | Breaks ordering on exclusion | None |
| Consistent hash ring (vnodes) | `~1/N` | Supported | Walk ring forward; uneven load without ~100+ vnodes/peer | Sorted ring rebuild on churn |
| Jump Consistent Hash | `~1/N` | **No** (requires dense `0..N-1` buckets) | **Cannot** exclude arbitrary middle nodes | None |
| **Rendezvous (HRW)** | **Exact `1/N`** | **Native (128-bit random boot IDs)** | **Trivial:** skip ineligible peers in one `O(N)` scan | **Zero** |

For typical cluster sizes (`N = 3..64` pods), Rendezvous scanning `N` peers
takes microseconds, needs no ring state, guarantees deterministic agreement
across every pod independently of Go map iteration order, and naturally handles
dynamic eligibility filters (`Draining`, `Cordoned`, `Saturated`, and
`NamespaceSchema` compatibility).

#### Rolling-restart hot-replica dynamics & mitigations
During a rolling upgrade, `preferredForActor(..., exclude: self)` prefers
higher `Binary` versions and higher namespace schemas when selecting a
**handoff** successor so drained actors migrate forward instead of bouncing onto
old pods that are about to restart next. A known trade-off of forward-only
handoff preference is that the **first new pod** receives a disproportionate
share of handoffs until additional new pods become Ready. `godo` and its
Kubernetes deployment mitigate this in three layers:
1. **`maxSurge` & `minReadySeconds: 25`:** Bring new capacity online ahead of
   drains and space pod replacements (`docs/guides/kubernetes.md`).
2. **Closed-loop saturation spillover (`EVICTION_POLICY=adaptive`):** Once a
   successor enters `BandScarce`/`BandCritical` (`>= 0.75`), it rejects new
   cold placements and handoffs with `x-node-saturated: 1`, causing callers and
   draining peers to spill immediately to other healthy peers without backoff.
3. **Default Lazy `leader.json` Claim vs. Opt-In Rendezvous (`Option B`):**
   Head-to-head benchmarking (Section 3 below) showed a sharp crossover around
   **`R ≈ 100` requests per actor lifetime**:
   - **Default (`Ephemeral: true, RendezvousRouting: false`):** Uses
     `durable.Publisher.AcquireEphemeral` to claim/release `(owner, epoch)` in
     `leader.json` with **0 LTX restore and 0 per-turn `Publish`/`Validate`
     calls**. This preserves `STICKY_LOCAL_PLACEMENT=1` (`0` peer hops behind
     an L7 sticky proxy, `1.00×` stream slots), prevents HPA scale-up resets,
     eliminates the `A1 → B → A2` rolling-restart rebalance window, and keeps
     hard CAS split-brain fencing. *(Released ephemeral `leader.json` manifests
     are retained—never deleted by `DeleteImmutable`—to keep epoch fencing
     airtight; they are ~200 B of metadata.)*
   - **Opt-in (`Ephemeral: true, RendezvousRouting: true`):** Skips
     `leader.json` and `STICKY_LOCAL_PLACEMENT` completely so every replica
     agrees on one Rendezvous owner with **0 object-storage calls**—ideal for
     high-churn, short-lived actors (`R < 50`) where activation RTT and zero
     bucket metadata matter more than L7 stickiness.

### 2.4 Graceful Blob-Storage Handoff, Disk Hygiene & Privacy Contract

Both ephemeral routing modes reuse temporary single-use handoff blobs
(`meta/handoff/<actor>/<nonce>.bin`) carried via `InternalActorService.Handoff`:
- **Default lazy-claim ephemeral (`RendezvousRouting: false`):** After
  `BeginDrain`, Pod A drains the actor (`CloseLocal()` / `Snapshot`), releases
  `leader.json` (`Owner = zero`), deletes its `actor-*` temp dir, uploads the
  handoff blob, and sends `Handoff(key, handoff_key, schema)` to Pod B. Pod B
  verifies `Owner == zero`, downloads & immediately deletes the blob
  (`TakeEphemeralHandoff`), and calls `InstallEphemeral` (claiming epoch `N+1`
  via `AcquireEphemeral`). Because `leader.json` pins `owner = B`, new pods
  joining before `B` drains forward straight to `B` with **zero rebalance gap**.
- **Opt-in Rendezvous ephemeral (`RendezvousRouting: true`):** Uses
  **Transfer-Before-Drain** while Pod A is Cordoned (before `BeginDrain`),
  recording a local `handedOff[key] = Pod B` redirect until `AnnounceDrain(true)`:

```mermaid
sequenceDiagram
    participant C as Client / Peer
    participant A as Pod A (Draining)
    participant S as Object Store (meta/handoff/)
    participant B as Pod B (Rendezvous Successor)

    Note over A: SIGTERM -> Router.Cordon() (rejects new cold keys;<br/>still serves already-resident ephemeral keys)
    A->>A: DrainEphemeral(): quiesce key, CloseLocal() WAL truncate,<br/>read db.sqlite (or Snapshot(state)), os.RemoveAll(tempDir)
    A->>S: PutEphemeralHandoff(key, bytes) -> meta/handoff/<actor>/<nonce>.bin
    A->>B: InternalActorService.Handoff(key, handoff_key, schema)
    B->>S: TakeEphemeralHandoff() -> Get + immediate DeleteImmutable
    B->>B: InstallEphemeral() -> fresh actor-<rand>/db.sqlite (or Restore)
    B-->>A: OK
    A->>A: Record handedOff[key] = Pod B
    C->>A: Straggling request before AnnounceDrain
    A->>B: Transparent forward to Pod B
    A->>S: BeginDrain() / AnnounceDrain(true)
    Note over C,B: Peers drop Pod A from Rendezvous -> route directly to Pod B
```

#### Why blob-storage handoff first (vs. peer-to-peer mTLS streaming)
- Disk-backed ephemeral SQLite databases can easily exceed gRPC's 8 MiB unary
  `DefaultMaxBytes` ceiling; peer-to-peer transfer would require a new
  client-streaming `HandoffStream` RPC with chunk framing, flow control, and
  receiver temp-file assembly.
- Blob handoff reuses `store.Store` (`PutIfAbsent`/`Get`/`DeleteImmutable`),
  provider retries/metrics, and `durable.Publisher.collect` (which sweeps
  orphaned `meta/handoff/` blobs older than 15 minutes), needing only two
  optional proto3 fields (`handoff_key`, `schema`) on `HandoffRequest`.
- Normal ephemeral cold activations and turns still incur **0 object-storage
  GETs and 0 PUTs**—Pod B fetches a handoff blob **only** when explicitly
  handed a validated `handoff_key` by a draining peer.
- Peer-to-peer LAN streaming remains a drop-in internal optimization later if
  high-churn clusters want zero-egress handoffs.

#### Disk hygiene across `A → B → A` handoffs
Both durable and disk-SQLite ephemeral actors allocate a fresh random directory
(`os.MkdirTemp(opts.Dir, "actor-*")`) per incarnation and remove it via
`defer os.RemoveAll(dir)` **before** closing `a.done` and releasing ownership:
- **Durable:** `A1` flushes via `PublishAndRelease`, deletes `actor-<rand1>`,
  `B` claims epoch 2 in `actor-<rand2>`, drains and deletes `actor-<rand2>`,
  and `A2` claims epoch 3 in `actor-<rand3>` restoring the latest committed
  history.
- **Ephemeral SQLite:** `A1` truncates WAL into `db.sqlite` via `CloseLocal()`,
  uploads `<nonce1>.bin`, deletes `actor-<rand1>`; `B` restores `<nonce1>.bin`
  into empty `actor-<rand2>/db.sqlite` (0 stale `-wal`/`-shm`), deletes
  `<nonce1>.bin`; on `B → A2`, `B` uploads `<nonce2>.bin`, deletes
  `actor-<rand2>`, and `A2` restores `<nonce2>.bin` into `actor-<rand3>/db.sqlite`.
- Pod boots (`-pod`) also wipe `/data/godo-cache` via `CleanOwnedCacheDir`.
  Even when `A2` reuses `A1`'s exact `opts.Dir`, zero stale files exist or can
  collide.

#### Honest CAP, Crash & Rebalance Semantics
- **Unplanned crashes (`SIGKILL`, OOM, node loss):** Graceful drain cannot run;
  all ephemeral state and active subscriptions are lost without recovery and
  the next invocation starts fresh (immediately on next Rendezvous peer when
  `RendezvousRouting: true`, or after `LEASE_TTL` takeover observation when
  `RendezvousRouting: false`).
- **Rendezvous rebalance window on `A1 → B → A2` (`RendezvousRouting: true` only):**
  In opt-in Rendezvous mode (no `leader.json`), if replacement pod `A2` joins
  `r.peers` *before* `B` starts draining, Rendezvous can shift a key back to
  `A2` immediately. If traffic hits `A2` in that gap before `B` drains, `A2`
  cold-activates a fresh incarnation and rejects `B`'s later `InstallEphemeral`
  with `ErrConflict` (`ActorAlreadyActive`) rather than overwriting live state.
  **Default ephemeral (`RendezvousRouting: false`) and durable actors do not
  have this window** because `leader.json` pins `owner = B` until explicit
  release.
- **Network partitions:** Default lazy-claim ephemeral actors retain hard CAS
  split-brain fencing via `leader.json` epochs. Opt-in `RendezvousRouting: true`
  actors can briefly dual-activate during severe asymmetric partitions until
  heartbeats converge.

#### Strict Privacy Contract (`actor.EphemeralKV`)
`actor.EphemeralKV` / `actor.EphemeralKVDefinition` provides bounded TTL,
atomic `SetIfAbsent`, and atomic use-once `GetAndDelete` tokens/nonces with
strict privacy guarantees:
- Sets `Ephemeral: true`, `Migrations: nil`, `Snapshot: nil`, `Restore: nil` —
  KV keys, values, and secrets **never** touch SQLite, local temp files,
  handoff blobs, WAL/LTX, PITR history, Prometheus labels, or logs. (When
  `RendezvousRouting: false`, `leader.json` stores only `(owner, epoch, schema)`
  routing metadata; set `RendezvousRouting: true` to make 0 store calls
  altogether.)
- Zeroes internal value byte slices with `clear(...)` on overwrite, `Delete`,
  `GetAndDelete`, expiry sweep, and `OnDeactivate`.

---

## 3. Benchmarks, Break-Even Analysis & Mode Selection Guide

### 3.1 Single-Node Micro-Benchmarks (`actor/ephemeral_test.go`)

Measured locally (`CGO_ENABLED=1 go test -bench="Benchmark(Ephemeral|DurableBroadcast)" -benchmem ./actor`, AMD Ryzen 7 8745H, Linux amd64):

| Benchmark | Latency | Memory / Op | Allocs / Op | SQLite / Store Calls |
| --- | ---: | ---: | ---: | --- |
| `BenchmarkEphemeralRAMBroadcast` | `4,229 ns/op` (~236k turns/s) | `2,082 B/op` | `31` | `0` SQLite, `0` disk, `0` store |
| `BenchmarkEphemeralSQLiteTurn` | `30,804 ns/op` (~32.5k turns/s) | `4,950 B/op` | `107` | Local SQLite, `0` store |
| `BenchmarkDurableBroadcast` *(in-memory volatile pub)* | `125,272 ns/op` (~8k turns/s) | `34,710 B/op` | `228` | SQLite + `_do_events` + LTX + CAS |

### 3.2 Head-to-Head Cluster Benchmark: Lazy `leader.json` Claim + L7 Sticky vs. Rendezvous

Measured on Linux amd64 (AMD Ryzen 7 8745H, 16 workers, `actor.Manager` +
loopback gRPC peer with `+0.4ms` LAN RTT + `s3_same_region` `GET=26.5ms`,
`PUT=42ms`):

#### Warm Steady-State Behind L7 Sticky Proxy (`10,000` reqs, `100` hot actors)

| Configuration | Throughput | `p50` | `p99` | Stream Slots / Client |
| --- | ---: | ---: | ---: | ---: |
| **Ephem RAM + Lazy Claim + L7 Sticky (`0` hops)** | **425,677 RPS** | **8 µs** | **373 µs** | **1.00×** |
| Ephem RAM + Rendezvous (`N=3`, loopback `0ms`) | 122,439 RPS | 110 µs | 569 µs | 1.67× |
| Ephem RAM + Rendezvous (`N=3`, LAN `+0.4ms`) | 18,726 RPS | 1.24 ms | 1.82 ms | 1.67× |
| Ephem RAM + Rendezvous (`N=10`, LAN `+0.4ms`) | 14,065 RPS | 1.31 ms | 1.87 ms | 1.90× |
| **Ephem Disk-SQLite + Lazy Claim + L7 Sticky (`0` hops)** | **135,461 RPS** | **87 µs** | **512 µs** | **1.00×** |
| Ephem Disk-SQLite + Rendezvous (`N=3`, LAN `+0.4ms`) | 21,662 RPS | 632 µs | 1.95 ms | 1.67× |

#### Cold Actor Activations (`200` fresh actors, `s3_same_region` `GET=26.5ms, PUT=42ms`)

| Configuration | Rate | `p50` | `p99` | S3 Calls (`200` actors) | Est. S3 Cost / 1M Actors |
| --- | ---: | ---: | ---: | --- | ---: |
| **Ephem RAM + Rendezvous (`N=3`, `+0.4ms`)** | **18,517 act/s** | **1.27 ms** | **1.81 ms** | `0` | **$0.00** |
| **Ephem Disk-SQLite + Rendezvous (`N=3`, `+0.4ms`)** | **4,486 act/s** | **2.26 ms** | **18.1 ms** | `0` | **$0.00** |
| Ephem RAM + Lazy Claim (`1G+1P` claim, `1P` release) | 221 act/s | 69.6 ms | 70.7 ms | `200 GET + 400 PUT` | `$10.40` |
| Durable SQLite (`OpenFresh`, 1 write turn) | 133 act/s | 115.2 ms | 127.6 ms | `200 GET + 600 PUT` | `$15.40` |

#### Break-Even by Requests per Actor Lifetime (`R`, `50` actors, `N=3`, `+0.4ms` LAN)

| Requests / Actor (`R`) | Rendezvous Total | Lazy Claim + Sticky Total | Winner | Lazy Claim S3 Cost / 1M Reqs |
| ---: | ---: | ---: | --- | ---: |
| `1` | **4 ms** | 278 ms | Rendezvous (**~70× faster**) | `$10.40` |
| `5` | **16 ms** | 278 ms | Rendezvous (**~17× faster**) | `$2.08` |
| `20` | **58 ms** | 277 ms | Rendezvous (**~4.8× faster**) | `$0.52` |
| **`100`** | **266 ms** | **277 ms** | **Break-even (`R ≈ 100`)** | `$0.10` |
| **`1,000`** | 2,757 ms | **310 ms** | **Lazy Claim + Sticky (~8.9× faster)** | `$0.01` |

### 3.3 Decision Guide: When to Use Which Mode

| Workload Profile | Recommended Mode | Why |
| --- | --- | --- |
| Ledgers, inventory, billing, durable chatrooms (0-loss) | **Durable Sync** *(default)* | Strict per-turn CAS, PITR, `_do_requests` idempotency, full crash recovery. |
| Coding-agent sessions, collaborative editors, high-rate counters needing checkpoints | **Durable Write-Behind + Manual Sync** (`WriteBehindWindow` + `Turn.RequireDurable` / `App.Sync` / `X-Actor-Sync`) | Provisional SQLite + `EmitEphemeral` at 0 PUTs on intermediate steps; 1 compacted CAS PUT on task finish. |
| Long-lived presence/streaming rooms, 30m SQLite scratchpad workspaces, game lobbies (`R > 100`, L7 sticky proxy, HPA clusters) | **Ephemeral — Lazy Claim** *(default: `Ephemeral: true`)* | **425k RPS / 8µs p50** behind sticky L7 (`1.00×` stream slots), 0 per-turn R2 PUTs, 0 HPA resets, 0 `A1→B→A2` rebalance gap, hard CAS fencing. |
| High-churn short-lived one-time tokens (`EphemeralKV`), WebRTC signaling handshakes, sliding-window rate limiters (`R < 50`, millions of unique IDs, `<3s` crash failover) | **Ephemeral — Rendezvous** *(opt-in: `Ephemeral: true, RendezvousRouting: true`)* | **18.5k cold act/s / 1.3ms p50**, **0** object-storage calls/metadata (`$0.00/1M`), immediate failover on pod loss. |

### 3.4 Verification Coverage
- `CGO_ENABLED=1 ./scripts/verify.sh`: **PASS** (`gofmt`, `go mod tidy`,
  `./scripts/proto.sh --check`, `go vet`, `staticcheck`, `revive`, full `-race`
  tests across all packages, build).
- Targeted regression suites cover both ephemeral modes: default lazy-claim
  (`AcquireEphemeral` once, 0 `Publish`/`Validate`, `STICKY_LOCAL_PLACEMENT=1`
  0-hop local placement, HPA scale-up pinning, `A1 → B → A2` monotonic epochs
  `1 < 2 < 3` with 0 rebalance window and 0 `data/do/` objects), opt-in
  Rendezvous (`0` `Publisher`/`Owner`/`Observe` calls, Transfer-Before-Drain
  blob handoff `A1 → B → A2`), `NamespaceSchema.Rendezvous` mismatch rejection,
  `NewManager` validation, `EmitEphemeral` on durable & ephemeral namespaces,
  Write-Behind manual sync, `EphemeralKV` bounds & RAM zeroing, and 15m orphan
  handoff GC.
