# `godo` Architecture Overview

`godo` is a Go runtime for SQLite-backed durable actors (Durable Objects) whose
state, ownership coordination, and 7-day point-in-time recovery (PITR) rely
exclusively on object storage (Cloudflare R2, Amazon S3, or Azure Blob).

## 1. Package Boundaries

| Package / Path | Responsibility | Key Files |
| --- | --- | --- |
| `actor/` | Actor registry, serialized SQLite turns, group-commit output gate, opt-in write-behind, admission/disk cache, streams, alarms. | `manager.go`, `turn.go`, `gate.go`, `writebehind.go`, `cache.go`, `alarm.go` |
| `durable/` | Object-storage publisher: node leases, peer discovery, v1/v2 publish & restore, 64 KiB binary-framed manifest + `.seg` seals, compaction, retention GC, offline `doctl` export. | `publisher.go`, `history.go`, `publish_v1.go`, `publish_v2.go`, `restore_v1.go`, `restore_v2.go`, `journal.go`, `compact.go`, `retention.go`, `export.go`, `lease.go`, `scanner.go` |
| `internal/cluster/` | Manifest-cached peer routing (`30s` TTL, `16,384` cap), singleflight owner lookup, mTLS peer forwarding, stream proxying. | `router.go`, `alarm.go`, `stream.go` |
| `internal/config/` | Centralized env var parsing, strict `0`/`1` booleans, `-local` rejection, and shared R2/S3/Azure credential loading. | `config.go`, `runtime.go` |
| `internal/sqlite/` | CGO SQLite wrapper (`WAL`, `wal_autocheckpoint=0`, `MaxOpenConns=1`) + pure-Go `-shm`/`-wal` frame tail capture. | `db.go`, `wal.go` |
| `internal/ltxlog/` | Rolling XOR page checksums, LZ4 LTX v3 encoding (`superfly/ltx`), bounds-checked restore. | `tracker.go`, `restore.go` |
| `internal/store/` | Strict conditional `Store` interface, `PutIfSettled`, Prometheus instrumentation, provider factory (`r2`, `s3store`, `azblob`), and `storetest` fakes. | `store.go`, `settle.go`, `keys.go`, `instrument.go`, `factory/`, `storetest/` |
| `cmd/godo/` & `cmd/doctl/` | Server entrypoint (HTTP `:8080`, gRPC `:9090`, peer mTLS `:7000`, metrics/pprof `:7001`) and offline read-only export CLI. | `cmd/godo/main.go`, `cmd/doctl/main.go` |

## 2. System Data Flow

```mermaid
flowchart LR
    Client["Client (HTTP / gRPC / WS)"] --> Router["internal/cluster.Router\n(30s route cache + mTLS)"]
    Router -->|"local or peer forward"| Manager["actor.Manager\n(admission + disk cache)"]
    Manager --> Loop["actor.instance.loop\n(serialized SQLite turn + group gate)"]
    Loop --> SQLite["internal/sqlite\n(WAL commit + pure-Go tail capture)"]
    SQLite --> LTX["internal/ltxlog\n(LTX v3 + rolling XOR)"]
    LTX --> Pub["durable.Publisher\n(v2 inline CAS + .seg seals + leases)"]
    Pub --> Store["internal/store\n(R2 / AWS S3 / Azure Blob)"]
    Doctl["cmd/doctl\n(offline read-only)"] -.-> Store
```

## 3. Lock Ordering & Concurrency Rules

Preserve strict lock hierarchy to prevent deadlocks under `-race`:

1. **`actor.Manager.mu` (`m.mu`)** guards actor maps (`m.actors`, `m.alarms`), disk/open-DB counters (`m.open`, `m.disk`, `m.bytes`), and `instance` scheduling metadata (`a.closed`, `a.closing`, `a.calls`, `a.open`, `a.disk`).
   - **Never** perform SQLite operations, object-storage I/O, or wait on `<-a.done` while holding `m.mu`.
   - `m.mu` must **never** be acquired while holding `durable.session.mu` (`s.mu`).
2. **`durable.session.mu` (`s.mu`)** serializes manifest CAS transitions, `Publish`/`PublishAndRelease`, `Validate`/`ValidateLocal`, `compact`, and `Close` on one actor session.
   - `compact()` explicitly releases `s.mu` during snapshot object staging (`s.stage`) and re-acquires it to install the snapshot pointer or `s.prepared`.
3. **`durable.Publisher` shared state:**
   - `p.active` (`sync.Map`) prevents concurrent local activations of the same actor; `session.Close` must always `Delete` its entry even after `PublishAndRelease` (`s.released = true`).
   - `p.gcOwner` and `p.alarmNamespaces` are `atomic.Pointer` fields read concurrently by background maintenance and alarm goroutines.
4. **`cluster.Router.mu` (`r.mu`)** guards `peers`, `routes`, `ownerCalls`, and `conns` maps only — never held across RPCs or `pub.Owner` calls (`ownerShared` runs under a detached bounded context).

## 4. Core State Machines

### Actor Residency & Output Gate

```mermaid
stateDiagram-v2
    [*] --> Cold: Invoke on absent key
    Cold --> Activating: claimSlot() + Acquire()
    Activating --> Hot: restore OK + SQLite open
    Activating --> [*]: error / fenced
    Hot --> IdleClosed: IdleDBClose (clean, !dirty)
    IdleClosed --> Hot: reopen local SQLite (0 GETs)
    Hot --> Draining: IdleEvict / capacity / DrainErr
    IdleClosed --> Draining: IdleEvict / capacity / DrainErr
    Draining --> [*]: PublishAndRelease + Close (deletes p.active)
```

### Publication Path (`v2` Binary-Framed Journal)

```mermaid
stateDiagram-v2
    [*] --> Speculate: SQLite tx.Commit + WAL LTX capture
    Speculate --> Provisional: WriteBehindWindow > 0 & safe turn (0 RTTs)
    Speculate --> GroupWait: Durable mode (GROUP_COMMIT_WINDOW_MS)
    Provisional --> Flush: deadline / byte cap / drain / non-provisional turn
    GroupWait --> Flush: window elapsed / checkpoint / drain
    Flush --> InlineCAS: fits in 64 KiB manifest & <= 32 entries (1 PUT)
    Flush --> SealThenCAS: tail full -> PUT .seg, then CAS leader.json
    InlineCAS --> Committed: CAS OK -> record observed_ns in memory
    SealThenCAS --> Committed: CAS OK -> record observed_ns in memory
    Committed --> IdleAck: idleConfirmDelay elapsed -> 1 debounced .ack
    Committed --> [*]
```

Additional runtime, storage, and cluster lifecycles encoded in flags and
records are collected in [reference/state-machines.md](reference/state-machines.md).

For full `v1 → v2 → v3` design rationale, Litestream/`superfly/ltx` deep dive, Cloudflare `workerd` (`12d79f4`) comparison, and measured benchmarks, see [reference/evolution-v1-to-v3.md](reference/evolution-v1-to-v3.md).
