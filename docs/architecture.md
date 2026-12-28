# `godo` Architecture Overview

`godo` is a Go runtime for SQLite-backed durable actors (Durable Objects) whose
state, ownership coordination, and 7-day point-in-time recovery (PITR) rely
exclusively on object storage (Cloudflare R2, Amazon S3, or Azure Blob).

## 1. Core Concepts & Glossary

| Term | Meaning in `godo` |
| --- | --- |
| **Actor** | One isolated SQLite database identified by `(namespace, actor_id)` with serialized turns. |
| **Ephemeral actor** | An actor with a Go value in memory instead of a database. It claims `leader.json` for ownership and epoch only; nothing is restored or published. |
| **Generation** | Random 128-bit ID isolating one lifetime of an actor. `DeleteAll` tombstones the current generation; the next claim creates a fresh one. Idempotency keys, streams, and PITR never cross generations. |
| **Epoch** | Monotonically increasing ownership counter on `leader.json`, incremented on every claim or tombstone. Used to fence stale pods and peer routes. |
| **Batch / TXID** | A `TXID` is one committed SQLite LTX transaction; a `Batch` is one published group-commit delta (which may merge multiple turns). Historical PITR boundaries align to published batch ends. |
| **Head** | `(ltx.Pos, Schema, Alarm)` — the committed database checksum/TXID position, SQLite `user_version`, and projected alarm hint key. |
| **Manifest (`leader.json`)** | The sole CAS-fenced authority for an actor's owner, epoch, generation, snapshot pointer, and (in v2) inline journal trailer. |
| **LTX & `.seg`** | `superfly/ltx` v3 page-level deltas with rolling XOR checksums. In v2, small deltas inline in `leader.json` and roll over into single-object `"GSEG"` `.seg` seals. |
| **WarmDormant** | Resident actor whose SQLite handle is closed (`0` FDs, `0` PUTs to demote) while local file and lease ownership remain (`~2–5 ms` local reopen, `0` GETs). |
| **Fencing** | Rejecting operations from a pod whose monotonic node lease expired or whose manifest CAS guard (`If-Match`) no longer matches. |

## 2. Package Boundaries

| Package / Path | Responsibility | Key Files |
| --- | --- | --- |
| `actor/` | Actor registry, serialized SQLite turns, group-commit output gate, opt-in write-behind, admission/disk cache, streams, alarms, HTTP/gRPC/WebSocket handlers and client auth hooks. | `server.go`, `auth.go`, `manager.go`, `turn.go`, `gate.go`, `ephemeral.go`, `writebehind.go`, `cache.go`, `eviction.go`, `alarm.go` |
| `client/` | CGO-free HTTP and WebSocket client for upstream services: retries with the same key and bytes, unknown outcomes, resumable streams. | `client.go`, `errors.go`, `stream.go` |
| `durable/` | Object-storage publisher: node leases, peer discovery, v1/v2 publish & restore, 64 KiB binary-framed manifest + `.seg` seals, compaction, retention GC, offline `doctl` export. | `publisher.go`, `history.go`, `publish_v1.go`, `publish_v2.go`, `restore_v1.go`, `restore_v2.go`, `journal.go`, `compact.go`, `retention.go`, `export.go`, `lease.go`, `scanner.go` |
| `godotest/` | Public test harness: real turns over an in-memory store, stream and alarm helpers, fault hooks, and an in-memory S3 endpoint for durable recovery tests. | `godotest.go`, `store.go`, `stream.go`, `bucket.go` |
| `internal/cluster/` | Manifest-cached peer routing (`30s` TTL, `65,536` cap), pressure-aware cold placement, singleflight owner lookup, mTLS peer forwarding, stream proxying. | `router.go`, `peer.go`, `alarm.go`, `stream.go` |
| `internal/config/` | Runtime env var parsing, strict `0`/`1` booleans, `-local` rejection, and shared R2/S3/Azure credential loading (`POD_IP`, `COUNTER_SCHEMA` and OTel vars are parsed by `cmd/godo` / `internal/telemetry`). | `config.go`, `runtime.go` |
| `internal/eviction/` | Dimension-routed pressure controller (EWMA + hysteresis) and 8 pluggable Tier-1/Tier-2 eviction policies (`static`, `adaptive`/`cost_wtinylfu`, `cost_s3fifo`, `s3fifo`, `wtinylfu`, `sieve`, `gdsf`, `hyperbolic`). | `pressure.go`, `policy.go`, `s3fifo.go`, `wtinylfu.go`, `sieve.go`, `gdsf.go`, `queues.go` |
| `internal/sqlite/` | CGO SQLite wrapper (`WAL`, `wal_autocheckpoint=0`, `MaxOpenConns=1`) + pure-Go `-shm`/`-wal` frame tail capture. | `db.go`, `wal.go` |
| `internal/ltxlog/` | Rolling XOR page checksums, LZ4 LTX v3 encoding (`superfly/ltx`), bounds-checked restore. | `tracker.go`, `restore.go` |
| `internal/store/` | Strict conditional `Store` interface, `PutIfSettled`, Prometheus instrumentation, provider factory (`r2`, `s3store`, `azblob`), and `storetest` fakes. | `store.go`, `settle.go`, `keys.go`, `instrument.go`, `factory/`, `storetest/` |
| `internal/telemetry/` | Per-runtime logger, Prometheus collectors and OpenTelemetry tracing; nil settings fall back to the process defaults. | `telemetry.go`, `grpc.go` |
| `cmd/godo/` & `cmd/doctl/` | Server entrypoint (HTTP `:8080`, gRPC `:9090`, peer mTLS `:7000`, metrics/pprof `:7001`) and offline read-only export CLI. | `cmd/godo/main.go`, `cmd/godo/server.go`, `cmd/godo/examples.go`, `cmd/doctl/main.go` |

`cmd/godo/`, `examples/` and `integration/` are separate Go modules that depend
on the root library module through local `replace` directives, never the
reverse. `tools/` is an independent tooling module with no dependency on the
root. See [compatibility](reference/compatibility.md#modules).

## 3. System Data Flow

```mermaid
flowchart TB
    Client["Client (HTTP / gRPC / WS)"] --> Server["actor.Server<br/>optional auth hooks"]
    InProcess["App.Invoke (trusted)"] --> Router
    Server --> Router["internal/cluster.Router<br/>30s route cache + mTLS"]
    Router -->|"local or peer forward"| Manager["actor.Manager<br/>admission + eviction + disk cache"]
    Manager --> Loop["actor.instance.loop<br/>serialized SQLite turn + output gate"]
    Loop --> SQLite["internal/sqlite<br/>WAL commit + pure-Go tail capture"]
    SQLite --> LTX["internal/ltxlog<br/>LTX v3 + rolling XOR"]
    LTX --> Pub["durable.Publisher<br/>v2 inline CAS + .seg seals + leases"]
    Pub --> Store["internal/store<br/>R2 / AWS S3 / Azure Blob"]
    Doctl["cmd/doctl<br/>offline read-only"] -.-> Store
```

The first replica authorizes the client; forwarded calls rely on peer mTLS. A
standalone app has no router and calls the manager directly. See
[transports and authorization](guides/transports-and-auth.md).

## 4. Lock Ordering & Concurrency Rules

Preserve strict lock hierarchy to prevent deadlocks under `-race`:

1. **`actor.Manager.mu` (`m.mu`)** guards actor maps (`m.actors`, `m.alarms`), disk/open-DB counters (`m.open`, `m.disk`, `m.bytes`), and `instance` scheduling metadata (`a.closed`, `a.closing`, `a.calls`, `a.open`, `a.disk`).
   - **Never** perform SQLite operations, object-storage I/O, or wait on `<-a.done` while holding `m.mu`.
   - `m.mu` must **never** be acquired while holding `durable.session.mu` (`s.mu`).
2. **`durable.session.mu` (`s.mu`)** serializes manifest CAS transitions, `Publish`/`PublishAndRelease`, `Validate`/`ValidateLocal`, `compact`, and `Close` on one actor session.
   - `compact()` explicitly releases `s.mu` during snapshot object staging (`s.stage`) and re-acquires it to install the snapshot pointer or `s.prepared`.
3. **`durable.Publisher` shared state:**
   - `p.active` (`sync.Map`) prevents concurrent local activations of the same actor; `session.Close` must always `Delete` its entry even after `PublishAndRelease` (`s.released = true`).
   - `p.gcOwner` and `p.alarmNamespaces` are `atomic.Pointer` fields read concurrently by background maintenance and alarm goroutines.
4. **`cluster.Router.mu` (`r.mu`)** guards peer membership, saturation backoff, routes, owner lookups, and connection pools. It is never held across RPCs or `pub.Owner` calls (`ownerShared` runs under a detached bounded context).

## 5. Core State Machines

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
