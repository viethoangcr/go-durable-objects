# `godo` Architecture Overview

`godo` is a Go runtime for SQLite-backed durable actors (Durable Objects). Each
actor is a small, isolated SQLite database whose durable state, single-writer
ownership, and optional point-in-time recovery (PITR) rely **only on object
storage** (Cloudflare R2, Amazon S3, or Azure Blob). Local disk and memory are
disposable caches.

## 1. Mental Model: How a Request Works

Think of every actor as an independent micro-database addressed by
`(namespace, actor_id)`—for example, `("chatroom", "harbor")` or
`("order", "acme:42")`.

- **Activation (cold start):** When a request arrives for an actor not currently
  in memory, one pod claims ownership in object storage using a conditional
  write (CAS) on the actor's manifest (`leader.json`), downloads the latest
  snapshot + deltas, and opens a local SQLite file.
- **Writes (turns):** Requests for the same actor execute one at a time inside
  a SQLite transaction (**turn**). `godo` captures the changed SQLite pages
  from the WAL, encodes them as a compact LTX delta, and writes them to object
  storage via manifest CAS before replying to the caller.
- **Reads:** While the owning pod's node lease is valid, clean reads run
  directly against local SQLite with **zero object-storage calls**.
- **Failover:** Each pod periodically renews a node lease in object storage. If
  a pod crashes or loses its lease, another pod waits out the lease, increments
  the actor's `epoch` via CAS, restores the SQLite file from object storage,
  and resumes serving. The old pod is fenced out and cannot publish stale state.

## 2. Core Concepts

| Term | Plain-English Meaning |
| --- | --- |
| **Actor** | One isolated SQLite database identified by `(namespace, actor_id)` with single-writer serialized execution. |
| **Namespace** | A named actor type (like `counter` or `chatroom`) sharing the same Go handlers and SQLite migrations. |
| **Turn** | One serialized handler execution inside a SQLite `BEGIN IMMEDIATE` transaction (no external I/O allowed). |
| **Manifest (`leader.json`)** | Small JSON + binary-framed file in object storage that is the sole authority for an actor's owner, `epoch`, `generation`, snapshot pointer, and recent inline deltas. Updated with Compare-And-Swap (`If-Match` / `If-None-Match`). |
| **Lease & Fencing** | Each pod renews a heartbeat file in object storage. **Fencing** rejects writes from any pod whose lease expired or whose manifest `If-Match` ETag no longer matches. |
| **Epoch** | Counter in `leader.json` that increments on every ownership claim or deletion. Prevents stale pods and cached peer routes from acting as owner. |
| **Generation** | Random 128-bit ID for one lifetime of an actor. `DeleteAll` tombstones the current generation; the next claim creates a fresh one. Idempotency keys, streams, and PITR never cross generations. |
| **Batch / TXID** | A `TXID` is one committed SQLite LTX transaction; a `Batch` is one published group-commit delta (merging concurrent turns). PITR boundaries align to published batch ends. |
| **LTX & `.seg`** | Page-level SQLite deltas (`superfly/ltx` v3) verified with rolling XOR checksums. Small deltas sit inline inside `leader.json`; when the inline tail fills, they seal into an immutable `"GSEG"` `.seg` object. |
| **Hot / WarmDormant / Cold** | **Hot:** SQLite file open in memory. **WarmDormant:** SQLite handle closed (`0` FDs, `0` PUTs) while the local file and lease stay (`~2–5 ms` reopen, `0` GETs). **Cold:** Lease released and local file deleted; next request restores from object storage. |
| **Head** | `(ltx.Pos, Schema, Alarm)` — the actor's committed LTX position/checksum, SQLite `user_version`, and projected alarm wake-hint key. |

> **Version numbers in `godo`:** The codebase uses several independent versions
> that are easy to confuse: **`v0.1.x`** is the Go module release; **`v1/`** is
> the object-storage key prefix and HTTP/gRPC API package (`actor.v1`);
> **`format: 2`** is the binary-framed `leader.json` storage format; **`v3`** is
> the bundled server's cluster binary marker; and `"v1 → v2 → v3"` in
> [evolution-v1-to-v3.md](reference/evolution-v1-to-v3.md) refers to internal
> historical design milestones. See [compatibility](reference/compatibility.md).

## 3. Request & Persistence Flow

```mermaid
flowchart TB
    Client["Client (HTTP / gRPC / WS)"] --> Server["actor.Server<br/>optional auth hooks"]
    InProcess["App.Invoke (trusted)"] --> Router
    Server --> Router["internal/cluster.Router<br/>30s route cache + mTLS"]
    Router -->|"local or peer forward"| Manager["actor.Manager<br/>admission + eviction + disk cache"]
    Manager --> Loop["actor.turnLoop<br/>serialized SQLite turn + output gate"]
    Loop --> SQLite["internal/sqlite<br/>WAL commit + pure-Go tail capture"]
    SQLite --> LTX["internal/ltxlog<br/>LTX v3 + rolling XOR"]
    LTX --> Pub["durable.Publisher<br/>inline CAS + .seg seals + leases"]
    Pub --> Store["internal/store<br/>R2 / AWS S3 / Azure Blob"]
    Doctl["cmd/doctl<br/>offline read-only"] -.-> Store
```

In a multi-replica cluster, the receiving pod authorizes the caller and forwards
requests to the actor's owning pod over mutual-TLS (mTLS) gRPC. A standalone
service has no router and calls `actor.Manager` directly. See
[transports and authorization](guides/transports-and-auth.md).

## 4. Core State Machines

### Actor Residency (`Hot` / `WarmDormant` / `Cold`)

```mermaid
stateDiagram-v2
    [*] --> Cold: Invoke on absent key
    Cold --> Activating: claimSlot() + Acquire()
    Activating --> Hot: restore OK + SQLite open
    Activating --> [*]: error / fenced
    Hot --> WarmDormant: pressure / IdleDBClose (clean, !dirty)
    WarmDormant --> Hot: reopen local SQLite (0 GETs)
    Hot --> Draining: pressure / IdleEvict / Drain
    WarmDormant --> Draining: pressure / IdleEvict / Drain
    Draining --> [*]: PublishAndRelease + Close (deletes p.active)
```

### Publication Path (Binary-Framed Journal)

```mermaid
stateDiagram-v2
    [*] --> Speculate: SQLite tx.Commit + WAL LTX capture
    Speculate --> Provisional: WriteBehindWindow > 0 & safe turn (0 RTTs)
    Speculate --> GroupWait: Durable mode (GROUP_COMMIT_WINDOW_MS)
    Provisional --> Flush: deadline / byte cap / drain / non-provisional turn
    GroupWait --> Flush: window elapsed / checkpoint / drain
    Flush --> InlineCAS: fits in 64 KiB manifest & <= 32 entries (1 PUT)
    Flush --> SealThenCAS: tail full -> PUT .seg, then CAS leader.json
    Flush --> ExternalThenCAS: batch 1, >24 KiB compressed, JOURNAL_INLINE=0 or spill -> PUT .ltx, then CAS
    InlineCAS --> Committed: CAS OK -> record observed_ns in memory
    SealThenCAS --> Committed: CAS OK -> record observed_ns in memory
    ExternalThenCAS --> Committed: CAS OK -> record observed_ns in memory
    Committed --> IdleAck: idleConfirmDelay elapsed -> 1 debounced .ack
    Committed --> [*]
```

All 15 runtime, storage, and cluster state machines are documented in
[reference/state-machines.md](reference/state-machines.md).

## 5. Package Map

| Package / Path | Responsibility | Key Files |
| --- | --- | --- |
| Root (`godo`) | High-level `App` lifecycle, typed `Config`, registry validation, managed/caller-owned servers, lease-loss watchdog. | `godo.go`, `config.go`, `server.go`, `cluster.go`, `registry.go` |
| `actor/` | Registry, serialized SQLite turns, output gate, opt-in write-behind, admission/disk cache, eviction adapter, streams, alarms, HTTP/gRPC/WS server, auth hooks. | `actor.go`, `manager.go`, `turn.go`, `gate.go`, `writebehind.go`, `cache.go`, `eviction.go`, `alarm.go`, `server.go`, `auth.go` |
| `client/` | CGO-free HTTP and WebSocket client: safe retries, unknown outcomes, resumable streams. | `client.go`, `errors.go`, `stream.go` |
| `durable/` | Object-storage publisher: leases, discovery, manifest CAS, `.seg` seals, schema guard, compaction, optional PITR, GC, offline export. | `publisher.go`, `publish.go`, `journal_publish.go`, `journal.go`, `restore.go`, `fetch.go`, `compact.go`, `window.go`, `sparse.go`, `replaced.go`, `cleanup.go`, `retention.go`, `export.go`, `lease.go`, `schema_guard.go`, `scanner.go` |
| `godotest/` | Public test harness: real turns over in-memory store, stream/alarm helpers, fault hooks, in-memory S3 bucket. | `godotest.go`, `store.go`, `stream.go`, `bucket.go` |
| `internal/cluster/` | Manifest-cached peer routing (`30s` TTL, `65,536` cap), cold placement, singleflight owner lookup, mTLS forwarding, stream proxying. | `router.go`, `peer.go`, `alarm.go`, `stream.go` |
| `internal/config/` | Runtime env var parsing, strict `0`/`1` booleans, `-local` rejection, R2/S3/Azure credential loading (`POD_IP`, `COUNTER_SCHEMA`, and `OTEL_*` are parsed by `examples/cmd/godo`). | `config.go`, `runtime.go`, `catalog.go` |
| `internal/eviction/` | Dimension-routed pressure controller (EWMA + hysteresis) and the two Tier-1/Tier-2 eviction policies, `adaptive` (default) and `static`. | `pressure.go`, `policy.go`, `adaptive.go`, `sieve.go`, `static.go` |
| `internal/sqlite/` | CGO SQLite wrapper (`WAL`, `wal_autocheckpoint=0`, `MaxOpenConns=1`) and pure-Go `-shm`/`-wal` frame capture. | `db.go`, `wal.go` |
| `internal/ltxlog/` | Rolling XOR page checksums, LZ4 LTX v3 encoding (`superfly/ltx`), bounds-checked restore. | `tracker.go`, `restore.go` |
| `internal/store/` | Strict conditional `Store` interface, `PutIfSettled`, throttle backoff, Prometheus instrumentation, R2/S3/Azure adapters, `storetest` fakes. | `store.go`, `settle.go`, `keys.go`, `instrument.go`, `factory/`, `storetest/` |
| `internal/telemetry/` | Per-runtime logger, Prometheus collectors, and OpenTelemetry tracing hooks. | `telemetry.go`, `grpc.go` |
| `examples/cmd/godo/` & `cmd/doctl/` | Bundled demo server (HTTP `:8080`, gRPC `:9090`; `-pod` opens health on `:7000`, or `:7001` with peer mTLS on `:7000` when `POD_IP` is set) and offline export CLI. | `examples/cmd/godo/main.go`, `cmd/doctl/main.go` |

`examples/` and `integration/` are separate Go modules depending on the root
module via local `replace` directives, never the reverse. `tools/` is
independent. See [compatibility](reference/compatibility.md#modules).

## 6. Contributor Internals: Lock Ordering

Preserve this strict lock hierarchy to prevent deadlocks under `-race`:

1. **`actor.Manager.mu` (`m.mu`)** guards actor/alarm maps (`m.actors`, `m.alarms`), cache counters (`m.open`, `m.disk`, `m.bytes`), and instance flags (`closed`, `closing`, `calls`, `open`, `disk`).
   - Never run SQLite, object-storage I/O, or wait on `<-a.done` while holding `m.mu`.
   - Never acquire `m.mu` while holding `durable.session.mu` (`s.mu`).
2. **`durable.session.mu` (`s.mu`)** serializes manifest CAS transitions, `Publish`/`PublishAndRelease`, `Validate`/`ValidateLocal`, `compact`, and `Close` on one session.
   - `compact()` releases `s.mu` while staging snapshot objects (`s.stage`), then re-acquires it to install the snapshot pointer or `s.prepared`.
3. **`durable.Publisher` shared state:**
   - `p.active` (`sync.Map`) prevents concurrent local activations of the same actor; `session.Close` must always delete its entry even after `PublishAndRelease` (`s.released = true`).
   - `p.gcRouter` and `p.alarmNamespaces` are `atomic.Pointer` fields read concurrently by maintenance and alarm workers.
4. **`cluster.Router.mu` (`r.mu`)** guards membership, saturation backoff, routes, owner lookups, and connection pools. Never hold it across RPCs or `pub.Owner` calls (`ownerShared` uses a detached bounded context).

For historical design rationale (`v1 → v2 → v3`), Litestream/`superfly/ltx`
internals, and Cloudflare `workerd` comparison, see
[reference/evolution-v1-to-v3.md](reference/evolution-v1-to-v3.md).
