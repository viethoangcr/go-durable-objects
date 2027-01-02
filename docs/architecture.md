# `godo` architecture overview

`godo` is a Go runtime for SQLite-backed durable actors (Durable Objects). Each
actor is a small, isolated SQLite database. Its durable state, single-writer
ownership, and optional point-in-time recovery (PITR) rely **only on object
storage** (Cloudflare R2, Amazon S3, or Azure Blob). Local disk and memory are
disposable caches.

## 1. Mental model: how a request works

Think of every actor as an independent micro-database addressed by
`(namespace, actor_id)`. For example, `("chatroom", "harbor")` or
`("order", "acme:42")`.

- **Activation (cold start):** When a request arrives for an actor that is not
  in memory, one pod claims ownership in object storage with a conditional write
  (CAS) on the actor's manifest (`leader.json`). Then it downloads the latest
  snapshot and deltas, and opens a local SQLite file.
- **Writes (turns):** Requests for the same actor run one at a time inside a
  SQLite transaction (**turn**). `godo` captures the changed SQLite pages from
  the WAL, encodes them as a compact LTX delta, and writes them to object
  storage through a manifest CAS before replying to the caller. With opt-in
  write-behind, a safe mutation can reply provisionally before publication.
- **Reads:** While the owning pod's node lease is valid, clean reads run
  directly against local SQLite with **zero object-storage calls**.
- **Failover:** Each pod renews a node lease in object storage at a regular
  interval. If a pod crashes or loses its lease, another pod waits out the lease,
  increments the actor's `epoch` through CAS, restores the SQLite file from
  object storage, and resumes serving. The old pod is fenced out and cannot
  publish stale state.

## 2. Core concepts

| Term | Plain-English meaning |
| --- | --- |
| **Actor** | One isolated SQLite database identified by `(namespace, actor_id)` with single-writer serialized execution. |
| **Namespace** | A named actor type (like `counter` or `chatroom`) that shares the same Go handlers and SQLite migrations. |
| **Turn** | One serialized handler execution inside a SQLite `BEGIN IMMEDIATE` transaction. No external I/O is allowed inside a turn. |
| **Manifest (`leader.json`)** | Small JSON + binary-framed file in object storage that is the sole authority for an actor's owner, `epoch`, `generation`, snapshot pointer, and recent inline deltas. It is updated with Compare-And-Swap (`If-Match` / `If-None-Match`). |
| **Lease and fencing** | Each pod renews a time-limited heartbeat file in object storage (its lease). **Fencing** rejects writes from any pod whose lease expired or whose manifest `If-Match` ETag no longer matches. |
| **Epoch** | Counter in `leader.json` that increments on every ownership claim or deletion. It prevents stale pods and cached peer routes from acting as owner. |
| **Generation** | Random 128-bit ID for one lifetime of an actor. `DeleteAll` tombstones the current generation, and the next claim creates a fresh one. Idempotency keys, streams, and PITR never cross generations. |
| **Batch and TXID** | A `TXID` is one committed SQLite LTX transaction. A `Batch` is one published group-commit delta that merges concurrent turns. PITR boundaries align to published batch ends. |
| **LTX and `.seg`** | Page-level SQLite deltas (`superfly/ltx` v3) verified with rolling XOR checksums. Small deltas sit inline inside `leader.json`; when the inline tail fills, they seal into an immutable `"GSEG"` `.seg` object, compressed together. |
| **Hot, WarmDormant, and Cold** | **Hot:** SQLite file is open in memory. **WarmDormant:** SQLite handle is closed (`0` FDs, `0` PUTs) while the local file and lease stay (about 2 to 5 ms to reopen, `0` GETs). **Cold:** Lease is released and the local file is deleted; the next request restores from object storage. |
| **Compaction** | Background job that writes a fresh snapshot (a full SQLite image) and replaces old deltas. It keeps restore chains short. |
| **PITR** | Point-in-time recovery keeps older snapshots and changes for `PITR_WINDOW_DAYS`. It is off by default (`0`). You restore a past version with `doctl export --at-time` or `--at-txid`. |
| **Head** | `(ltx.Pos, Schema, Alarm)`: the actor's committed LTX position and checksum, SQLite `user_version`, and projected alarm wake-hint key. |

> **Version numbers in `godo`:** The codebase uses several independent versions
> that are easy to confuse. **`v0.1.x`** is the Go module release. **`v1/`** is
> the object-storage key prefix. **`/v1/`** is the HTTP and WebSocket path
> prefix, and **`actor.v1`** is the gRPC protobuf package. **`format: 3`** is the
> binary-framed `leader.json` storage format. **`v3`** is the bundled server's
> cluster binary marker. The v1, v2, and v3 names in
> [evolution-v1-to-v3.md](reference/evolution-v1-to-v3.md) refer to internal
> historical design milestones. See
> [compatibility](reference/compatibility.md).

## 3. Request and persistence flow

```mermaid
flowchart TB
    Client["Client (HTTP / gRPC / WS)"] --> Server["actor.Server<br/>optional auth hooks"]
    InProcess["App.Invoke (trusted)"] --> Route{"Cluster enabled?"}
    Server --> Route
    Manager["actor.Manager<br/>admission + eviction + disk cache"]
    Route -->|"yes"| Router["internal/cluster.Router<br/>30s route cache + mTLS"]
    Route -->|"no"| Manager
    Router -->|"local or peer forward"| Manager
    Manager --> Loop["actor.turnLoop<br/>serialized SQLite turn + output gate"]
    Loop --> SQLite["internal/sqlite<br/>WAL commit + pure-Go tail capture"]
    SQLite --> LTX["internal/ltxlog<br/>LTX v3 + rolling XOR"]
    LTX --> Pub["durable.Publisher<br/>inline CAS + .seg seals + leases"]
    Pub --> Store["internal/store<br/>R2 / AWS S3 / Azure Blob"]
    Doctl["cmd/doctl<br/>offline read-only"] -.-> Store
```

In a multi-replica cluster, the receiving pod authorizes the caller and forwards
each request to the actor's owner over mutual-TLS (mTLS) gRPC. A standalone
service has no router: `actor.Server` calls `actor.Manager` directly, and
`App.Invoke` does the same. See
[transports and authorization](guides/transports-and-auth.md).

## 4. Core state machines

### Actor residency (`Hot`, `WarmDormant`, `Cold`)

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

`static` uses the fixed idle timers. `adaptive` closes and evicts actors under
resource pressure and uses the timers as floors when resources are abundant.

### Publication path (binary-framed journal)

```mermaid
stateDiagram-v2
    [*] --> Speculate: SQLite tx.Commit + WAL LTX capture
    Speculate --> Provisional: WriteBehindWindow > 0 & safe turn (0 RTTs)
    Speculate --> GroupWait: Durable mode (GROUP_COMMIT_WINDOW_MS)
    Provisional --> Flush: deadline / byte cap / drain / non-provisional turn
    GroupWait --> Flush: window elapsed / checkpoint / drain
    Flush --> InlineCAS: fits in the 64 KiB manifest and 32-entry limit (1 PUT)
    Flush --> SealThenCAS: tail full; PUT .seg (usually done ahead), then CAS leader.json
    Flush --> ExternalThenCAS: batch 1, over 24 KiB after compression, JOURNAL_INLINE=0, or spill; PUT .ltx, then CAS
    InlineCAS --> Committed: CAS OK; record observed_ns in memory
    SealThenCAS --> Committed: CAS OK; record observed_ns in memory
    ExternalThenCAS --> Committed: CAS OK; record observed_ns in memory
    Committed --> IdleAck: idleConfirmDelay elapsed with history; 1 debounced .ack
    Committed --> [*]
```

All 15 runtime, storage, and cluster state machines are documented in
[reference/state-machines.md](reference/state-machines.md).

## 5. Package map

| Package / path | Responsibility | Key files |
| --- | --- | --- |
| Root (`godo`) | High-level `App` lifecycle, typed `Config`, registry validation, managed and caller-owned servers, lease-loss watchdog. | `godo.go`, `config.go`, `server.go`, `cluster.go`, `registry.go` |
| `actor/` | Registry, serialized SQLite turns, output gate, opt-in write-behind, admission and disk cache, eviction adapter, streams, alarms, HTTP/gRPC/WS server, auth hooks. | `actor.go`, `manager.go`, `turn.go`, `gate.go`, `writebehind.go`, `cache.go`, `eviction.go`, `alarm.go`, `server.go`, `auth.go` |
| `client/` | CGO-free HTTP and WebSocket client: safe retries, unknown outcomes, resumable streams. | `client.go`, `errors.go`, `stream.go` |
| `durable/` | Object-storage publisher: leases, discovery, manifest CAS, `.seg` seals, schema guard, compaction, optional PITR, GC, offline export. | `publisher.go`, `publish.go`, `journal_publish.go`, `journal.go`, `restore.go`, `fetch.go`, `compact.go`, `history.go`, `window.go`, `sparse.go`, `replaced.go`, `cleanup.go`, `retention.go`, `export.go`, `lease.go`, `schema_guard.go`, `alarm.go`, `alarm_timers.go`, `scanner.go` |
| `godotest/` | Public test library: real turns over an in-memory store, stream and alarm helpers, fault hooks, in-memory S3 bucket. | `godotest.go`, `store.go`, `stream.go`, `bucket.go` |
| `internal/cluster/` | Manifest-cached peer routing (`30s` TTL, `65,536` cap), cold placement, singleflight owner lookup, mTLS forwarding and server with certificate reload from disk, stream proxying. | `router.go`, `peer.go`, `alarm.go`, `stream.go` |
| `internal/config/` | Runtime env var parsing, strict `0`/`1` booleans (`AWS_VIRTUAL_HOSTED_STYLE_REQUEST` also accepts `true`), `-local` rejection, R2/S3/Azure credential loading (`POD_IP`, `COUNTER_SCHEMA`, and `OTEL_*` are parsed by `examples/cmd/godo`). | `config.go`, `runtime.go`, `catalog.go` |
| `internal/eviction/` | Dimension-routed pressure controller (EWMA + hysteresis) and the two Tier-1/Tier-2 eviction policies, `adaptive` (default) and `static`. | `pressure.go`, `policy.go`, `adaptive.go`, `sieve.go`, `static.go` |
| `internal/sqlite/` | CGO SQLite wrapper (`WAL`, `wal_autocheckpoint=0`, `MaxOpenConns=1`) and pure-Go `-shm`/`-wal` frame capture. | `db.go`, `wal.go` |
| `internal/ltxlog/` | Rolling XOR page checksums, LZ4 LTX v3 encoding (`superfly/ltx`), bounds-checked restore. | `tracker.go`, `restore.go` |
| `internal/store/` | Strict conditional `Store` interface, `PutIfSettled`, throttle backoff, Prometheus instrumentation, R2/S3/Azure adapters, `storetest` fakes. | `store.go`, `settle.go`, `keys.go`, `instrument.go`, `factory/`, `storetest/` |
| `internal/telemetry/` | Per-runtime logger, Prometheus collectors, and OpenTelemetry tracing hooks. | `telemetry.go`, `grpc.go` |
| `examples/cmd/godo/` and `cmd/doctl/` | Bundled demo server (HTTP `:8080`, gRPC `:9090`; `-pod` opens health on `:7000`, or `:7001` with peer mTLS on `:7000` when `POD_IP` is set) and offline export CLI. | `examples/cmd/godo/main.go`, `cmd/doctl/main.go` |

`examples/` and `integration/` are separate Go modules that depend on the root
module through local `replace` directives. The root never depends on them.
`tools/` is independent. See
[compatibility](reference/compatibility.md#modules).

## 6. Contributor internals: lock ordering

Preserve this strict lock hierarchy to prevent deadlocks under `-race`:

1. **`actor.Manager.mu` (`m.mu`)** guards actor and alarm maps (`m.actors`, `m.alarms`), cache counters (`m.open`, `m.disk`, `m.bytes`), and instance flags (`closed`, `closing`, `calls`, `open`, `disk`).
   - Never run SQLite, object-storage I/O, or wait on `<-a.done` while holding `m.mu`.
   - Never acquire `m.mu` while holding `durable.session.mu` (`s.mu`).
2. **`durable.session.mu` (`s.mu`)** serializes manifest CAS transitions, `Publish`/`PublishAndRelease`, `Validate`/`ValidateLocal`, `compact`, and `Close` on one session.
   - `compact()` releases `s.mu` while staging snapshot objects (`s.stage`), then re-acquires it to install the snapshot pointer or `s.prepared`.
3. **`durable.Publisher` shared state:**
   - `p.active` (`sync.Map`) prevents concurrent local activations of the same actor. `session.Close` must always delete its entry, even after `PublishAndRelease` (`s.released = true`).
   - `p.gcRouter` is an `atomic.Pointer` field read concurrently by maintenance workers.
4. **`cluster.Router.mu` (`r.mu`)** guards membership, saturation backoff, routes, owner lookups, and connection pools. Never hold it across RPCs or `pub.Owner` calls (`ownerShared` uses a detached bounded context).

For historical design rationale (the v1, v2, and v3 milestones),
Litestream/`superfly/ltx` internals, and a Cloudflare `workerd` comparison, see
[reference/evolution-v1-to-v3.md](reference/evolution-v1-to-v3.md).
