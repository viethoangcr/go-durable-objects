# Embedding godo

Start with the [inventory quick start](../../examples/inventory/README.md), a
complete service in its own Go module, or generate one with deployment files from the
[starter application](starter.md).

A namespace provides ordered SQL migrations, named handlers, and optional
stream, alarm, write-behind, and idempotency settings. Keep the registry
immutable after starting the manager.

## Turns, migrations, and side effects

Empty generations start at schema zero. Until the first new mutation commits,
reads preview the migrations in a transaction that rolls back; keep
initialization deterministic.

- Use `turn.SQL` only inside the handler for CPU and local SQLite work. Never
  perform external I/O inside a turn.
- The runtime owns transactions and the reserved `_do_*` tables. A handler
  error rolls back its turn; a panic or `turn.Abort()` also evicts the
  incarnation.
- Use `turn.AfterCommit` for best-effort I/O on the caller goroutine after the
  output gate. The runtime snapshots the result before callbacks and reports
  callback failures separately to `Options.OnEffectError`. A replay returns the
  original result without repeating callbacks. Persist an outbox in the
  transaction when delivery must survive cancellation or crashes.

## Idempotency and errors

Mutations require a key unique within the actor. A successful key, canonical
request fingerprint (method, payload, and metadata), and response are committed
in `_do_requests` inside the same SQLite transaction.

- **Retention & pruning:** By default (`Definition.IdempotencyWindow == 0`),
  keys are retained for the entire actor generation. Setting
  `Definition.IdempotencyWindow > 0` enables monotonic time-based pruning: each
  new-key mutation advances a cutoff watermark (`now - window`) in
  `_do_request_watermark` and deletes up to 16 expired rows from `_do_requests`
  and `_do_request_meta`.
- **Error mapping:** Reusing a key for a different request returns HTTP 409 /
  gRPC `AlreadyExists` (`actor.ErrConflict`). Retry an unknown outcome
  (`actor.ErrUnavailable`, HTTP 503) with the identical request and key.
  Admission overload returns HTTP 429 / gRPC `ResourceExhausted`
  (`actor.ErrOverloaded`); back off with jitter. `actor.ErrUnauthenticated`
  (401) and `actor.ErrForbidden` (403) are for
  [auth hooks](transports-and-auth.md#authorize-callers), not handlers. The
  [operation contract](operation-contract.md#retries) has the full retry table.

## Optional namespace & runtime features

- **Streams (`Definition.Streams`):** Opt into WebSocket/gRPC resumable event
  timelines via `Turn.EmitBroadcast`. See [resumable streams](streams.md).
- **Ephemeral actors (`Definition.Ephemeral`):** Keep state in memory only. See
  [ephemeral actors](#ephemeral-actors).
- **Alarms (`Definition.Alarm`):** Opt into one durable at-least-once alarm per
  actor via `Turn.SetAlarm` / `GetAlarm` / `DeleteAlarm`. See
  [operations](../operations/operations.md#one-alarm-per-durable-actor).
- **Opt-in write-behind (`Definition.WriteBehindWindow`):** When `> 0`, safe
  mutations (no schema/alarm change, stream events, `AfterCommit`, or
  `Method.RequireDurable`) reply provisionally with `provisional=true` in 0
  object-store RTTs and flush durably on deadline, byte cap, pressure, or
  `DrainErr`.
- **Read & cold-start tuning (`actor.Options`):**
  - `Durability.OpenFresh`: defer `_do_requests` creation to the first mutation so cold
    reads skip the baseline batch PUT (the claim CAS on `leader.json` still runs).
  - `Durability.LeaseBoundedReads` (or per-method `Method.LeaseBoundedRead`): let clean
    read-only groups validate against the local monotonic lease (`0` GETs)
    except for `RequireDurable` or alarm reads.
  - `Eviction.Policy`: `"adaptive"` (default, alias of `"cost_wtinylfu"`),
    `"static"` (fixed `Cache.IdleDBClose` / `Cache.IdleEvict` timers), or another
    dimension-routed policy (`"cost_s3fifo"`, `"s3fifo"`, `"wtinylfu"`,
    `"sieve"`, `"gdsf"`, `"hyperbolic"`). See
    [eviction policies comparison](../rfcs/eviction-policies-comparison.md).

### Ephemeral actors

For state you can afford to lose, such as presence, cursors or matchmaking, set
`Ephemeral` and keep the state in a Go value:

```go
actor.Definition{
	Ephemeral: true,
	IdleTTL:   5 * time.Minute,
	Streams:   &actor.StreamConfig{},
	NewState:  func(actor.Key) any { return map[string]string{} },
	Methods: map[string]actor.Method{
		"join": {Handle: func(_ context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
			members := t.State().(map[string]string)
			members[req.Metadata["user"]] = "online"
			return nil, t.EmitEphemeral("", "joined", req.Payload)
		}},
	},
}
```

Turns are still serialized, and one node owns an actor at a time. The differences
from a durable actor:

- **State is lost** on eviction, restart, crash or drain; the next call starts from
  `NewState`. `IdleTTL` sets how long an unused actor without streams is kept, but
  memory or actor-count pressure can evict it sooner.
- **Nothing is rolled back.** A handler error keeps the changes already made to
  `Turn.State`. A panic or `Turn.Abort` discards the actor.
- **Idempotency keys are optional and ignored.** A retry runs the handler again,
  including automatic retries by the Go client, so make mutations safe to repeat.
- **Storage** is used only to claim and release ownership in `leader.json`, never
  per turn. That small object stays in the bucket.
- **Hooks.** `OnActivate` runs before the first turn, for example to load a cache, and
  `OnDeactivate` after the last. Both may do I/O. `OnDeactivate` is best effort: a
  crash skips it, so do not rely on it to save state.
- `Turn.SQL` is nil and `Turn.EmitBroadcast` fails. Migrations, alarms,
  write-behind, idempotency windows, `RequireDurable` and `LeaseBoundedRead` are
  rejected at startup.

For expiring keys, such as one-time tokens or nonces, register
`actor.EphemeralKVDefinition(opts)`. It serves `get`, `set`, `set_if_absent`,
`get_and_delete` and `delete` over JSON, with limits on keys and bytes per actor.
Losing the actor loses its keys, so a used nonce can be accepted again after a
restart. Use a durable actor when that is not acceptable.

Choose the mode when you create a namespace. An actor with durable history is
refused (`actor.ErrUnavailable`, with an error in the log) if its namespace becomes
ephemeral. Every replica must use the same mode.

### Defaults: library and server

A `Config` built by hand uses the same storage format (v2 journal with inline
deltas) and eviction policy (`adaptive`) as one from `godo.ConfigFromEnv`. These
sizing and read-path defaults still differ:

| Setting | Library zero value | `ConfigFromEnv` |
| --- | --- | --- |
| `Cache.MaxActors` / `MaxOpenDBs` | 256 / same as `MaxActors` | 4096 / 1000 |
| `Admission.MaxRequests` / `MaxStreams` | 128 / 256 | 512 / 1024 |
| `Admission.ActivationTimeout` | 15 minutes | 6 hours |
| `GroupWindow` | 0 | 10 ms |
| `durable` uploads / restores | 16 / 4 | 64 / 32 |
| `Durability.OpenFresh`, `LeaseBoundedReads` | off | on |

For a production service, start from `ConfigFromEnv` and override fields.

## Reusable application lifecycle (root package `godo`)

Custom Go services can embed the server lifecycle directly via the
root `godo` package (`New`, `ConfigFromEnv`, `LocalConfig`, `LocalConfigFromEnv`,
`Register`, `RegisterAll`, `Start`, `Run`, `Invoke`, `HTTPHandler`,
`GRPCOptions`, `RegisterGRPC`, `Ready`, `Wait`, `Shutdown`) instead of calling
`actor.NewManager` and wiring listeners by hand:

```go
app, err := godo.New(godo.LocalConfig())
if err != nil {
    return err
}
if err := app.Register("orders", ordersDef); err != nil {
    return err
}
return app.Run(ctx)
```

- **No bundled demos:** A new `godo.App` starts with an empty registry (no
  `counter`, `chatroom`, `document`, or `agent` namespaces and no static assets).
- **Precedence & bind addresses:** Explicit struct fields override defaults;
  `ConfigFromEnv` loads and validates environment variables and defaults
  listeners to loopback (`127.0.0.1:8080`, `127.0.0.1:9090`). Pre-bound
  `ServerOptions.HTTPListener` / `GRPCListener` / `HealthListener` take
  precedence over `*Addr`. The app takes ownership on successful startup;
  a failed `Start` leaves supplied listeners open for reuse.
- **Cache directory ownership:** Caller-owned `Actor.Dir` is **never** cleared
  unless `ServerOptions.CleanOwnedCacheDir` is explicitly `true`.
- **Redaction & opt-in write-behind:** Formatting a `Config` redacts all storage
  credentials. Provisional write-behind acknowledgments stay off unless
  `WriteBehindWindows` is explicitly configured on a durable app.
- **Shutdown deadlines:** `Shutdown` cancels startup or stops the running app,
  forcing managed connections closed if graceful shutdown runs out of time.
  If a caller times out, cleanup continues and the app keeps its publisher open
  until admitted turns drain. Call `Shutdown` again with a fresh context to wait
  for the final result before exiting the process or reusing the cache directory
  or storage resources. This also applies when `Run` returns
  `context.DeadlineExceeded`.
- **Transports, authorization and observability:** Mount the app on your own
  HTTP or gRPC server, authorize callers before admission, and supply your own
  logger, metrics registry and tracer. See
  [transports and authorization](transports-and-auth.md).
- **Supervising an app started with `Start`:** `Wait(ctx)` reports a fatal
  listener error or lease loss, or returns when shutdown completes. Canceling
  `Wait` only cancels the wait; the caller still owns `Shutdown`. Use `Run` when
  the app should wait and shut down for you.
- **Multi-replica clustering (`Config.Cluster`):** Set `Cluster.Enabled = true`,
  `Cluster.AdvertiseAddr`, and `Cluster.PeerTLSDir` to run any custom registry
  across replicas while keeping peer discovery, mTLS transport, forwarding,
  distributed alarm/GC ownership, and graceful handoff internal to `godo`.
  - The runtime automatically advertises per-namespace migration versions and
    cumulative chain digests (`durable.RegistrySchemas`) in peer heartbeats
    alongside legacy `max_schema_version`. Absent namespaces and divergent
    migration histories are rejected on routing, forwarding, streaming, alarms,
    and handoff; append-only upgrades remain compatible at older committed
    schemas, and draining newer pods can hand off unmigrated actors back to
    older peers while keeping migrated actors pinned to capable owners.
  - Embedded library calls **never** call `os.Exit`. Standalone binaries that
    want immediate termination on lease loss or scheduling pauses configure
    `ServerOptions.OnLeaseLoss` (for example `os.Exit(1)` when not shutting
    down); embedded callers leave it `nil` and handle `durable.ErrFenced` from
    `Wait`/`Run`.

## Publisher and manager

`actor.NewManager` requires an explicit `actor.Publisher`. Its session fences
strong reads, atomically publishes a batch against the expected head, and
restores only committed history on activation. Use `durable.Open` as in
[this example](../../durable/example_test.go), watch `Publisher.Done()`, and
close the manager before the publisher. `actor.NewVolatile` provides an
in-memory alternative for local runs. In tests, use the
[`godotest` harness](testing.md#test-your-own-actors).

See the [architecture overview](../architecture.md),
[implicit state machines](../reference/state-machines.md), and
[configuration reference](../reference/configuration.md) for package
boundaries, lifecycles, and runtime tuning.
