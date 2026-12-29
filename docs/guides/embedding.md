# Embedding godo

Start with the [inventory quick start](../../examples/inventory/README.md), a
complete service in its own Go module, or generate one with deployment files from the
[starter application](starter.md).

A namespace provides ordered SQL migrations, named handlers, and optional
stream, alarm, write-behind, and idempotency settings. Keep the registry
immutable after starting the manager.

## Turns, migrations, and side effects

Empty generations start at schema zero. An actor saves its pending migrations with
its next new mutation. Until then, every read runs them in a transaction that rolls
back, so handlers always see the current schema. Keep migrations deterministic and
cheap, and backfill large tables in later writes. A caller that gives up does not stop
a migration that its request started. Measured on one machine, per read:

| Pending migration | Added time |
| --- | --- |
| `ALTER TABLE ... ADD COLUMN`, any size | about 0.05 ms |
| `CREATE INDEX` on 1,000 rows | about 0.2 ms |
| `CREATE INDEX` on 100,000 rows | about 18 ms, blocking that actor |

See [schema design](schema-design.md) for schemas that need few migrations.

If a migration fails on an actor's data, that actor's reads and writes return
`actor.ErrMigration` and change nothing. See
[failing migrations](../operations/operations.md#failing-migrations).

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
  keys are retained for the entire actor generation. Each is stored with its
  response, so the database grows with every new keyed mutation, and at the
  [1 GiB limit](storage.md#current-bounds) writes that need more space fail.
  A [warning](../operations/operations.md#large-databases) starts at 10 MiB.
  Setting `Definition.IdempotencyWindow > 0` enables monotonic time-based pruning: each
  new-key mutation advances a cutoff watermark (`now - window`) in
  `_do_request_watermark` and deletes up to 16 expired rows from `_do_requests`
  and `_do_request_meta`. Keys stored while the window was 0 are never pruned, so
  set it before actors grow. To choose a window, see
  [limits of a key](operation-contract.md#retries).
- **Error mapping:** Reusing a key for a different request returns HTTP 409 /
  gRPC `AlreadyExists` (`actor.ErrConflict`). Retry an unknown outcome
  (`actor.ErrUnavailable`, HTTP 503) with the identical request and key.
  Admission overload returns HTTP 429 / gRPC `ResourceExhausted`
  (`actor.ErrOverloaded`); back off with jitter. A turn that runs out of space is
  rolled back and returns HTTP 507 / gRPC `FailedPrecondition`
  (`actor.ErrStorageFull`); do not retry it. `actor.ErrUnauthenticated`
  (401) and `actor.ErrForbidden` (403) are for
  [auth hooks](transports-and-auth.md#authorize-callers), not handlers. The
  [operation contract](operation-contract.md#retries) has the full retry table.

## Optional namespace & runtime features

- **Streams (`Definition.Streams`):** Opt into WebSocket/gRPC resumable event
  timelines via `Turn.EmitBroadcast`. `Turn.EmitEphemeral` and `Turn.Streams` cover
  events and state that need no storage. See
  [how to choose](streams.md#choose-how-to-send-state).
- **Alarms (`Definition.Alarm`):** Opt into one durable at-least-once alarm per
  actor via `Turn.SetAlarm` / `GetAlarm` / `DeleteAlarm`. See
  [operations](../operations/operations.md#one-alarm-per-durable-actor).
- **Opt-in write-behind (`Definition.WriteBehindWindow`):** When `> 0`, safe
  mutations (no schema/alarm change, stream events, `AfterCommit`, or
  `Method.RequireDurable`) reply provisionally with `provisional=true` in 0
  object-store RTTs and flush durably on deadline, byte cap, pressure, or
  `DrainErr`. See
  [saving provisional writes on demand](#save-provisional-writes-on-demand).
- **Read & cold-start tuning (`actor.Options`):**
  - `Durability.OpenFresh`: defer `_do_requests` creation to the first mutation so cold
    reads skip the baseline batch PUT (the claim CAS on `leader.json` still runs).
  - `Durability.LeaseBoundedReads` (or per-method `Method.LeaseBoundedRead`): let clean
    read-only groups validate against the local monotonic lease (`0` GETs)
    except for `RequireDurable` or alarm reads. A custom `Session` without
    `ValidateLocal(Head) error` gets a normal `Validate` call instead.
  - `Eviction.Policy`: `"adaptive"` (default, alias of `"cost_wtinylfu"`),
    `"static"` (fixed `Cache.IdleDBClose` / `Cache.IdleEvict` timers), or another
    dimension-routed policy (`"cost_s3fifo"`, `"s3fifo"`, `"wtinylfu"`,
    `"sieve"`, `"gdsf"`, `"hyperbolic"`). See
    [eviction policies comparison](../rfcs/eviction-policies-comparison.md).

### Save provisional writes on demand

With write-behind, a caller may want many fast writes and then one point where
everything is known to be saved, such as the end of a task. Add a read-only method
that sets `RequireDurable`. Its reply waits until every earlier write to that actor is
published:

```go
Methods: map[string]actor.Method{
	"step": {Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
		_, err := t.SQL.ExecContext(ctx, "INSERT INTO steps(body) VALUES(?)", req.Payload)
		return nil, err
	}},
	"flush": {ReadOnly: true, Retryable: true, RequireDurable: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		var n int
		err := t.SQL.QueryRowContext(ctx, "SELECT count(*) FROM steps").Scan(&n)
		return &actor.Response{Payload: fmt.Append(nil, n)}, err
	}},
}
```

**Check what `flush` returns.** A crash before it can lose provisional writes, and
`flush` then succeeds with fewer steps. If steps are missing, send them again with the
same idempotency keys, then call `flush` again. Steps that were saved are not applied
twice.

If the last write is the important one, set `RequireDurable` on that method instead. Its
reply also waits for the earlier writes, and it needs the same check.

### Defaults: library and server

A `Config` built by hand uses the same storage format (small deltas inline in the
manifest) and eviction policy (`adaptive`) as one from `godo.ConfigFromEnv`. These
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
`EnvHelp`, `Register`, `RegisterAll`, `Start`, `Run`, `Invoke`, `HTTPHandler`,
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
- **Settings help:** `EnvHelp` returns the variables that `ConfigFromEnv` reads, with
  defaults, ranges and tuning advice, to print from a flag of your own command.
- **Cache directory ownership:** Caller-owned `Actor.Dir` is **never** cleared
  unless `ServerOptions.CleanOwnedCacheDir` is explicitly `true`.
- **Redaction & opt-in write-behind:** Formatting a `Config` redacts all storage
  credentials. Provisional write-behind acknowledgments stay off unless
  `WriteBehindWindows` is explicitly configured on a durable app.
- **Azure login:** `durable.AzureBlobConfig.Token` connects your Microsoft identity
  login to storage. See [Running on Azure](azure.md).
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

If you call `durable.Open` yourself, call
`Publisher.CheckSchemas(ctx, durable.RegistrySchemas(registry))` before creating the
manager. It refuses [conflicting migrations](../reference/compatibility.md#sqlite-migrations);
without it, only version numbers are compared. `godo.App` does this for you.

`actor.NewManager` requires an explicit `actor.Publisher`. Its session fences
strong reads, atomically publishes a batch against the expected head, and
restores only committed history on activation. Use `durable.Open` as in
[this example](../../durable/example_test.go), watch `Publisher.Done()`, and
close the manager before the publisher. `actor.NewVolatile` provides an
in-memory alternative for local runs. In tests, use the
[`godotest` harness](testing.md#test-your-own-actors).

### Optional capabilities

A custom publisher or session needs only `Publisher` and `Session`. It adds
features by implementing these interfaces from the `actor` package, each one
completely:

| Interface | On | Without it |
| --- | --- | --- |
| `LeaseWatcher` | publisher | Ownership never expires. |
| `AlarmPublisher` | publisher | Alarm hint delivery fails as unavailable; hints use 16 shards. |
| `ImageCacher` | publisher | Disk is reserved for one copy of each database. |
| `OwnedSession` | session | No local epoch, and actors cannot schedule alarms. |
| `LocalValidator` | session | Lease-bounded reads call `Validate`. |
| `FinalPublisher` | session | Ownership is released by `Close`, after `Publish`. |
| `WritePreparer` | session | No write barrier or maintenance between writes. |

Check yours at compile time, for example
`var _ actor.LeaseWatcher = (*MyPublisher)(nil)`. A wrapper that embeds
`Publisher` or `Session` hides these methods unless it forwards them.

See the [architecture overview](../architecture.md),
[implicit state machines](../reference/state-machines.md), and
[configuration reference](../reference/configuration.md) for package
boundaries, lifecycles, and runtime tuning.
