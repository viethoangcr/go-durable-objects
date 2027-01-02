# Embedding `godo`

Embed `godo` in a Go service when you want your own actor types, HTTP/gRPC
endpoints, authentication, or business logic in one binary. For complete runnable
code, see the [starter application](starter.md) or the
[inventory quick start](../../examples/inventory/README.md).

## Mental model

You define one or more **namespaces** (actor types such as `"orders"` or
`"chatroom"`). Each namespace declares:

- **Migrations:** Ordered, append-only SQLite statements that build the actor's
  local schema.
- **Methods:** Named Go handlers. Requests to the same `(namespace, actor_id)`
  execute one at a time inside a SQLite transaction (**turn**).
- **Optional features:** Idempotency pruning, resumable streams, durable alarms,
  and opt-in write-behind.

Keep your `actor.Registry` immutable once the server starts.

## Quick start (`godo.App`)

The root `godo` package manages storage probes, actor lifecycle, optional
HTTP/gRPC/health servers, clustering, and graceful shutdown:

```go
ordersDef := actor.Definition{
	Migrations: []string{
		`CREATE TABLE items(id TEXT PRIMARY KEY, qty INTEGER NOT NULL)`,
	},
	Methods: map[string]actor.Method{
		"restock": {
			Retryable: true, // cluster router may retry ErrUnavailable across peers
			Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
				_, err := t.SQL.ExecContext(ctx,
					`INSERT INTO items(id, qty) VALUES('sku', 1)
					 ON CONFLICT(id) DO UPDATE SET qty = qty + 1`)
				return &actor.Response{Payload: []byte("ok")}, err
			},
		},
		"get": {
			ReadOnly:  true,
			Retryable: true,
			Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var qty int
				_ = t.SQL.QueryRowContext(ctx, `SELECT qty FROM items WHERE id = 'sku'`).Scan(&qty)
				return &actor.Response{Payload: fmt.Append(nil, qty)}, nil
			},
		},
	},
}

app, err := godo.New(godo.LocalConfig()) // or godo.ConfigFromEnv() for durable storage
if err != nil {
	return err
}
if err := app.Register("orders", ordersDef); err != nil {
	return err
}
return app.Run(ctx)
```

- Set **`Method.ReadOnly: true`** on read methods so they skip idempotency keys
  and can use fast lease-bounded local reads.
- Set **`Method.Retryable: true`** when the cluster router may retry an
  ambiguous peer error (`actor.ErrUnavailable`) across replicas (safe for
  read-only methods and keyed mutations).

## Lay out an actor package

The quick start keeps everything in one place. In an application, give each actor
its own package, with its schema in SQL files:

```text
internal/actors/
  cart/
    migrations/
      001_init.sql
      002_coupons.sql
    actor.go       # Namespace, Definition and handlers
    actor_test.go  # godotest
```

```go
package cart

const Namespace = "cart"

var (
	//go:embed migrations/001_init.sql
	migration001 string
	//go:embed migrations/002_coupons.sql
	migration002 string
)

// migrations is append-only.
var migrations = []string{migration001, migration002}

func Definition() actor.Definition {
	return actor.Definition{
		Migrations: migrations,
		Methods:    map[string]actor.Method{"add": {Handle: add}},
	}
}
```

- **Import `_ "embed"`** in the file with the `//go:embed` lines.
- **List each file.** A missing one fails the build, and the order never depends on
  file names. A file you forget to list never runs, so
  [test each migration](schema-design.md#write-safe-migrations).
- **Pin line endings** with `*.sql text eol=lf` in `.gitattributes`.
- **Split `actor.go` when it grows,** by feature, in the same package. Tests call
  `Definition()`, so they do not change.
- **Existing apps:** you can keep deployed migrations inline and add new ones as
  files. To move one, see [long histories](schema-design.md#long-histories).

The [starter](../../examples/starter/template/internal/actors/counter/actor.go) and
[inventory](../../examples/inventory/internal/actors/inventory/actor.go) use this layout.

## Turns, migrations, and side effects

Empty actor generations start at schema version `0`. Pending migrations are
saved on the actor's next new mutation; until then, every read runs pending
migrations inside a rolled-back transaction so handlers always see the latest
schema. Keep migrations deterministic and fast, and backfill large tables in
normal writes (a canceled caller does not stop a running migration). Measured on
one machine, per read:

| Pending migration | Added time |
| --- | --- |
| `ALTER TABLE ... ADD COLUMN`, any size | ~0.05 ms |
| `CREATE INDEX` on 1,000 rows | ~0.2 ms |
| `CREATE INDEX` on 100,000 rows | ~18 ms (blocks that actor) |

See [schema design](schema-design.md) for designing schemas with few migrations.
If a migration fails on an actor's data, reads and writes return
`actor.ErrMigration` (HTTP 500) and change nothing; see
[failing migrations](../operations/operations.md#failing-migrations).

**Handler rules:**

- **No external I/O inside turns:** Use `turn.SQL` only for local SQLite and CPU
  work.
- **Runtime-owned transactions & `_do_*` tables:** A returned error rolls back
  the turn; a panic or `turn.Abort()` rolls back and evicts the actor
  incarnation. Callers see only a fixed message, so the runtime
  [logs the cause](../operations/operations.md#application-failures).
- **Side effects (`turn.AfterCommit`):** Runs best-effort I/O on the caller
  goroutine *after* the turn is published (failures go to
  `Options.OnEffectError`, or to the log without it; idempotent replays do not re-run callbacks). For
  crash-safe delivery, persist an outbox row inside SQLite instead.

## Idempotency and errors

Every write must carry an `Idempotency-Key` scoped to one actor generation.
Reusing the key with the same request replays the stored response. Reusing it
with different bytes returns a conflict. `godo` stores the key, a SHA-256
fingerprint of the full request (`namespace`, `actor_id`, `method`, `payload`,
`idempotency_key`, `metadata`), and the response in `_do_requests` inside the
same SQLite transaction.

- **Pruning (`Definition.IdempotencyWindow`):** Keys are kept for at least 24 hours
  by default. See [how long to keep keys](#how-long-to-keep-keys).
- **Error mapping:**
  - `actor.ErrConflict` returns HTTP 409 (gRPC `AlreadyExists`) when a key is reused with different request bytes.
  - `actor.ErrUnavailable` returns HTTP 503 (gRPC `Aborted`) for an unknown outcome; retry with the same request and key.
  - `actor.ErrOverloaded` returns HTTP 429 (gRPC `ResourceExhausted`) at an admission limit; back off with jitter.
  - `actor.ErrStorageFull` returns HTTP 507 (gRPC `FailedPrecondition`) when a turn runs out of space and rolls back; do not retry.
  - `actor.ErrUnauthenticated` (401) and `actor.ErrForbidden` (403) are for [auth hooks](transports-and-auth.md#authorize-callers), not handlers. A handler that returns them fails with HTTP 500 (gRPC `Internal`).
  - Full table: [operation contract](operation-contract.md#retries).

### How long to keep keys

`Definition.IdempotencyWindow` sets this for each actor type:

| Value | Keys are kept | Use it when |
| --- | --- | --- |
| `0` (default) | At least 24 hours | Callers retry within minutes or hours, which is most services |
| Longer, such as `7 * 24 * time.Hour` | At least that long | Retries can come days later |
| Negative (`-1`) | Until the actor is deleted | The actor gets few writes, or you cannot limit how late a retry comes |

**A retry after the window can apply the write again, without an error.** Choose a
window longer than the latest possible retry. These often need more than a day:

- **Offline clients:** a phone or device that queues writes and reconnects days later.
- **Queues and webhooks:** messages that someone replays after a weekend, or senders
  that keep retrying for days.
- **Long outages:** a job or outbox that retries until the other side is back.

```go
actor.Definition{
	IdempotencyWindow: 7 * 24 * time.Hour,
	// Methods, Migrations, ...
}
```

**For payments, orders and anything else that must never happen twice, do not rely on the
key alone.** Store the business ID in the actor's own table, in the same turn as the
change. This stops a duplicate however late it comes, even with a new key:

```go
// Migration: CREATE TABLE payments(id TEXT PRIMARY KEY, amount INTEGER NOT NULL)
res, err := turn.SQL.ExecContext(ctx,
	"INSERT INTO payments(id, amount) VALUES(?, ?) ON CONFLICT(id) DO NOTHING", p.ID, p.Amount)
if err != nil {
	return nil, err
}
if n, err := res.RowsAffected(); err != nil {
	return nil, err
} else if n == 0 {
	return alreadyPaid(ctx, turn, p) // compare the amount, then return the first result
}
// First time: change the balance here.
```

Keep these rows as long as a duplicate could arrive. They go away with the actor, like
its keys.

**What to expect:**

- Each new keyed write deletes up to 16 expired keys. An actor without writes keeps its
  keys, so an old retry may still get the stored reply. Do not depend on that.
- Keys stored while the window was negative have no date and are never deleted. The same
  is true for keys from before `v0.1.0`, unless a window was set.
- A window makes each save larger, because it also stores the date of each key and deletes
  old ones. Larger saves need more `PUT` requests. In a local test with 400-byte writes, one
  at a time, a save took 1.2 `PUT`s without a window, 1.5 with one, and 1.9 while old keys
  were being deleted.
- Keeping keys forever makes saves cheaper, but the actor grows with every write, towards
  the [1 GiB limit](storage.md#current-bounds).

## Optional features

- **Streams (`Definition.Streams`):** Opt into resumable WebSocket/gRPC event
  streams (`Turn.EmitBroadcast`), ephemeral broadcasts (`Turn.EmitEphemeral`),
  and connection attachments (`Turn.Streams`). See
  [how to choose](streams.md#choose-how-to-send-state).
- **Alarms (`Definition.Alarm`):** One durable, at-least-once timer per actor
  (`Turn.SetAlarm` / `Alarm` / `DeleteAlarm`). See [Alarms](alarms.md).
- **Write-behind (provisional replies):** Opt in to 0-RTT provisional replies
  (`provisional=true`) for safe mutations (no schema or alarm change, durable
  stream events, `AfterCommit`, or `Method.RequireDurable`) that flush durably
  on a window, byte cap, pressure, or drain.
  > **Important for `godo.App`:** Configure write-behind via
  > `godo.Config.WriteBehindWindows` (or `WRITE_BEHIND_WINDOWS`). `app.Register`
  > **rejects** definitions that set `Definition.WriteBehindWindow != 0`
  > directly (`Definition.WriteBehindWindow` is only for direct
  > `actor.NewManager` callers).
- **Read & eviction options (`actor.Options`):**
  - `Durability.DisableLeaseBoundedReads`: By default, clean reads are validated
    against the local monotonic lease (`0` GETs), except `RequireDurable` and
    alarm reads. Set this to validate every read against object storage.
  - `GroupWindow`: `0` means the default of `10ms`; a negative value disables
    group commit.
  - `Eviction.Policy`: `"adaptive"` (default) or `"static"`. See
    [eviction](tuning.md#3-eviction-eviction_policy).

### Save provisional writes on demand

With write-behind enabled, add a read-only (or final write) method with
`RequireDurable: true` to wait until all earlier provisional writes to that
actor are durably published:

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

**Always check `flush`'s return value:** an abrupt crash before `flush` can lose
unflushed provisional writes, causing `flush` to succeed with fewer steps.
Resend missing steps with their original idempotency keys and call `flush`
again.

### Defaults: library and server

Zero-value `actor.Options` and `durable.Config` mean the same as the server's
defaults, listed in [configuration](../reference/configuration.md). Only these
differ:

| Setting | Library zero value | `godo.LocalConfig()` | `godo.ConfigFromEnv()` |
| --- | --- | --- | --- |
| `Server.HTTPAddr` / `GRPCAddr` | `""` (disabled) | `127.0.0.1:8080` / `127.0.0.1:9090` | `127.0.0.1:8080` / `127.0.0.1:9090` |
| `GroupWindow` | `10ms` | `2ms` | `10ms` |

The limits suit a server. A small process that embeds `godo` may want a lower
`Cache.MaxActors` and `Cache.MaxOpenDBs`: each open writer uses about 5.4 file
descriptors.

For production services, start from `godo.ConfigFromEnv()` and override fields
in Go.

## Reusable application lifecycle (root package `godo`)

`godo.App` exposes `New`, `ConfigFromEnv`, `LocalConfig`, `LocalConfigFromEnv`,
`EnvHelp`, `Register`, `RegisterAll`, `Start`, `Run`, `Invoke`, `HTTPHandler`,
`GRPCOptions`, `RegisterGRPC`, `Ready`, `Wait`, `Shutdown`, `HTTPAddr`,
`GRPCAddr`, `HealthAddr`, `Peer`, and `PeerAddr`.

### Configuration & listeners

- **No bundled demos:** `godo.New` starts with an empty registry.
- **Precedence:** Explicit struct fields override defaults; pre-bound
  `ServerOptions.{HTTP,GRPC,Health}Listener` take precedence over `*Addr` (owned
  by the app on successful `Start`; left open on failed `Start`).
- **Built-in help & safety:** `godo.EnvHelp()` returns the env var catalog for
  your own CLI flags. Formatting a `Config` redacts all storage credentials.
  Caller-owned `Actor.Dir` is never cleared unless
  `ServerOptions.CleanOwnedCacheDir` is `true`. Set both in services, with a
  directory that only this process uses: after a crash, the old `actor-*`
  directories stay, outside the disk budget. With an empty `Actor.Dir` they are in
  the system temp directory, which `godo` never cleans.
- **Custom servers, auth & Azure:** Mount on your own HTTP/gRPC servers with
  auth hooks and observability via
  [transports and authorization](transports-and-auth.md). For Entra ID auth on
  Azure, set `durable.AzureBlobConfig.Token` ([Running on Azure](azure.md)).

### Lifecycle & shutdown

- **`Run` vs `Start` + `Wait`:** `Run(ctx)` starts, waits, and shuts down on
  context cancellation or fatal error. If you call `Start(ctx)` yourself, watch
  `Wait(ctx)` for fatal listener errors or `durable.ErrFenced` (canceling `Wait`
  only stops waiting; you still own `Shutdown`).
- **Draining safely:** `Shutdown(ctx)` cancels startup or stops serving and
  forces managed connections closed if the deadline expires, while keeping the
  publisher open until admitted turns finish draining. If `Run` or `Shutdown`
  returns `context.DeadlineExceeded`, call `Shutdown(context.Background())`
  before exiting or reusing the cache directory.

### Multi-replica clustering (`Config.Cluster`)

Set `Cluster.Enabled = true`, `Cluster.AdvertiseAddr`, and `Cluster.PeerTLSDir`
to run any custom registry across replicas. `godo` handles peer discovery, mTLS
forwarding, distributed alarms/GC, and graceful handoff internally:

- Peer heartbeats automatically advertise per-namespace migration versions and
  chain digests (`durable.RegistrySchemas`). Append-only upgrades remain
  compatible across rolling updates; divergent migrations or missing namespaces
  are rejected.
- Library calls never call `os.Exit`. Standalone binaries that want immediate
  exit on lease loss configure `ServerOptions.OnLeaseLoss`; embedded callers
  leave it `nil` and handle `durable.ErrFenced` from `Wait`/`Run`.

## Advanced: direct `actor.Manager` & custom `Publisher`

Most services should use `godo.App`. If you wire `durable.Open` and
`actor.NewManager` directly (see [`durable/example_test.go`](../../durable/example_test.go)):

1. Call `Publisher.CheckSchemas(ctx, durable.RegistrySchemas(registry))` before
   creating the manager so conflicting migrations fail with
   `durable.ErrSchemaConflict` at startup.
2. Watch `Publisher.Done()`, and close the manager before closing the publisher.
3. For local runs without storage, use `actor.NewVolatile`; for unit tests, use
   [`godotest`](testing.md#test-your-own-actors).

### Optional capabilities

A custom `actor.Publisher` or `actor.Session` adds optional runtime behaviors by
implementing these `actor` interfaces completely (verify with compile-time
checks like `var _ actor.LeaseWatcher = (*MyPublisher)(nil)`; embedding hides
methods unless forwarded):

| Interface | On | Without it |
| --- | --- | --- |
| `LeaseWatcher` | publisher | Ownership never expires. |
| `AlarmPublisher` | publisher | Alarm hints fail as unavailable. |
| `ImageCacher` | publisher | Disk reserves space for one copy of each DB. |
| `OwnedSession` | session | No local epoch; actors cannot schedule alarms. |
| `LocalValidator` | session | Lease-bounded reads fall back to `Validate`. |
| `FinalPublisher` | session | Ownership is released by `Close` after `Publish`. |
| `WritePreparer` | session | No write barrier or maintenance between writes. |
