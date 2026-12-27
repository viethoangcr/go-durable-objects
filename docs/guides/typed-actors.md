# Typed Actor Contracts & Multi-Language Clients

Each actor type in `godo` is a **namespace** registered on `godo.App` with its
own append-only SQLite migrations and named methods. While the core runtime
uses raw `[]byte` payloads (`actor.Definition`, `actor.Method`), application
code should expose a **typed contract layer** on top of `godo` so language
servers (`gopls`, `tsserver`, `pyright`) provide autocomplete and compile-time
checks, and developers or coding agents can add new actor types without needing
to understand `godo` internals.

## 1. Go: Single-Source-of-Truth Contracts (`actor/typed`)

Use the public `github.com/viethoangcr/go-durable-objects/actor/typed` package
to declare each actor type's methods once and reuse those specs on both the
server and Go callers.

### Recommended per-actor layout

For an application hosting multiple actor types (for example `inventory` and
`orders`), give each actor type its own package:

```text
actors/
  inventory/
    contract.go   # Namespace constant, request/response structs, Query/Mutation specs
    actor.go      # Append-only migrations, SQL handlers, Definition()
    actor_test.go # In-process tests using typed specs against actor.NewVolatile
  orders/
    contract.go
    actor.go
    actor_test.go
cmd/server/main.go # Registers all namespaces on godo.App before Start()
```

### Declare the contract (`contract.go`)

```go
package inventory

import "github.com/viethoangcr/go-durable-objects/actor/typed"

const Namespace = "inventory"

type QuantityChange struct {
	Quantity int64 `json:"quantity"`
}

type Stock struct {
	Available     int64 `json:"available"`
	ReservationID int64 `json:"reservation_id,omitempty"`
}

var (
	Restock = typed.Mutation[QuantityChange, Stock](Namespace, "restock")
	Reserve = typed.Mutation[QuantityChange, Stock](Namespace, "reserve", typed.WithRequireDurable())
	Get     = typed.Query[struct{}, Stock](Namespace, "get")
)
```

- `typed.Mutation[In, Out]` marks the method as state-changing (`ReadOnly: false`)
  and requires a non-empty `idempotencyKey` at every call site.
- `typed.Query[In, Out]` marks the method as read-only (`ReadOnly: true`) and
  omits `idempotencyKey`.
- Optional runtime flags are attached via functional options:
  `typed.WithRetryable()`, `typed.WithLeaseBoundedRead()`, and
  `typed.WithRequireDurable()`. `WithRetryable` controls retries by the cluster
  router only; it does not change `HTTPClient` retries.
- `Call` decodes only the payload and discards response metadata, including the
  `provisional` marker of [write-behind](operation-contract.md#provisional-results)
  namespaces. Declare methods whose result must survive a crash with
  `WithRequireDurable()`, or use the raw `Invoker.Invoke` to read the marker.

### Implement migrations and handlers (`actor.go`)

Handlers receive `(ctx, actor.SQL, In)` and return `(Out, error)`. They never
touch `actor.Request`, `[]byte`, JSON marshaling, leases, or storage:

```go
func Definition() actor.Definition {
	return actor.Definition{
		Migrations: migrations, // append-only SQLite scripts
		Methods: typed.Methods(
			Restock.Bind(restock),
			Reserve.Bind(reserve),
			Get.Bind(get),
		),
	}
}
```

Use `BindTurn` instead of `Bind` only when a handler needs `*actor.Turn`
features such as `Turn.EmitBroadcast`, `Turn.SetAlarm`, `Turn.AfterCommit`, or
`Turn.Abort`.

### Register multiple actor types (`cmd/server/main.go`)

```go
app, err := godo.New(cfg)
if err != nil {
	return err
}
if err := app.RegisterAll(actor.Registry{
	inventory.Namespace: inventory.Definition(),
	orders.Namespace:    orders.Definition(),
}); err != nil {
	return err
}
return app.Run(ctx)
```

In multi-replica clusters, `godo` automatically advertises each namespace's
migration version and cumulative migration-chain digest in peer heartbeats
(`durable.RegistrySchemas`), so each actor type evolves its schema independently.

### Call actors from Go (in-process or over HTTP)

`*godo.App`, `*actor.Manager`, and `*typed.HTTPClient` all satisfy
`typed.Invoker`, so callers use the exact same typed calls in unit tests,
in-process cross-actor calls, and remote HTTP services:

```go
client, err := typed.NewHTTPClient("http://127.0.0.1:8080")
if err != nil {
	return err
}

stock, err := inventory.Reserve.Call(ctx, client, "widget-1", "order-42", inventory.QuantityChange{Quantity: 3})
current, err := inventory.Get.Call(ctx, client, "widget-1", struct{}{})
```

`typed.HTTPClient` automatically URL-escapes path segments, attaches
`Idempotency-Key`, retries transient failures (`429`, `502`, `503`, `504`, and
network errors) with jittered exponential backoff using the identical key and
payload bytes, and maps HTTP error statuses back to `actor.ErrInvalid`,
`actor.ErrNotFound`, `actor.ErrConflict`, `actor.ErrOverloaded`, and
`actor.ErrUnavailable`. If an earlier attempt had an unknown outcome, a later
rejection is reported as `actor.ErrUnavailable`: keep the key and settle the
operation later. Set a deadline on `ctx` to bound the whole call, and
`ClientOptions.RequestTimeout` to bound each attempt.

See [`examples/inventory/`](../../examples/inventory/README.md) for a complete
runnable Go module using `actor/typed`.

---

## 2. Non-Go Clients (TypeScript, Python, etc.)

Any language can call `godo` over HTTP (`POST /v1/actors/{namespace}/{actor_id}/{method}`),
WebSocket (`GET /v1/actors/{namespace}/{actor_id}/ws`), or gRPC
([`proto/actor/v1/actor.proto`](../../proto/actor/v1/actor.proto)).

To give non-Go codebases the same LSP autocomplete and safe retry behavior, split
the client into two small layers:

1. **One minimal transport client per codebase** (~80 lines, zero dependencies)
   that implements `query`, `mutate`, `invokeBytes`, and `streamURL`, enforcing:
   - `Idempotency-Key` required on mutations. Keys with control characters or
     leading or trailing spaces fail as `400` before sending.
   - Exponential backoff + jitter retries on `429`, `502`, `503`, `504`, and
     network errors with the identical key and bytes.
   - A rejection after an attempt with an unknown outcome (network error, `502`,
     `503`, `504`) is reported as unavailable (`503`), never as "not applied".
   - An empty body when a method takes no input; `struct{}` methods reject `{}`.
   - Immediate failure on fatal rejections (`400`, `404`, `409`, `413`).
2. **One typed facade class per actor namespace** built on top of that transport:

```ts
export class InventoryActor {
  private readonly godo: GodoClient;
  private readonly id: string;

  constructor(godo: GodoClient, id: string) {
    this.godo = godo;
    this.id = id;
  }

  restock(req: { quantity: number }, idempotencyKey: string) {
    return this.godo.mutate<typeof req, Stock>("inventory", this.id, "restock", req, idempotencyKey);
  }

  reserve(req: { quantity: number }, idempotencyKey: string) {
    return this.godo.mutate<typeof req, Stock>("inventory", this.id, "reserve", req, idempotencyKey);
  }

  get() {
    return this.godo.query<Record<string, never>, Stock>("inventory", this.id, "get", undefined);
  }
}
```

See [`examples/chat-upstream/godo_client.ts`](../../examples/chat-upstream/godo_client.ts)
and [`examples/chat-upstream/chatroom.ts`](../../examples/chat-upstream/chatroom.ts)
for the reference TypeScript implementation.

---

## 3. Checklist for Developers & Code Agents

When adding a new actor type to an application built on `godo`:

1. **Create a dedicated package** (for example `actors/<name>/`) with
   `Namespace`, request/response structs, and `typed.Query` / `typed.Mutation`
   specs.
2. **Keep `Migrations` strictly append-only**: never edit or reorder a deployed
   migration script, and never create tables prefixed with `_do_`.
3. **Keep handlers pure SQL + CPU**: do not perform network or filesystem I/O
   inside a turn. Wrap domain validation errors with `actor.ErrInvalid` so
   callers receive HTTP `400` instead of `500`.
4. **Register the namespace before `app.Start()`** via `app.Register` or
   `app.RegisterAll`.
5. **Write in-process tests** using `actor.NewManager` + `actor.NewVolatile` and
   the typed specs (`Spec.Call(...)`) to verify replay, `actor.ErrConflict`,
   rollback on error, actor isolation, and migration upgrades.
6. **If non-Go services call this actor**, add a matching typed facade class
   wrapping the service's shared `GodoClient` transport.
