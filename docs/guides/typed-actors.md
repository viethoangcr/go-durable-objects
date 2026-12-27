# Typed actors

The runtime treats payloads as raw bytes. The
[`actor/typed`](../../actor/typed) package adds compile-time JSON contracts on
top: declare each method once, then use the same spec for the Go handler and for
Go callers. Other languages wrap a [client helper](clients.md) in a small typed
facade.

The [inventory example](../../examples/inventory/README.md) is a complete service
that uses it.

## Declare and implement an actor

Give each actor type its own package:

```text
actors/inventory/
  contract.go    # namespace, request and response types, method specs
  actor.go       # migrations, handlers, Definition()
  actor_test.go  # tests that call the specs
```

`contract.go`:

```go
package inventory

import "github.com/viethoangcr/go-durable-objects/actor/typed"

const Namespace = "inventory"

type QuantityChange struct {
	Quantity int64 `json:"quantity"`
}

type Stock struct {
	Outcome       string `json:"outcome,omitempty"`
	Available     int64  `json:"available"`
	ReservationID int64  `json:"reservation_id,omitempty"`
}

var (
	Restock = typed.Mutation[QuantityChange, Stock](Namespace, "restock")
	Reserve = typed.Mutation[QuantityChange, Stock](Namespace, "reserve",
		typed.WithRequireDurable(), typed.WithMaxInputBytes(1024))
	Get = typed.Query[struct{}, Stock](Namespace, "get")
)
```

`actor.go`:

```go
func Definition() actor.Definition {
	return actor.Definition{
		Migrations: migrations,
		Methods: typed.Methods(
			Restock.Bind(restock),
			Reserve.BindTurn(reserve),
			Get.Bind(get),
		),
	}
}

func get(ctx context.Context, sql actor.SQL, _ struct{}) (Stock, error) {
	var s Stock
	err := sql.QueryRowContext(ctx, "SELECT available FROM stock").Scan(&s.Available)
	return s, err
}
```

- **`Mutation`** changes state and needs an idempotency key on every call.
  **`Query`** is read-only and takes none.
- **`Bind`** passes the handler `actor.SQL`. **`BindTurn`** passes the
  `*actor.Turn`, for events, alarms, `AfterCommit` or `Abort`.
- **`Methods`** panics at startup on an empty name, a duplicate or a nil handler.
- **Input:** a `struct{}` input needs an empty body, so even `{}` is refused. Any
  other type needs valid JSON, so an empty body is refused. Both fail with
  `actor.ErrInvalid`.

| Option | Effect |
| --- | --- |
| `WithRequireDurable` | The reply waits for durable storage, even with [write-behind](operation-contract.md#provisional-results). Use it when the caller acts on the result, such as a reservation |
| `WithMaxInputBytes` | Refuses a larger payload before decoding it |
| `WithRetryable` | Lets the cluster router retry after an ambiguous failure. It does not change client retries |
| `WithLeaseBoundedRead` | Lets clean reads skip a storage check while the local lease holds |

Register every actor type before the app starts:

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

## Call from Go

In process, pass the `*godo.App`, or an `*actor.Manager` or `*godotest.Harness`
in tests:

```go
stock, err := inventory.Get.Call(ctx, app, "acme:widget", struct{}{})
```

From another service, wrap the [Go client](clients.md):

```go
c, err := client.New(client.Config{BaseURL: "http://inventory:8080"})
if err != nil {
	return err
}
remote := typed.NewClientInvoker(c)

stock, err := inventory.Reserve.Call(ctx, remote, "acme:widget", "order-1",
	inventory.QuantityChange{Quantity: 3})
switch {
case errors.Is(err, client.ErrUnknownOutcome):
	return keepForLater("order-1") // it may have committed
case errors.Is(err, actor.ErrConflict):
	return errKeyReused
case err != nil:
	return err
}
```

- **Errors match both packages.** A 409 matches `actor.ErrConflict` and
  `client.ErrConflict`; `errors.As` finds the `*client.Error`. Kinds without an
  actor error, such as `client.ErrTooLarge`, match only the client one.
- **Unknown wins.** If any attempt may have committed, the error matches
  `client.ErrUnknownOutcome` and `actor.ErrUnavailable`, never
  `actor.ErrOverloaded` or another refusal. Call again with the same key and
  input. Check it first: a timeout also matches `context.DeadlineExceeded`.
- **`Call` drops response metadata**, including the `provisional` marker. Declare
  the method with `WithRequireDurable`, or use `Invoker.Invoke` and read
  `Metadata["provisional"]`.
- **Requests must keep their bytes.** `Call` encodes the input each time, so
  changing the input type can turn a pending retry into a conflict. To settle
  operations across a deploy, store the encoded `client.Operation` instead.
- **Request metadata** cannot travel over HTTP, so `ClientInvoker` refuses it.

Importing a contract that uses `actor/typed` also imports `actor`, which needs
CGO. A caller that must build without CGO uses `client` directly.

## Call from TypeScript

Write one facade per actor type over
[`client/ts/godo.ts`](../../client/ts/godo.ts). Do not write another transport:
the client already handles escaping, retries, deadlines and unknown outcomes.

```ts
import type { Client } from "./godo.ts";

const NAMESPACE = "inventory";

export interface Stock {
  outcome?: "reserved" | "out_of_stock";
  available: number;
  reservation_id?: number;
}

export class InventoryActor {
  readonly #client: Client;
  readonly #actorId: string;

  constructor(client: Client, actorId: string) {
    this.#client = client;
    this.#actorId = actorId;
  }

  async reserve(req: { quantity: number }, key: string, signal?: AbortSignal): Promise<Stock> {
    const { payload } = await this.#client.call(
      { namespace: NAMESPACE, actorId: this.#actorId, method: "reserve", key, payload: JSON.stringify(req) },
      { signal },
    );
    return JSON.parse(payload.toString()) as Stock;
  }

  async get(signal?: AbortSignal): Promise<Stock> {
    const { payload } = await this.#client.call(
      { namespace: NAMESPACE, actorId: this.#actorId, method: "get", readOnly: true }, // no input: omit the payload
      { signal },
    );
    return JSON.parse(payload.toString()) as Stock;
  }
}
```

This facade drops `provisional`, which is safe for `reserve` because it is
durable. Return it for other mutations in a write-behind namespace.

[`chatroom.ts`](../../examples/chat-upstream/chatroom.ts) is a working facade. See
[clients](clients.md) for errors, streams, cursors and authentication, and the
[operation contract](operation-contract.md) for publishing a contract to other
languages.

## Checklist for a new actor type

1. Create a package with the namespace, types and specs.
2. Keep `Migrations` append-only. Never edit or reorder a deployed script, and
   never create tables that start with `_do_`.
3. Use only SQL and CPU in handlers, with no network or file I/O.
4. Wrap malformed-input errors in `actor.ErrInvalid`, so callers get a 400 and
   not a 500. Return expected business rejections as results.
5. Register the namespace before `Start` or `Run`.
6. Test replay, conflicting keys, rollback, isolation and migrations through the
   specs. See [testing](testing.md#test-your-own-actors).
7. Add a facade for each language that calls the actor.
