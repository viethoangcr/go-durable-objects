# State: business logic outside Go

Actors are defined in Go. This example keeps that part small and generic, so an
application in any language can own its rules and data:

| | Go service | Your application |
| --- | --- | --- |
| Owns | One JSON document per actor, revisions, events | What the JSON means, rules, authentication |
| Changes | Rarely | Whenever you like; a new field needs no migration |

| File | |
| --- | --- |
| [`actor.go`](internal/actors/state/actor.go) | The `get` and `commit` methods |
| [`main.go`](main.go) | The private server |
| [`state.ts`](state.ts) | Read, retry and conflict handling. Copy it, or port it to your language |
| [`cart.ts`](cart.ts) | Sample business logic: a cart that holds at most 10 items |
| [`cart.test.ts`](cart.test.ts) | Concurrent writers, lost replies and refused requests against the real service |

It is a sample to copy, not a supported package or image.

## Run it

Requires Go 1.27 or newer, a C compiler and Node 24.2 or newer. From the
repository root:

```sh
CGO_ENABLED=1 go run ./examples/state -local
```

In a second terminal, pass a cart, an operation ID, a product and a quantity:

```sh
node examples/state/cart.ts cart-1 op-1 apple 2
# {"lines":{"op-1":{"sku":"apple","quantity":2}}}
```

Run it again: `op-1` is already in the cart, so nothing is added. `-local` loses all
state on exit. For durable state, drop the flag and set
[object storage](../../docs/guides/storage.md).

Run the tests against the real service (needs Go and a C compiler):

```sh
node --test examples/state/cart.test.ts
```

## How a change works

1. `get` returns `{"revision":7,"state":{…}}`. A new actor has revision 0 and state `null`.
2. Your code applies its rule to the state.
3. `commit` sends `{"revision":7,"state":{…},"event":{…}}` with the operation ID as its
   `Idempotency-Key`. The optional `event` goes to
   [streams](../../docs/guides/streams.md) as `state.changed`, in the same transaction.

| Reply to `commit` | Meaning | Next step |
| --- | --- | --- |
| 200 | Saved | Done |
| 400 | Another writer was first, or the request is invalid. Nothing was saved | Read again. If the revision moved, apply the rule again and commit under the **same** key. If not, the request is invalid: stop |
| 409 | An earlier attempt of this operation was saved | Done; read the state |
| None, 408, 429, 502, 503, 504 | Unknown, or not now | Send the **same bytes** and key again. When time runs out, report that the change [may exist](../../docs/guides/operation-contract.md#retries) |
| 401, 403, 404, 413, 500, 507 | This attempt was refused | Stop. If an earlier attempt was unknown, report that the change may exist |
| Anything else | Unknown | Stop, and report that the change may exist |

A stale commit is rolled back on purpose, unlike the
[committed results](../../docs/guides/operation-contract.md#domain-rejections) of a
handler that knows its rules. It stores nothing, and it leaves the key unused, so one
key covers the whole operation and applies it at most once, even after your process
restarts.

## Limits

- **Few writers per actor.** Each change takes two calls, and writers that collide start
  again. For a busy counter or a list that only grows, add a Go method that changes the
  data inside the actor, as in [inventory](../inventory/README.md).
- **Small states.** Each change sends and saves the whole document. Keep it well under
  4 MiB: the request and the database changes it makes share 8 MiB, and a larger one gets
  429 on every attempt. An event must fit in 16 KiB.
- **No queries.** Your code filters after reading. Data that needs an index needs its own
  tables, and so its own actor.
- **Your code owns old data.** Give missing fields a default and keep fields you do not
  know, as in [rules for JSON fields](../../docs/guides/schema-design.md#rules-for-json-fields).
- **Rules can run again** after their own change was saved. One that can refuse must look
  for that change first, as `cart.ts` does.
- **Events are kept** for the life of the actor, so leave out `event` if nobody follows
  the actor. Keys are kept for [at least 24 hours](../../docs/guides/embedding.md#how-long-to-keep-keys),
  and a later retry can run again.
- **No authentication.** Keep the service private and check the caller and actor ID in
  your application, as in the [Node upstream](../inventory-upstream/README.md).

To deploy it, put this actor in a copy of the
[starter application](../../docs/guides/starter.md).
