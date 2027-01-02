# Operation contract for upstream callers

A typical `godo` deployment keeps the stateful actor service private and places
a stateless **upstream** (an API gateway or BFF in any language) in front of it
to handle user authentication, validation, and public routes. This guide shows
how to define a language-agnostic contract so upstream callers never need to
read Go code, using the [inventory service](../../examples/inventory/README.md)
as a worked example:

| File | Contents |
| --- | --- |
| [`contract.json`](../../examples/inventory/contract/contract.json) | Operations, event, schemas, limits and compatibility rules |
| [`fixtures.json`](../../examples/inventory/contract/fixtures.json) | Exact requests, responses and stream frames |
| [`contract_test.go`](../../examples/inventory/internal/actors/inventory/contract_test.go) | Runs the fixtures over HTTP and gRPC |
| [`contract.test.mjs`](../../examples/inventory/contract/contract.test.mjs) | Runs the same fixtures from Node over HTTP and WebSocket |

The [inventory upstream](../../examples/inventory-upstream/README.md) is a complete
caller in Node. The [Go client](clients.md) implements the retry and cursor rules
below. For other languages, see
[write your own client](clients.md#write-your-own-client).

Copy the format for your own service. It is a plain file, not a registry or a
discovery service.

## Three separate versions

| Layer | Owner | Versioned by |
| --- | --- | --- |
| Application contract: methods, payloads, events | Your service | `version` in `contract.json` |
| Runtime protocol: paths, headers, frames, status codes | `godo` | [`actor.v1`](../../proto/actor/v1/actor.proto) and the [module version](../reference/compatibility.md) |
| SQLite schema | Your service, private | The `Migrations` list; never exposed to callers |

A migration does not change the contract, and a contract change may need no
migration. The runtime never reads the contract file and treats every payload
and result as opaque bytes. JSON is this example's choice; protobuf or raw
binary work the same way.

## The inventory contract

| Name | Method | Access | Key | Result |
| --- | --- | --- | --- | --- |
| `inventory.reserve` | `reserve` | write | required | `outcome`, `available`, `reservation_id` when reserved |
| `inventory.get` | `get` | read | unused | `available` |
| `stock.changed` (optional event) | tag `stock` | none | none | `available`, `reservation_id` for a reservation |

- **Actor ID:** `{tenant}:{item}`, one actor per item. Each part matches
  `partPattern`, so the separator is unambiguous. Build it in the upstream from
  the authenticated tenant and a validated item, never from a caller's string.
- **Path encoding:** percent-encode the ID as one segment (`encodeURIComponent`,
  or the [Go client's escaping](clients.md#plan-capacity), which encodes every
  character except letters, digits and `-_.~`). gRPC takes the raw ID. The runtime
  also accepts IDs with slashes, spaces and Unicode, but some proxies rewrite
  `%2F`, and URL libraries collapse `.` and `..`; avoid those.
- **Sizes:** `reserve` accepts 1 KiB. The runtime limits are 8 MiB per unary
  message including its envelope, and 16 KiB per stream payload.
- **`restock`** is an operator method. It is not in the contract, so an upstream
  must not route to it.

### Domain rejections

| Pattern | Handler returns | Caller sees | Retry with the same key |
| --- | --- | --- | --- |
| Committed result | `(*Response, nil)` | 200 / `OK` with an `outcome` | Replays the stored outcome |
| Rolled-back error | `error` | 400 for `actor.ErrInvalid`, 500 for any unclassified error | Runs the handler again |

Use a committed result for every outcome the business expects. `out_of_stock` is
one: it changes no stock and emits no event, and the key keeps that answer even
after a restock. A new attempt is a new operation with a new key.

Use an error only for a malformed request. Its text is replaced by a generic
message, so callers cannot tell two rolled-back reasons apart, and a 500 looks
like a server fault. A rolled-back error also leaves the key unrecorded in
`_do_requests` and ends a stream `invoke` (`1008` / `InvalidArgument` for
`ErrInvalid`, `1012` / `Unavailable` for unclassified errors), whereas a
committed `outcome` returns a normal `result` frame without closing the stream.

## Calling it

Each example starts with a new item holding 10 units (seeded via `restock`,
which emits `stock.changed` event `#1`).

### HTTP

```sh
curl -i -X POST http://127.0.0.1:8080/v1/actors/inventory/acme%3Awidget/reserve \
  -H 'Idempotency-Key: order-1' -H 'X-Request-Timeout-Ms: 5000' \
  --data-binary '{"quantity":3}'
```

```text
HTTP/1.1 200 OK
Content-Type: application/octet-stream

{"outcome":"reserved","available":7,"reservation_id":1}
```

Reads are also `POST`; they need no key. The response type is always
`application/octet-stream`: decode it using the contract. Errors are short plain
text; act on the status, not the text.

### gRPC

Call `actor.v1.ActorService/Invoke` with a deadline:

```sh
grpcurl -plaintext -max-time 5 -import-path proto -proto actor/v1/actor.proto \
  -d '{"namespace":"inventory","actor_id":"acme:widget","method":"reserve","idempotency_key":"order-1","payload":"eyJxdWFudGl0eSI6M30="}' \
  127.0.0.1:9090 actor.v1.ActorService/Invoke
```

The JSON form shows `payload` as base64; generated clients pass bytes. The
bundled inventory command sets `cfg.Server.GRPCAddr = ""` to serve HTTP only;
change that line to enable gRPC.

### WebSocket

Connect to `/v1/actors/inventory/acme%3Awidget/ws` and send each line as one text
frame. `payload` is base64 and 64-bit integers are decimal strings:

```jsonl
{"type":"subscribe","tag":"stock","afterSeq":"0"}
{"type":"invoke","method":"reserve","idempotencyKey":"order-1","payload":"eyJxdWFudGl0eSI6M30="}
```

```jsonl
{"type":"subscribed","tag":"stock","headSeq":"1"}
{"type":"stock.changed","tag":"stock","seq":"1","payload":"eyJhdmFpbGFibGUiOjEwfQ=="}
{"type":"stock.changed","tag":"stock","seq":"2","payload":"eyJhdmFpbGFibGUiOjcsInJlc2VydmF0aW9uX2lkIjoxfQ=="}
{"type":"result","idempotencyKey":"order-1","payload":"eyJvdXRjb21lIjoicmVzZXJ2ZWQiLCJhdmFpbGFibGUiOjcsInJlc2VydmF0aW9uX2lkIjoxfQ=="}
```

gRPC `Stream` carries the same frames; put `namespace` and `actor_id` in the
first one. Protobuf JSON omits zero-valued fields, so a fresh actor with no
events omits `headSeq` on `subscribed` (treat a missing `headSeq` as `0`). Do
not rely on the order of results relative to events. See
[resumable streams](streams.md) for every frame type.

### What each transport carries

| | HTTP | gRPC `Invoke` | WebSocket / gRPC `Stream` |
| --- | --- | --- | --- |
| Namespace, actor ID | Path | Request fields | URL / first frame |
| Idempotency key | `Idempotency-Key` | `idempotency_key` | Frame `idempotencyKey` |
| Application request metadata (fingerprinted) | No | `metadata` field | No |
| Application response metadata | No | `metadata` field | No |
| Provisional marker | `X-Actor-Provisional: true` | Response `metadata["provisional"] == "true"` | Not carried *(stream invokes always wait for durability)* |
| Deadline | `X-Request-Timeout-Ms` | gRPC deadline | No per-operation field |
| Trace context | Request headers | gRPC call metadata | gRPC: call metadata when the stream opens. WebSocket: upgrade request headers |
| Overload marker | `X-Actor-Overloaded: true` with 429 | Trailer `overloaded: true` | Close 1013 / `ResourceExhausted` |

A WebSocket's trace context is read once, when the connection opens; frames never
carry it.

Put anything the handler needs in the payload so it works on every transport.

By itself the runtime derives no identity from headers, tags or attachments. When
a service sets [auth hooks or middleware](transports-and-auth.md#authorize-callers),
identity comes from the credentials they verify. Tags and attachments are never
identity, and handlers must not rely on `IdentityFromContext`.

### Deadlines

- `X-Request-Timeout-Ms` is a positive 32-bit unsigned integer
  (`1..4294967295`); zero, overflow, or malformed non-empty values get 400,
  while an empty value is ignored. Send the time left in your budget, and set a
  slightly longer client-side timeout. A `godo.App` closes HTTP responses after
  35 seconds by default.
- A stream operation has no deadline of its own. Keep a local timer and, when it
  fires, retry the same operation as a unary call.
- A deadline or cancellation stops the waiting, not necessarily the commit.
  Treat the outcome as unknown.

### Provisional results

A namespace with write-behind enabled can answer before the change is durable.
A crash can still lose a result marked provisional. Never confirm a
reservation, charge or shipment from one.

`inventory.reserve` sets `RequireDurable`, shown as `durableReply` in the
contract, so its replies are never provisional. An upstream should still treat a
marked `reserve` reply as unconfirmed and raise an alert: the service is
misconfigured. Streams cannot show the marker, so stream `invoke` calls always
wait for durable publication (flushing any earlier provisional writes first). A
provisional unary `get` may show stock that a crash rolls back; use it for
display only.

To confirm earlier provisional writes, call a durable method and check its result. See
[saving provisional writes on demand](embedding.md#save-provisional-writes-on-demand).

## Retries

Create the operation once: choose the key, serialize the payload, and store both
before the first attempt if the operation must survive an upstream restart.
Every retry sends the same bytes.

| Result | HTTP | gRPC | State | Action |
| --- | --- | --- | --- | --- |
| Success | 200 | `OK` | Committed; durable unless provisional | Stop |
| Domain rejection | 200 | `OK` | Committed | Stop; report `outcome` |
| Invalid request or missing key | 400 | `InvalidArgument` | Not applied | Stop; fix the caller |
| Unauthenticated caller | 401 | `Unauthenticated` | Not applied | Stop; refresh or fix credentials before retrying with the same key and bytes |
| Forbidden caller | 403 | `PermissionDenied` | Not applied | Stop; fix permissions or policy |
| Unknown namespace or method | 404 | `NotFound` | Not applied | Stop; check the rollout |
| Key used for another request | 409 | `AlreadyExists` | The first request stands | Stop; never pick a new key to get past it |
| Too large | 413 | `ResourceExhausted` without the `overloaded` trailer | HTTP: not applied. gRPC: unknown if the response was too large | Stop; fix the size or limit |
| Overload or rate limit | 429 | `ResourceExhausted` with the trailer | Not applied | Retry with backoff |
| Handler failure | 500 | `Internal` | Rolled back | Stop and alert; often deterministic. The [log](../operations/operations.md#application-failures) has the cause |
| Schema migration failure | 500, `schema migration failed` | `Internal` | Rolled back | Stop and alert; [the service must fix it](../operations/operations.md#failing-migrations) |
| Actor storage full | 507 | `FailedPrecondition` | Rolled back | Stop and alert; [free space](../operations/operations.md#large-databases) first |
| Unavailable | 503, or 502 from a proxy | `Aborted`, `Unavailable` | **Unknown** | Retry with backoff |
| Timeout or cancellation | 504, 408 | `DeadlineExceeded`, `Canceled` | **Unknown** | Retry while budget remains, unless your caller canceled |
| Lost response or connection | no response | `Unavailable` | **Unknown** | Retry with backoff |

"Not applied" describes that attempt. If an earlier attempt of the same
operation had an unknown outcome, a later refusal does not settle it: the
operation stays unknown until an attempt returns 200. Behind a cluster, a handler failure
on another replica arrives as 503, so a retry can repeat a deterministic failure;
the budget ends it. A request that nearly fills the message limit can get 429 on
every attempt.

**Bound every retry loop:**

1. Set one total deadline for the operation, such as 10 seconds, and pass the
   remaining time to each attempt.
2. Before retry *n* (after attempt *n*), wait a random time between zero and
   `min(2s, 100ms × 2ⁿ)`.
3. Stop when the deadline would pass during the wait, or when the caller
   cancels. Cancellation must interrupt the wait and the request.
4. If the budget runs out after any unknown attempt, report "unknown", not
   "failed". Keep the key and bytes so the operation can be settled later.

**Preserve the fingerprint.** The runtime hashes the namespace, actor ID, method,
key, payload bytes and the `InvokeRequest.metadata` field. `{"quantity":3}` and
`{"quantity": 3}` are different requests, so keep the serialized bytes instead of
encoding again. The same operation can move between HTTP and gRPC if `metadata`
is empty. Trace headers, `Authorization` and gRPC call metadata are outside the
hash and may change on every attempt; never copy them into the payload or the
`metadata` field.

**Limits of a key:**

- It is scoped to one actor generation. After an actor is deleted and recreated,
  an old key runs again as a new operation. Settle or drop pending operations
  before deleting.
- It is kept for at least 24 hours by default. A later retry replays or runs again,
  depending on whether the key was pruned yet. The service can set
  [another window](embedding.md#how-long-to-keep-keys) for each namespace.
- Publish the window in your contract, and keep the longest possible retry, including
  queued operations, well inside it. When a pending operation is older than the
  window, read the actor to settle it instead of sending it again.
- For operations that must never happen twice, such as payments, put a business ID in
  the payload and have the handler [check it](embedding.md#how-long-to-keep-keys).

## Events and cursors

The consumer that applies events owns the cursor: the last **applied** sequence
for one actor generation and tag. Store it with the applied change, in the same
transaction when both must survive a restart. A stateless upstream keeps it only
for the life of a connection, or hands it to the client that applies the events.

| Received | Do |
| --- | --- |
| `seq` = cursor + 1 | Apply, then advance |
| `seq` ≤ cursor | Skip the duplicate |
| `seq` > cursor + 1 | Do not apply; reconnect from the unchanged cursor |
| `subscribed` with `headSeq` | Use it to know when replay has caught up. Never advance |
| `result` | Settle that operation. Never advance, even though it caused an event |
| No `seq` (ephemeral, `pong`) | Handle separately. Never advance |
| Unknown durable event type | Skip its content, then advance |

- **Reconnect** with the same tag and `afterSeq` set to the cursor, using capped
  backoff with jitter. Retry unsettled operations with their original key and
  bytes. Close `1012` (restart or idle credential expiry) and `1006` are normal
  disconnects, `1013` is overload or a rate limit, and `1008` before
  `subscribed` is a rejected request or refused access that needs a fix first.
  If `1008` arrives *after* `subscribed`, credentials may have expired on a
  client frame, or the frame was refused or invalid: reconnect once with fresh
  credentials and corrected headers, and stop if the same frame keeps getting
  `1008`. A handler failure also ends the stream with 1012 (gRPC `Unavailable`),
  so if an operation keeps disconnecting the stream, retry it as a unary call
  to see its status.
- **Generation:** sequences restart at one after deletion and recreation, and
  frames do not carry the generation. A cursor above the new head is rejected
  with 1008, but a lower one is accepted and silently skips events. Whoever
  deletes the actor must tell consumers to reset the cursor and reload state.
- **Bounded buffers:** queue a fixed number of frames between the socket and the
  code that applies them. When it is full, close the socket and resume from the
  cursor; never drop a durable event. The server does the same: it disconnects a
  subscriber behind by 64 frames or 256 KiB.
- `stock.changed` is optional. A caller without a stream uses `inventory.get`.

[`actor.Cursor`](../../actor/events.go) implements these rules in Go for code that
already embeds `godo`. The [Go client](clients.md) needs no CGO.

## Changing the contract

**Additive (raise the minor version).** Optional input, result and event fields,
new methods and new event types. Readers ignore what they do not know.

- Deploy the service first. An old service silently ignores a new input field,
  so an upstream must not depend on it until every replica is updated.
- Keep new result and event fields optional forever: replayed results and stored
  events keep their original bytes.

**Breaking (raise the major version).** Removing, renaming or retyping a field,
a new required input, a new `outcome`, a tighter limit, or a different actor ID,
tag or encoding. Add a method such as `reserve_v2`; never change `reserve` in
place. For events, emit a new type and keep the old one; two events in one
turn get two sequences.

Roll out with old upstream replicas still live:

1. Deploy the service with **both** methods on the same tables. Wait for every
   replica: older ones answer `reserve_v2` with 404. Keep migrations append-only
   and usable by both methods. Builds without a new migration
   [cannot open migrated actors](../operations/operations.md#rollout), so
   decide on rollback before this step.
2. Deploy upstreams that use `reserve_v2` for **new** operations only. A pending
   `reserve` keeps its method, key and bytes: the method is part of the
   fingerprint, so sending it as `reserve_v2` under the same key gets 409, and
   under a new key can reserve twice.
3. Remove `reserve` only when no old upstream is running, no pending operation
   uses it, and its longest retry time has passed. Check that calls to it have
   stopped first.

To roll back the upstream before step 3, deploy the old version; both methods
still work. Finish pending `reserve_v2` operations with their original requests.

## Run the checks

```sh
CGO_ENABLED=1 go test -race ./examples/inventory/...
node --test examples/inventory/contract/contract.test.mjs
```

The Node test needs Go and a C compiler because it starts the real service.
Change the contract, the fixtures and the handler in the same commit.
