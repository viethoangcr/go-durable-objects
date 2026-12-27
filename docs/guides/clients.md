# Clients

Helpers for services that call `godo` actors. Both follow the
[operation contract](operation-contract.md) and are tested with its fixtures.

| Client | Get it | Needs |
| --- | --- | --- |
| Go: [`client`](../../client) | `go get github.com/viethoangcr/go-durable-objects` | No CGO, SQLite or storage SDK |
| TypeScript: [`client/ts/godo.ts`](../../client/ts/godo.ts) | Copy the file at a release tag | Node 24, no packages |

To declare methods once with compile-time types, and call them from Go or a
TypeScript facade over these clients, see [typed actors](typed-actors.md).

Copy the TypeScript file into your sources: Node does not strip types from files
under `node_modules`. A `file:` dependency on a checkout also works, because npm
links it.

Neither helper chooses payload encodings, actor IDs or keys, authorizes users,
or stores pending operations. Keep those in your service. They are optional:
see [without a helper](#without-a-helper) and [gRPC](#grpc-from-go).

## Call an actor

```go
c, err := client.New(client.Config{BaseURL: "http://inventory:8080"})
if err != nil {
    return err
}
op := client.Operation{
    Namespace: "inventory", ActorID: "acme:widget", Method: "reserve",
    Key: "order-1", Payload: []byte(`{"quantity":3}`),
}
res, err := c.Call(ctx, op)
if errors.Is(err, client.ErrUnknownOutcome) {
    return keepForLater(op) // it may have committed
}
```

```ts
const client = new Client({ baseUrl: "http://inventory:8080" });
const op = {
  namespace: "inventory", actorId: "acme:widget", method: "reserve",
  key: "order-1", payload: '{"quantity":3}',
};
try {
  const { payload, provisional } = await client.call(op, { signal });
} catch (err) {
  if (err instanceof GodoError && err.unknown) await keepForLater(op);
  else throw err;
}
```

- **Reuse one client** per service. It is safe for concurrent use and reuses
  connections.
- **A mutation needs a key.** Without one the call fails before sending. Set
  `ReadOnly` / `readOnly` for a read. The client never creates or replaces a key.
- **Every attempt sends the same bytes.** To survive a restart, store the whole
  operation before the first call and call it again unchanged.
- **Unknown is not failed.** The unknown flag stays set even if a later attempt
  gets another error, such as 429 or 409. Call the same operation again to settle
  it; a new key can apply it twice.
- **Check provisional** before confirming a business outcome. See
  [provisional results](operation-contract.md#provisional-results).

### Errors

| Result | Go (`errors.Is`) | TypeScript (`code`) | Retried | Unknown |
| --- | --- | --- | --- | --- |
| 400, or refused locally | `ErrInvalid` | `invalid` | No | No |
| 401 / 403 | `ErrUnauthenticated` / `ErrForbidden` | `unauthenticated` / `forbidden` | No | No |
| 404 | `ErrNotFound` | `not_found` | No | No |
| 409 | `ErrConflict` | `conflict` | No | No |
| 413 | `ErrTooLarge` | `too_large` | No | No |
| 429 | `ErrOverloaded` | `overloaded` | Yes | No |
| 500 | `ErrHandlerFailed` | `handler_failed` | No | No |
| 502, 503, lost connection | `ErrUnavailable` | `unavailable` | Yes | Yes |
| 408, 504, attempt timeout | `context.DeadlineExceeded` | `timeout` | Yes | Yes |
| Your cancellation while sending | `context.Canceled` | `canceled` | No | Yes |
| Result over the client's limit | `ErrTooLarge` | `too_large` | No | Yes |
| Any other status, including redirects | `ErrUnavailable` | `unavailable` | No | Yes |
| The headers hook failed | your error | `headers_failed` | No | No |

The last column describes one attempt of a mutation. Reads are never unknown.

### Deadlines and retries

| Setting | Default |
| --- | --- |
| Total budget for all attempts and waits | 10 s, or the earlier deadline of your context |
| One attempt | 5 s |
| Wait before retry *n* | random, up to `min(2s, 100ms × 2ⁿ)` |
| Attempts | limited by the budget only |

Each attempt sends `X-Request-Timeout-Ms` with 90% of its remaining time, so the
server's answer can arrive first. In TypeScript, pass a deadline with
`AbortSignal.timeout`, which ends the call as `canceled`, or set `budgetMs`.
Do not wrap the client in another retry loop: attempts multiply under overload.

### Authentication, tracing and TLS

`Headers` (Go) and `headers` (TypeScript) run before every attempt and every
stream connection, so a rotated token is picked up. Identify the calling service
here; user authorization stays in your code. See
[transports and auth](transports-and-auth.md).

**Go** injects the W3C trace context from `ctx` with the global OpenTelemetry
propagator, or `Config.Propagator`. For client spans and metrics, wrap the
transport:

```go
client.Config{
    BaseURL:       "https://inventory:8080",
    Transport:     &http.Transport{TLSClientConfig: tlsConfig, MaxIdleConnsPerHost: 64},
    WrapTransport: func(rt http.RoundTripper) http.RoundTripper { return otelhttp.NewTransport(rt) },
}
```

**TypeScript** has no OpenTelemetry dependency; inject in the hook:

```ts
new Client({
  baseUrl,
  headers: async (signal) => {
    const headers = { Authorization: `Bearer ${await serviceToken(signal)}` };
    propagation.inject(context.active(), headers); // from @opentelemetry/api
    return headers;
  },
});
```

`fetch` and `webSocketOptions` accept a custom fetch and a TLS `dispatcher`. The
runtime does not read trace headers from a WebSocket upgrade, only from calls.

## Follow events

```go
stream, err := c.Subscribe(ctx, client.StreamOptions{
    Namespace: "inventory", ActorID: "acme:widget", Tag: "stock",
    AfterSeq: cursor, Reconnect: true,
})
if err != nil {
    return err
}
defer stream.Close()
for {
    event, err := stream.Next(ctx)
    if err != nil {
        return err
    }
    if err := applyAndSaveCursor(event); err != nil {
        return err
    }
    if err := stream.Ack(event.Seq); err != nil {
        return err
    }
}
```

```ts
const subscription = client.subscribe({
  namespace: "inventory", actorId: "acme:widget", tag: "stock",
  afterSeq: cursor, // bigint
  reconnect: true,
  signal,
});
for (;;) {
  const event = await subscription.next();
  await applyAndSaveCursor(event);
  subscription.ack(event.seq);
}
```

- **Acknowledge after applying.** `Next` returns the same event until then, and a
  reconnect resumes from the acknowledged cursor. Store the cursor with the
  applied change if it must survive a restart. Delivery is at least once across
  restarts.
- **Reconnecting is opt-in.** Without it, the first disconnect ends the stream.
  With it, disconnects, overload and gaps are retried with backoff until you
  cancel; `OnDisconnect` / `onDisconnect` reports each one. A refused
  subscription or credential ends the stream.
- **Duplicates** are dropped. A **gap** reconnects from the last contiguous event.
- **A new generation** ends the stream with `ErrGenerationChanged` /
  `generation_changed` when the timeline is shorter than what was already seen.
  Reload the state and subscribe from zero. If the new timeline has already
  passed the old one, no client can tell: whoever deletes an actor
  [must notify consumers](operation-contract.md#events-and-cursors).
- **Buffers are bounded** to 1024 events and 256 KiB of payload. A full buffer
  closes the connection and resumes once you have drained it, so a slow consumer
  loses nothing and holds no server resources.
- **Ephemeral messages** are separate: `Ephemeral()` in Go, a channel that drops
  messages when 64 are waiting, and `onEphemeral` in TypeScript. They have no
  sequence and are never replayed. `Broadcast` / `broadcast` sends one, without
  retry.
- **Mutations go through `Call`**, which reports their status, deadline and
  provisional marker. A stream cannot.

Both detect a silent connection after 45 seconds. Go uses WebSocket pings. Node
cannot send those, so TypeScript sends `ping` frames; set `pingType` if the
service changed its ping type, or `heartbeatMs: 0` if its `Authorize` hook refuses
pings.

A runtime `Authorize` hook sees each `subscribe`. When credentials expire, the
server closes the stream and the client reconnects with fresh headers.

### Follow many actors from TypeScript

```ts
const manager = new SubscriptionManager(client, { maxSubscriptions: 1000, signal });
for (const actorId of actorIds) {
  void consume(manager.subscribe({ namespace: "inventory", actorId, tag: "stock", afterSeq: cursors.get(actorId) }));
}
await manager.close(); // on shutdown: disconnects all and waits
```

Each subscription keeps its own connection, cursor and buffer. They share a
limit on connections being opened at once (`maxConnecting`, default 16) and one
backoff when the service reports overload. They reconnect by default. A
subscription leaves the manager when it ends; above `maxSubscriptions`,
`subscribe` throws `overloaded`. Close one with `subscription.close()`. In Go,
call `Subscribe` once per actor.

After `close`, finish the event you are applying and acknowledge it; then read
`cursor`.

### Plan capacity

One connection follows one `(namespace, actor ID, tag)`, so each followed actor
costs a file descriptor on both sides.

- **Streams per pod.** `MAX_STREAMS_PER_POD` defaults to 1024 in `cmd/godo` and
  accepts 16 to 100000. Embedders set `Options.Admission.MaxStreams`, default 256,
  which local mode always uses unless set in code.
- **Proxy legs count.** In a cluster, a stream that lands on another replica uses
  one slot there and one on the owner. Without sticky routing, plan for two
  slots per stream. Optional
  [sticky routing](kubernetes.md#optional-actor-sticky-routing-rest--grpc) avoids
  most of that: set `StickyRouting` / `stickyRouting` to send the actor key to a
  proxy that hashes it. Both clients percent-encode everything except letters,
  digits and `-_.~`; other callers must encode it the same way.
- **Memory.** The server queues up to 256 KiB per stream, plus one replay page and
  transport buffers. 1000 slow streams can hold about 250 MiB. The client buffers
  up to 256 KiB more for each; lower `bufferBytes` when following thousands.
- **Overload.** At the limit the server closes with 1013 (gRPC
  `ResourceExhausted`). The clients back off and keep trying, so sustained
  `overloaded` reports mean you need more replicas or a higher limit, not faster
  retries.

Example: 3000 followed actors across 3 replicas without sticky routing need up to
6000 slots, or 2000 per pod, plus room for one pod to fail: set the limit to 3000
or more.

**Open question:** following several actors over one connection would need a new
wire protocol. The manager only shares client-side work. Open a proto issue if
per-connection limits prove too low in practice.

## Without a helper

The helpers use ordinary HTTP. Any language can call an actor:

```sh
curl -i -X POST http://127.0.0.1:8080/v1/actors/inventory/acme%3Awidget/reserve \
  -H 'Idempotency-Key: order-1' -H 'X-Request-Timeout-Ms: 5000' \
  --data-binary '{"quantity":3}'
```

Run the same command again after a timeout or a lost reply: the same key and
bytes return the original result. Follow the
[retry](operation-contract.md#retries) and
[cursor](operation-contract.md#events-and-cursors) rules.

## gRPC from Go

Use the generated client in
[`proto/actor/v1`](../../proto/actor/v1/actor.proto); it builds without CGO too.
gRPC takes the raw actor ID, and credentials, tracing and connection reuse come
from standard dial options and interceptors.

[`client/example_test.go`](../../client/example_test.go) has a compiled retry loop
and stream loop to copy. The behavior matches the helpers with these mappings:

| Rule | gRPC |
| --- | --- |
| Same request on retry | Reuse one `InvokeRequest`, including `metadata`, which is part of the fingerprint |
| Overload | `ResourceExhausted` with trailer `overloaded: true`; without it, a message was too large |
| Unknown outcome | `Aborted`, `Unavailable`, `DeadlineExceeded`, `Canceled` |
| Provisional | `response.Metadata["provisional"] == "true"` |
| Resume a stream | `after_seq` set to the last applied sequence, after backoff |
| Generation change | `InvalidArgument` for a cursor above the head, or `head_seq` below it |
| Bounded buffer | Apply events in the `Recv` loop; HTTP/2 flow control and the server's queue do the rest |
| Cancel | Cancel the stream's context, also when leaving after a gap |

Do not also enable a gRPC retry policy in the service config.
