# Clients

The Go package [`client`](../../client) calls `godo` actors over HTTP and follows their
events over WebSocket. It needs no CGO, SQLite or storage SDK, and follows the
[operation contract](operation-contract.md).

It is the only supported client. In other languages,
[write your own](#write-your-own-client): the API is ordinary HTTP. Go callers can also
use [gRPC](#grpc-from-go).

The client does not choose payload encodings, actor IDs or keys, authorize users, or
store pending operations. Keep those in your service.

> **Why use this client?** Over a network, a timed-out or dropped write might still have
> committed on the server (**an unknown outcome**). Retrying with the exact same
> **idempotency key** and payload bytes lets `godo` replay the original result instead of
> applying the mutation twice. The service keeps a key for
> [at least 24 hours by default](embedding.md#how-long-to-keep-keys), so finish retries,
> including queued ones, within that time.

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

- **Reuse one client** per service. It is safe for concurrent use and reuses
  connections.
- **A mutation needs a key.** Without one the call fails before sending. Set
  `ReadOnly` for a read. The client never creates or replaces a key.
- **Every attempt sends the same bytes.** To survive a restart, store the whole
  operation before the first call and call it again unchanged.
- **Unknown is not failed.** The unknown flag stays set even if a later attempt
  gets another error, such as 429 or 409. Call the same operation again to settle
  it; a new key can apply it twice.
- **Check `Provisional`** before confirming a business outcome. See
  [provisional results](operation-contract.md#provisional-results).

### Errors

| Result | `errors.Is` | Retried | Unknown |
| --- | --- | --- | --- |
| 400, or refused locally | `ErrInvalid` | No | No |
| 401 / 403 | `ErrUnauthenticated` / `ErrForbidden` | No | No |
| 404 | `ErrNotFound` | No | No |
| 409 | `ErrConflict` | No | No |
| 413 | `ErrTooLarge` | No | No |
| 429 | `ErrOverloaded` | Yes | No |
| 500, including a failed schema migration | `ErrHandlerFailed` | No | No |
| 507 | `ErrStorageFull` | No | No |
| 502, 503, lost connection | `ErrUnavailable` | Yes | Yes |
| 408, 504, attempt timeout | `context.DeadlineExceeded` | Yes | Yes |
| Your cancellation while sending | `context.Canceled` | No | Yes |
| Result over the client's limit | `ErrTooLarge` | No | Yes |
| Any other status, including redirects | `ErrUnavailable` | No | Yes |
| The headers hook failed | your error | No | No |

The last column describes one attempt of a mutation. Reads are never unknown.
`Config.MaxResponseBytes` bounds a result; its default is 8 MiB.

### Deadlines and retries

| Setting | Default |
| --- | --- |
| Total budget for all attempts and waits | 10 s, or the earlier deadline of your context |
| One attempt | 5 s |
| Wait before retry *n* | random, up to `min(2s, 100ms × 2ⁿ)` |
| Attempts | limited by the budget only |

Each attempt sends `X-Request-Timeout-Ms` with 90% of its remaining time, so the
server's answer can arrive first. Do not wrap the client in another retry loop:
attempts multiply under overload.

### Authentication, tracing and TLS

`Headers` runs before every attempt and every stream connection, so a rotated token is
picked up. Identify the calling service here; user authorization stays in your code.
See [transports and auth](transports-and-auth.md).

```go
client.Config{
	BaseURL: "https://inventory:8080",
	Headers: func(ctx context.Context, h http.Header) error {
		h.Set("Authorization", "Bearer "+token())
		return nil
	},
}
```

The client injects the W3C trace context from `ctx` with the global OpenTelemetry
propagator, or `Config.Propagator`. The runtime reads it on calls and once on a
WebSocket upgrade (never per frame). For client spans and metrics on `Call` (note:
`WrapTransport` applies to `Call` only, not WebSocket streams), wrap the transport:

```go
client.Config{
	BaseURL:       "https://inventory:8080",
	Transport:     &http.Transport{TLSClientConfig: tlsConfig, MaxIdleConnsPerHost: 64},
	WrapTransport: func(rt http.RoundTripper) http.RoundTripper { return otelhttp.NewTransport(rt) },
}
```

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

- **Acknowledge after applying.** `Next` returns the same event until then, and a
  reconnect resumes from the acknowledged cursor. Store the cursor with the
  applied change if it must survive a restart. Delivery is at least once across
  restarts.
- **Reconnecting is opt-in.** Without it, the first disconnect ends the stream.
  With it, disconnects, overload and gaps are retried with backoff until you
  cancel; `OnDisconnect` reports each one. A refused subscription or credential ends
  the stream. When accepted credentials expire, it reconnects with fresh headers.
- **Duplicates** are dropped. A **gap** closes the connection; the client reconnects
  from the acknowledged cursor and drops events it already received.
- **A new generation** ends the stream with `ErrGenerationChanged` when the timeline is
  shorter than the head already seen. Reload the state and subscribe from zero. If
  the new timeline has already passed the old one, no client can tell: whoever
  deletes an actor [must notify consumers](operation-contract.md#events-and-cursors).
- **Buffers are bounded** to 1024 events and 256 KiB of payload. When `Reconnect: true`,
  a full buffer closes the connection and resumes once you have drained it, so a slow
  consumer loses nothing and holds no server resources (with `Reconnect: false`, it
  ends with `ErrBufferFull`).
- **Ephemeral messages are ignored**, including events a handler sends with
  [`Turn.EmitEphemeral`](streams.md#ephemeral-events-from-handlers). To send or
  receive them, use the [stream protocol](streams.md) directly.
- **Mutations go through `Call`**, which reports their status, deadline and
  provisional marker. A stream cannot.

To follow several actors, call `Subscribe` once for each. A silent connection is
detected after 45 seconds. After `Close`, finish the event you are applying and
acknowledge it; then read `Cursor`.

### Plan capacity

One connection follows one `(namespace, actor ID, tag)`, so each followed actor
costs a file descriptor on both sides.

- **Streams per pod.** `MAX_STREAMS_PER_POD` defaults to 1024 in `godo.ConfigFromEnv`
  and accepts 16 to 100000. Library callers set `actor.Options.Admission.MaxStreams`,
  which also defaults to 1024. `godo.LocalConfig()` uses that default unless you set
  it in code.
- **Proxy legs count.** In a cluster, a stream that lands on another replica uses
  one slot there and one on the owner. Without sticky routing, plan for two
  slots per stream. Optional
  [sticky routing](kubernetes.md#optional-actor-sticky-routing-rest-and-grpc) avoids
  most of that: set `Config.StickyRouting` to send the actor key to a proxy that
  hashes it. The client percent-encodes everything except letters, digits and
  `-_.~`; other callers must send the same bytes.
- **Memory.** The server queues up to 256 KiB per stream, plus one replay page and
  transport buffers. 1000 slow streams can hold about 250 MiB. The client buffers
  up to 256 KiB more for each.
- **Overload.** At the limit the server closes with 1013 (gRPC
  `ResourceExhausted`). The client backs off and keeps trying, so sustained
  `overloaded` reports mean you need more replicas or a higher limit, not faster
  retries.

Example: 3000 followed actors across 3 replicas without sticky routing need up to
6000 slots, or 2000 per pod, plus room for one pod to fail: set the limit to 3000
or more.

**Open question:** following several actors over one connection would need a new
wire protocol. Open a proto issue if
per-connection limits prove too low in practice.

## Write your own client

Any language can call an actor, but actors are defined in Go. To keep your business
logic in another language, copy the [generic state actor](../../examples/state/README.md).

A call is one HTTP request:

```sh
curl -i -X POST http://127.0.0.1:8080/v1/actors/inventory/acme%3Awidget/reserve \
  -H 'Idempotency-Key: order-1' -H 'X-Request-Timeout-Ms: 5000' \
  --data-binary '{"quantity":3}'
```

A client needs little code, but a mistake can apply a change twice or report a saved
change as failed. Check that yours:

1. **Escapes** the namespace, actor ID and method, each as one path segment.
   Refuse `.` and `..` as IDs, because URL libraries collapse them.
2. **Encodes the payload once** and sends the same bytes and key on every attempt.
   It never creates a key.
3. **Retries** only lost replies, timeouts and 408, 429, 502, 503 and 504, with random
   backoff inside one total budget. It does not follow redirects.
4. **Reports unknown outcomes.** After a lost reply, a timeout, or any status other than
   200, 400, 401, 403, 404, 409, 413, 429, 500 and 507, the change may exist. A later refusal
   does not settle that.
5. **Exposes `X-Actor-Provisional: true`**, unless every method it calls is durable.
6. **Follows the [cursor rules](operation-contract.md#events-and-cursors)** if it reads
   events: advance only after applying, skip duplicates, reconnect on a gap.

Test it with the [shared fixtures](../../examples/inventory/contract/fixtures.json).
They do not cover lost replies, so also drop a committed response and check that the
retry returns the original result.

These examples implement rules 1 to 5 without dependencies, for IDs your service has
already validated. They are samples to copy, not supported packages.

### TypeScript

```ts
const RETRIED = new Set([0, 408, 429, 502, 503, 504]); // 0: no reply
const NOT_APPLIED = new Set([400, 401, 403, 404, 409, 413, 429, 500, 507]);

export class GodoError extends Error {
  readonly status: number;
  readonly unknown: boolean; // the change may exist: retry later, same key and bytes
  constructor(status: number, unknown: boolean) {
    super(`godo: status ${status}${unknown ? ", outcome unknown" : ""}`);
    this.status = status;
    this.unknown = unknown;
  }
}

export async function mutate(
  baseUrl: string, namespace: string, actorId: string, method: string,
  key: string, payload: string, budgetMs = 10_000,
) {
  const path = [namespace, actorId, method].map(encodeURIComponent).join("/");
  const ends = performance.now() + budgetMs;
  let unknown = false;
  for (let attempt = 1; ; attempt++) {
    const ms = Math.ceil(Math.max(1, Math.min(5_000, ends - performance.now())));
    let status = 0;
    try {
      const res = await fetch(`${baseUrl}/v1/actors/${path}`, {
        method: "POST",
        headers: { "Idempotency-Key": key, "X-Request-Timeout-Ms": String(Math.ceil(ms * 0.9)) },
        body: payload,
        redirect: "manual",
        signal: AbortSignal.timeout(ms),
      });
      const result = await res.text(); // a cut-off result is a lost reply
      status = res.status;
      if (status === 200) return { result, provisional: res.headers.get("X-Actor-Provisional") === "true" };
    } catch {
      // lost reply or timeout: status stays 0
    }
    unknown ||= !NOT_APPLIED.has(status);
    const wait = Math.random() * Math.min(2_000, 100 * 2 ** attempt);
    if (!RETRIED.has(status) || performance.now() + wait >= ends) throw new GodoError(status, unknown);
    await new Promise((resolve) => setTimeout(resolve, wait));
  }
}
```

Two complete Node services use this pattern:
[`inventory-upstream`](../../examples/inventory-upstream/README.md) adds authorization and
resumable events, and [`chat-upstream`](../../examples/chat-upstream/README.md) relays a
WebSocket.

### Python

```python
import http.client
import random
import time
from urllib.parse import quote

RETRIED = {0, 408, 429, 502, 503, 504}  # 0: no reply
NOT_APPLIED = {400, 401, 403, 404, 409, 413, 429, 500, 507}


class GodoError(Exception):
    def __init__(self, status, unknown):
        super().__init__(f"godo: status {status}" + (", outcome unknown" if unknown else ""))
        self.status = status
        self.unknown = unknown  # the change may exist: retry later, same key and bytes


def mutate(host, namespace, actor_id, method, key, payload: bytes, budget=10.0):
    path = "/v1/actors/" + "/".join(quote(s, safe="") for s in (namespace, actor_id, method))
    ends = time.monotonic() + budget
    unknown, attempt = False, 0
    while True:
        attempt += 1
        timeout = max(0.001, min(5.0, ends - time.monotonic()))
        headers = {"Idempotency-Key": key, "X-Request-Timeout-Ms": str(max(1, int(timeout * 900)))}
        status = 0
        conn = http.client.HTTPConnection(host, timeout=timeout)
        try:
            conn.request("POST", path, payload, headers)
            res = conn.getresponse()
            result = res.read()  # a cut-off result is a lost reply
            status = res.status
            if status == 200:
                return result, res.getheader("X-Actor-Provisional") == "true"
        except (OSError, http.client.HTTPException):
            pass  # lost reply or timeout: status stays 0
        finally:
            conn.close()
        unknown = unknown or status not in NOT_APPLIED
        wait = random.uniform(0, min(2.0, 0.1 * 2**attempt))
        if status not in RETRIED or time.monotonic() + wait >= ends:
            raise GodoError(status, unknown)
        time.sleep(wait)
```

## gRPC from Go

Use the generated client in
[`proto/actor/v1`](../../proto/actor/v1/actor.proto); it builds without CGO too.
gRPC takes the raw actor ID, and credentials, tracing and connection reuse come
from standard dial options and interceptors.

[`client/example_test.go`](../../client/example_test.go) has a compiled retry loop
and stream loop to copy. The behavior matches the client with these mappings:

| Rule | gRPC |
| --- | --- |
| Same request on retry | Reuse one `InvokeRequest`, including `metadata`, which is part of the fingerprint |
| Overload | Unary `Invoke`: `ResourceExhausted` with trailer `overloaded: true` (without the trailer, the message was too large). Stream: `ResourceExhausted` |
| Unknown outcome | `Aborted`, `Unavailable`, `DeadlineExceeded`, `Canceled`, or `ResourceExhausted` without the `overloaded` trailer (oversized response may have committed) |
| Provisional | `response.Metadata["provisional"] == "true"` |
| Resume a stream | `after_seq` set to the last applied sequence, after backoff |
| Generation change | `InvalidArgument` for a cursor above the head, or `head_seq` below it |
| Bounded buffer | Apply events in the `Recv` loop; HTTP/2 flow control and the server's queue do the rest |
| Cancel | Cancel the stream's context, also when leaving after a gap |

Do not also enable a gRPC retry policy in the service config.
