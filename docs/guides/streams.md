# Resumable streams

`godo` supports long-lived **WebSocket** and **bidirectional gRPC** streams
attached to an actor. Unlike plain WebSockets where a disconnect or pod restart
drops in-flight messages, a resumable stream assigns every durable event a
contiguous sequence number (`seq`) so clients reconnect and replay everything
they missed.

## Choose how to send state

`godo` moves raw bytes without interpreting them. Choose based on what a client
that was disconnected must receive:

| A client that connects later needs | Option | Stored? |
| --- | --- | --- |
| Every change in exact order | `Turn.EmitBroadcast` | Yes, in SQLite (`_do_events`), replayed from cursor |
| Only the latest state of each connected client | `attach` frame, read via `Turn.Streams` | In memory until that stream closes |
| Nothing (fire-and-forget) | `Turn.EmitEphemeral` (handler) or `ephemeral.broadcast` (client) | No |

An `attach` updates state silently; pair it with an ephemeral broadcast when
other clients should react immediately.

## Quick try (chatroom demo)

Start a local server (or follow [object storage](storage.md#provider-setup) for
persistent rooms):

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo -local
```

Send one durable message over HTTP, then connect a WebSocket client to
`ws://127.0.0.1:8080/v1/actors/chatroom/demo/ws`:

```sh
curl -X POST -H 'Idempotency-Key: post-1' --data-binary 'hello' \
  http://127.0.0.1:8080/v1/actors/chatroom/demo/send_message
```

Send each line as a separate WebSocket **text** frame (always start with
`subscribe`):

```jsonl
{"type":"subscribe","afterSeq":"0","tags":["online"],"attachment":"YWxpY2U="}
{"type":"ping"}
{"type":"ephemeral.broadcast","tag":"online","payload":"dHlwaW5n"}
{"type":"invoke","method":"send_message","idempotencyKey":"post-2","payload":"d29ybGQ="}
```

Expect `subscribed`, replayed `message.created` `#1` (`aGVsbG8=`), `pong`, the
typing broadcast, event `#2`, and `result` (`post-2`, `Mg==`). Reconnecting with
`afterSeq:"1"` replays only `#2`.

## Wire contract

Both transports share [`StreamMessage`](../../proto/actor/v1/actor.proto).
WebSocket uses protobuf JSON (base64 bytes, decimal string 64-bit ints); the URL
supplies `namespace` and `actor_id`. Bidirectional gRPC calls
`actor.v1.ActorService/Stream` on `:9090`, setting `namespace` and `actor_id` on
the **first frame only** (gRPC clients may half-close after subscribing). See
[operation contract](operation-contract.md) for a full worked example.

- **`subscribe`:** Send `after_seq` (default `0`). The server replies
  `subscribed` with `head_seq` (the committed replay boundary). Requesting a
  cursor above `head_seq` fails. **Never advance your cursor from `subscribed`
  or a mutation `result`. Advance only from applied events.**
- **Durable events (`seq > 0`):** Each `(actor generation, tag)` has its own
  contiguous timeline starting at `1`. `tag` selects one timeline (`""` default).
- **`invoke`:** Carries `method`, `payload`, and `idempotency_key`; replies with
  `result` echoing the key. Application errors close the stream. Use unary HTTP
  or gRPC for request metadata or payloads larger than stream frame limits.
- **`ephemeral.broadcast`:** Zero-sequence, unpersisted message. A non-empty
  `tag` targets subscribers on that timeline or listing it in `tags`; empty
  targets all streams on the actor (including the sender).
- **`ping` / `attach`:** `ping` echoes payload in `pong`. `attach` replaces
  connection-local `attachment` bytes and replies `attached`. Neither touches
  the actor mailbox or storage; re-send `attachment` in `subscribe` on
  reconnect. WebSocket control ping/pong is also supported.

### Reconnecting safely

The CGO-free [Go client](clients.md#follow-events) handles WebSocket reconnects
and cursors automatically. When writing your own client:

- **Transient disconnects:** Reconnect with capped exponential backoff + jitter
  on EOF, `Unavailable`, WebSocket `1012` (restart / idle credential expiry), or
  `1006` (abrupt loss), and back off on overload (`ResourceExhausted` / `1013`).
- **Rejected requests vs. expired credentials:** WebSocket `1008` before
  `subscribed` means an invalid subscription, conflict, or refused access. Fix
  it before retrying. An idle stream whose `Identity.ExpiresAt` elapses closes
  with `Unavailable` / **`1012`**; a client frame sent after expiry closes with
  `Unauthenticated` / **`1008`** (refresh credentials and reconnect; stop if
  `1008` repeats for the same frame).
- **Cursor rule:** Resume from the last **applied contiguous** `seq`. Ignore
  duplicates; on a gap, reconnect without advancing. Reset your cursor after
  deliberate `DeleteAll`/recreation (cursors are generation-scoped).

For a CGO-free Go gRPC stream client, use the generated `proto/actor/v1` types
directly (`actorv1` below is
`github.com/viethoangcr/go-durable-objects/proto/actor/v1`). Do not import
`actor` in a CGO-free binary; its `actor.Frame` and `actor.Cursor` helpers are
available only when your binary already uses `actor` with CGO. See
[`client/example_test.go`](../../client/example_test.go):

```go
var cursor uint64 // keep outside reconnect loop
stream, err := grpcClient.Stream(ctx)
if err != nil { return err }
err = stream.Send(&actorv1.StreamMessage{
	Namespace: "chatroom", ActorId: room, Type: "subscribe", AfterSeq: cursor,
})
if err != nil { return err }
for {
	msg, err := stream.Recv()
	if err != nil { return err }
	if msg.Seq == 0 || msg.Seq <= cursor { continue } // control/ephemeral or dup
	if msg.Seq != cursor+1 { return errors.New("stream gap: reconnect") }
	if err := saveMessageAndSequence(msg); err != nil { return err }
	cursor = msg.Seq
}
```

## Embedding streams in handlers

Set `Definition.Streams = &actor.StreamConfig{}` to enable streams (set `Ping`
and `Pong` together to customize ping frame types). Never trust client-supplied
tags or attachments for authorization. Validate them in an
[`Authorize` hook](transports-and-auth.md#authorize-callers).

- **Durable events (`Turn.EmitBroadcast`):** Call inside a write turn and return
  its error (see [`chatroom`](../../examples/internal/actors/chatroom/actor.go)). The event, its
  sequence in `_do_events`, application SQL, and idempotency record commit in
  one transaction and broadcast in order **after** manifest publication. Replays
  and failed turns do not re-broadcast.
- **Never delete from or modify `_do_events`.** Nothing stops a handler from
  doing it, but streams break. If you remove old events, a client whose cursor is
  before the oldest one left gets a retryable error on every reconnect. If you
  remove all of them, sequences restart at `1`, so clients with older cursors are
  rejected or silently miss events. The runtime does not prune events yet
  ([#73](https://github.com/viethoangcr/go-durable-objects/issues/73)), so every
  durable event counts toward the actor's 1 GiB limit. Keep payloads small, and
  [split busy actors](../operations/operations.md#large-databases).
- **Inspecting connections:** `Turn.Streams(tag)` and
  `Manager.Streams(key, tag)` return owner-local tags and attachments.

### Ephemeral events from handlers

`Turn.EmitEphemeral(tag, kind, payload)` sends a zero-sequence event to
currently connected streams without writing to SQLite (allowed in both write and
read-only turns). Events leave with the turn's reply: after publication, or
after local commit for provisional write-behind turns (it does *not* make a
provisional reply durable). Failed turns and replays send nothing.

### Example: presence and live cursors

For a collaborative document, use `EmitBroadcast` for edits and combine `attach`
+ `ephemeral.broadcast` for live presence:

1. Clients pass their ID/name/cursor in `subscribe.attachment` and refresh it
   via `attach` (~1/s while moving).
2. Clients emit cursor moves via `ephemeral.broadcast` (~10/s).
3. After subscribing, clients call a read-only `who` method to snapshot everyone
   online:

This handler uses `encoding/json/v2` and `encoding/json/jsontext`:

```go
"who": {ReadOnly: true, Retryable: true, Handle: func(_ context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
	online := []jsontext.Value{}
	for _, s := range t.Streams("") {
		if jsontext.Value(s.Attachment).IsValid() {
			online = append(online, jsontext.Value(s.Attachment))
		}
	}
	payload, err := json.Marshal(online)
	return &actor.Response{Payload: payload}, err
}},
```

Keep updates numbered per client (live events and `who` replies can race), drop
silent peers on timeout, never trust attachment bytes for auth, and watch fan-out
(`O(N²)` messages when `N` users broadcast moves; subscribers >64 frames behind
are disconnected).

## Limits and deployment

| Limit | Default | Notes |
| --- | --- | --- |
| Concurrent streams per pod | `1024` (`ConfigFromEnv` and library) | `MAX_STREAMS_PER_POD`; counts proxy legs and handshakes |
| Timeouts | `10s` first frame (plus auth), `30s` subscribe open, `10s` server send | Fixed server defaults |
| Sizes | `32 KiB` proto (`64 KiB` WS JSON), `16 KiB` payload, `4 KiB` attachment, `16` tags of up to `128 B` each | Protocol limits |
| Per-stream owner queue | `64` frames or `256 KiB` encoded | Full queue disconnects only the slow subscriber |

Streams pin the actor's ownership lease, not its SQLite handle (an idle handle
can close to `WarmDormant` and reopen on the next turn). Replay reads gated
pages of 16 rows up to `head_seq` while the live queue buffers new commits.

**Deployment:** Route HTTP/1.1 WebSocket upgrades (`:8080`) and HTTP/2 gRPC
(`:9090`) through a trusted gateway with suitable idle timeouts, and enforce
auth at the gateway or through `Config.Auth`. For gRPC fan-out, use the headless
`godo-grpc` Service with client-side `round_robin` or an L7 proxy. To avoid
extra cross-pod proxy stream legs, send `x-actor-key: <namespace>/<actor_id>`
with each segment percent-encoded like the Go client, behind a consistent-hash
proxy with `STICKY_LOCAL_PLACEMENT=1`
([sticky routing](kubernetes.md#optional-actor-sticky-routing-rest-and-grpc)).

### Cluster proxy internals

In multi-replica mode, a non-owner pod resolves the owner and opens mTLS
`ForwardStream` on `:7000` (the owner verifies boot ID, hop count, and epoch and
never re-proxies; only the handshake retries). Each peer maintains 1 control
connection and up to 4 hashed stream connections, with up to 64 stream peer
pools per pod. On `SIGTERM`, the pod immediately cordons against new cold stream
placements, staggers existing disconnects over 5 seconds, then releases
ownership. `./scripts/test-kind.sh multi` verifies proxy/owner kills, drain,
and full replay end-to-end.
