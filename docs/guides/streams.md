# Resumable streams

Run `CGO_ENABLED=1 go run ./examples/cmd/godo -local` for a volatile room or use the
[storage and Kubernetes instructions](storage.md#r2-mode) for persistent rooms.
The command registers `chatroom` with one actor per room. `send_message`
accepts 1–16,384 opaque bytes, requires a stable idempotency key and returns
the ASCII decimal sequence. Try this from a second terminal:

```sh
curl -X POST -H 'Idempotency-Key: post-1' --data-binary 'hello' \
  http://127.0.0.1:8080/v1/actors/chatroom/demo/send_message
```

Open `ws://127.0.0.1:8080/v1/actors/chatroom/demo/ws` with a WebSocket client.
Send each line as a separate **text** frame, beginning with `subscribe`:

```jsonl
{"type":"subscribe","afterSeq":"0","tags":["online"],"attachment":"YWxpY2U="}
{"type":"ping"}
{"type":"ephemeral.broadcast","tag":"online","payload":"dHlwaW5n"}
{"type":"invoke","method":"send_message","idempotencyKey":"post-2","payload":"d29ybGQ="}
```

The first subscription receives `subscribed`, then `message.created` #1
with `aGVsbG8=`. Expect `pong`, a typing notification, event #2 and a
`result` carrying `post-2` and `Mg==`. With a new socket, subscribe with
`afterSeq:"1"` to replay only #2. Repeating either mutation with the same
key and bytes returns the same result without another event.

## Contract

For an application-level example with shared fixtures and cursor rules, see the
[operation contract](operation-contract.md).

Both transports use [StreamMessage](../../proto/actor/v1/actor.proto). WebSocket
uses protobuf JSON: bytes are base64, 64-bit integers are decimal strings,
and zero values may be omitted. The URL supplies the namespace and ID;
the server rejects conflicting values. For bidirectional gRPC, call
`actor.v1.ActorService/Stream` on port 9090, putting `namespace` and `actor_id`
on the **first frame only**. A gRPC client may half-close after subscribing.

* `subscribe`: send `after_seq` (default zero). The first reply, `subscribed`,
  reports `head_seq`, the committed replay boundary. A cursor above the head
  is invalid. **Never advance the cursor from this reply or a mutation result.**
* Durable events have `seq > 0` and an application-defined `type`. Each
  `(actor generation, tag)` has a separate contiguous timeline, starting at
  one. `tag` selects exactly one; chat uses the default empty tag.
* `invoke`: supply `method`, `payload` and `idempotency_key` as for unary
  calls. `result` echoes the key and carries the method's payload. Events
  and results share the stream; use the key for correlation. On disconnect
  retry an unsettled mutation with the same key, method and bytes. Application
  errors terminate the stream. Use unary calls for metadata or larger results.
* `ephemeral.broadcast`: zero sequence, no persistence or replay. A nonempty
  `tag` targets subscribers with that timeline or an additional matching
  entry in `tags`; an empty audience reaches all streams in this actor,
  including the sender. Use this for presence and typing.
* Handlers send the same kind of zero-sequence message with
  [`Turn.EmitEphemeral`](#ephemeral-events-from-handlers).
* `ping` echoes the payload in `pong`. `attach` replaces connection-local
  `attachment` bytes and returns `attached` with the new bytes. These and
  ephemeral messages use neither the actor mailbox nor storage. Restore
  attachments at subscribe time after reconnect. WebSocket control ping/pong
  is also supported.

### Reconnect

The [Go client](clients.md#follow-events) does this over WebSocket.

Keep one stream per active room and gateway replica. On EOF, transport loss,
`Unavailable`, WebSocket 1012 (restart) or 1006 (abrupt loss), reconnect to
any ready pod with capped exponential backoff and jitter. Back off on overload
(`ResourceExhausted` / 1013). Fix invalid subscriptions, key conflicts or
refused access before retrying (WebSocket 1008). A stream whose identity
expired ends with `Unavailable` / 1012: reconnect with fresh credentials. Resume from the last **applied contiguous**
sequence. Discard duplicates; on a gap, reconnect without advancing. Reset
the cursor on deliberate deletion/recreation; it is generation-specific.

With the generated Go client, keep `cursor` outside the reconnect loop:

```go
stream, err := client.Stream(ctx)
if err != nil { return err }
err = stream.Send(&actor.Frame{
    Namespace: "chatroom", ActorId: room, Type: "subscribe", AfterSeq: uint64(cursor),
})
if err != nil { return err }
for {
    f, err := stream.Recv()
    if err != nil { return err }
    if err := cursor.Apply(f, saveMessageAndSequence); err != nil { return err }
}
```

`actor.Cursor.Apply` skips duplicates and zero-sequence frames. Handle those
control or ephemeral frames separately as needed. Persist the local change
and sequence together in `saveMessageAndSequence`; close/cancel the old RPC
before reconnecting. A socket is not an exactly-once delivery guarantee.

## Embedding and bounds

Set `Definition.Streams = &actor.StreamConfig{}` to opt in. Set `Ping` and
`Pong` together to customize auto-response types. `Turn.Streams(tag)`
and `Manager.GetStreams(key, tag)` snapshot owner-local tags and attachments. Treat all supplied tags
and bytes as untrusted routing data, never authorization; check them in an
[`Authorize` hook](transports-and-auth.md#authorize-callers). See
[`chatroom()`](../../examples/demo/demo.go) for `Turn.EmitBroadcast(ctx, tag, kind,
payload)`. Check its error and return it from the mutation. The event, its
sequence, application SQL and idempotency record share one transaction.
The reserved `_do_events` table is created lazily and retained for the
generation. A single per-actor publisher dispatches immutable events in
batch and turn order **after** successful manifest publication. Neither
caller cancellation nor an idempotent replay triggers another broadcast.

### Ephemeral events from handlers

`Turn.EmitEphemeral(tag, kind, payload)` sends an event with no sequence number to
the streams connected at that moment. It writes nothing, so an event missed during
a disconnect is gone. Events leave with the turn's reply: after publication, or
after the local commit when a write-behind reply is provisional. Unlike
`EmitBroadcast`, it does not make such a reply durable, so a crash can lose the
write that clients were already told about. A failed turn or an idempotent replay
sends nothing.

### Choose how to send state

The runtime moves bytes and does not interpret them. Pick a building block by what a
client that was away must get, and put your own rules in handlers and clients:

| A client that connects later needs | Use | Stored |
| --- | --- | --- |
| Every change | `Turn.EmitBroadcast` | In SQLite, replayed from the client's cursor |
| Only the latest value of each connected client | `attach`, read with `Turn.Streams` | In memory, until that stream closes |
| Nothing | `Turn.EmitEphemeral`, or `ephemeral.broadcast` from a client | No |

An `attach` replaces the previous value and tells nobody, so combine it with an
ephemeral message when others should react at once.

### Example: presence and live cursors

A collaborative document needs one durable actor. Edits use `EmitBroadcast`. Who is
online and where their cursors are use the other two:

1. Each client puts its ID, name and cursor in the `attachment` of its `subscribe`
   frame, and replaces it with `attach` about once a second while the cursor moves.
2. Clients also send each move as `ephemeral.broadcast`, about 10 times per second.
3. After subscribing, a client calls a read-only method that returns the latest value
   of everyone online. It never receives earlier moves:

   ```go
   "who": {ReadOnly: true, Retryable: true, Handle: func(_ context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
   	online := []json.RawMessage{}
   	for _, s := range t.Streams("") {
   		if json.Valid(s.Attachment) {
   			online = append(online, s.Attachment)
   		}
   	}
   	payload, err := json.Marshal(online)
   	return &actor.Response{Payload: payload}, err
   }},
   ```

The application decides the rest:

- **Order:** a reply and a live message can arrive in either order. Number the updates
  of each client and ignore older ones.
- **Leaving:** nothing announces that a client joined or left. Drop one that has been
  silent for a while, or call `who` again. A lost connection can stay listed briefly,
  so match clients by their ID.
- **Trust:** clients choose their own attachments, so never use them for permissions.
- **Rate:** every move goes to every stream, so the cost grows with the square of the
  number of active users. A client that falls 64 messages behind is disconnected and
  must resume.

### Replay and limits

Registration precedes the snapshot read. Replay uses gated, ordered pages
of 16 rows up to that fixed boundary; the live queue absorbs concurrent
commits and the reader skips overlap. Missing sequences disconnect the
reader. A subscription pins the incarnation and ownership, not its SQLite
handle. A quiet handle can close and reopens on the next turn. Lost ownership,
failed publication or lease fencing interrupts affected streams.

`Options.Admission.MaxStreams` defaults to 256 for Go embedders (`examples/cmd/godo`
exposes `MAX_STREAMS_PER_POD`, defaulting to 1024), including proxy legs and
incomplete handshakes. Allow 10s for the first frame, including its
`Authorize` hook calls, 30s for opening and
10s per network write. The runtime accepts 32 KiB protobuf frames (64 KiB
WebSocket JSON), 16 KiB payloads, 4 KiB attachments and up to 16 additional
tags of 128 bytes each. Each owner queue is bounded by 64 frames and 256 KiB
of encoded messages, plus one replay page and transport buffers. Full queues
disconnect only the slow subscriber. Size the pod for all buffers and tune
the admission cap before scaling.

In multi-replica deployments, clients and multiplexing gateways can optionally
send `x-actor-key: <namespace>/<actor_id>` behind a consistent-hash L7 proxy
paired with `STICKY_LOCAL_PLACEMENT=1` to avoid extra proxy stream legs (see
[Kubernetes deployment](kubernetes.md#optional-actor-sticky-routing-rest--grpc)).

## Deployment

Use the existing single or multi manifests. Route HTTP/1.1 upgrades on 8080
and HTTP/2 gRPC on 9090 through a trusted gateway with suitable idle timeouts.
The runtime checks WebSocket origins by default. The `godo` command has no
client authentication: enforce application identity and room access at the
gateway, or embed `godo` and set
[`Config.Auth`](transports-and-auth.md#authorize-callers). For gRPC fan-out, use the headless
`godo-grpc` Service with client-side round robin or an L7 load balancer
to avoid pinning all rooms to a single ClusterIP connection.

In multi mode, the proxy resolves the owner, replaces client routing metadata
and opens mTLS `ForwardStream` on private port 7000. The recipient checks its
boot ID, hop count and known epoch and never re-proxies. Only the subscription
handshake retries internally. Each peer has one dedicated unary/control
connection and four lazy stream connections, selected by hashing the actor's
namespace and ID. The limit is 64 stream pools, including detached pools
with active borrowers. Each detached connection closes after its last user.

In multi mode, SIGTERM immediately cordons the pod against cold stream
placements. Handshakes targeting a pinned owner epoch can still proceed during
endpoint propagation. After that wait, the manager stops stream admission and
staggers existing disconnects over five seconds before release. Losing a proxy
leaves direct subscriptions and the owner epoch intact. Losing the owner requires a new
conditional claim and verified restore. Measure recovery through the last
missing event, not merely a successful handshake. `./scripts/test-kind.sh multi`
exercises both failures, drain, stale peer metadata, a non-reading client
and rejected manifest publication using real replicas and signed local Miniflare.
