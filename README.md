# Go Durable Objects

The current binary is a **volatile, single-process development server**. It
exercises the SQLite actor runtime, not R2 durability. Stopping it loses all
state. It refuses to start without `-local`.

Use the Go version in `go.mod`, a C compiler, and `protoc`. The Go protobuf
plugins are pinned as Go tools. Generate with `./scripts/proto.sh` after
editing the contract; `./scripts/verify.sh` checks generated files, formatting,
module tidiness, vet, race tests, and the build.

```sh
CGO_ENABLED=1 go run ./cmd/godo -local
```

In a second terminal, repeat the first request to replay the original result:

```sh
curl -X POST -H 'Idempotency-Key: first' http://127.0.0.1:8080/v1/actors/counter/demo/increment
curl -X POST http://127.0.0.1:8080/v1/actors/counter/demo/get
```

HTTP accepts raw payload bytes and an optional `X-Request-Timeout-Ms`.
[`ActorService.Invoke`](proto/actor/v1/actor.proto) is available on
`127.0.0.1:9090` via plaintext gRPC. `Stream` is reserved, not implemented yet.

## Embedding

See [`counter()`](cmd/godo/main.go) for an `actor.Registry`. A namespace
provides ordered SQL migrations and named handlers. Keep the registry
immutable. Use `turn.SQL` only during the handler, for CPU and local SQLite
work. The runtime owns transactions and the `_do_` tables. A handler error
rolls back its turn; a panic or `turn.Abort()` also evicts the incarnation.
Use `turn.AfterCommit` for best-effort I/O outside the turn loop. The runtime
snapshots the result before callbacks and reports callback failures separately
to `Options.OnEffectError`. A replay returns the original result without
repeating callbacks. Persist an outbox in the transaction if delivery must
survive cancellation or crashes.

Mutations require a key unique within the actor. A successful key, request
fingerprint (including method, payload and metadata) and response are retained
in the same SQLite transaction **for the actor generation's lifetime**. This
uses database space; there is no time-based pruning yet. Reusing a key for a
different request returns HTTP 409 / gRPC `AlreadyExists`. Retry an unknown
outcome with the identical request and key. Admission overload is HTTP 429 /
`ResourceExhausted`; avoid immediate retries.

`actor.NewManager` needs an explicit `actor.Publisher`. Its session must fence
strong reads, atomically publish a batch against the expected head, and restore
only committed history on activation. `actor.NewVolatile` implements this
contract in memory for local testing. See the [design](go-durable-objects-proposal.md)
for the planned R2 protocol and deployment model.
