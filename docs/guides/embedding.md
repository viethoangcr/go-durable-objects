# Embedding godo

See [`counter()`](../../cmd/godo/main.go) for an `actor.Registry`. A namespace
provides ordered SQL migrations and named handlers. Keep the registry
immutable. Empty generations start at schema zero. Until the first mutation
commits, reads preview the migrations in a transaction that rolls back;
keep initialization deterministic. Use `turn.SQL` only during the handler,
for CPU and local SQLite work. The runtime owns transactions and the `_do_`
tables. A handler error rolls back its turn; a panic or `turn.Abort()` also
evicts the incarnation. Use `turn.AfterCommit` for best-effort I/O outside the
turn loop. The runtime snapshots the result before callbacks and reports
callback failures separately to `Options.OnEffectError`. A replay returns the
original result without repeating callbacks. Persist an outbox in the
transaction if delivery must survive cancellation or crashes.

## Idempotency and errors

Mutations require a key unique within the actor. A successful key, request
fingerprint (including method, payload and metadata) and response are retained
in the same SQLite transaction **for the actor generation's lifetime**. This
uses database space; there is no time-based pruning yet. Reusing a key for a
different request returns HTTP 409 / gRPC `AlreadyExists`. Retry an unknown
outcome with the identical request and key. Admission overload is HTTP 429 /
`ResourceExhausted`; avoid immediate retries.

## Publisher and manager

`actor.NewManager` needs an explicit `actor.Publisher`. Its session must fence
strong reads, atomically publish a batch against the expected head, and restore
only committed history on activation. Use `durable.Open` as in
[`cmd/godo`](../../cmd/godo/main.go), watch `Publisher.Done()` and close the
manager before the publisher. `actor.NewVolatile` provides an in-memory
alternative for local testing. See the
[architecture overview](../architecture.md) for package boundaries and invariants.
