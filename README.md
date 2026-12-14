# Go Durable Objects

`godo` serves a SQLite counter backed by Cloudflare R2. For volatile local
development, use `-local`; stopping the process loses all state in this mode.

Use the Go version in `go.mod`, a C compiler, and `protoc`. The Go protobuf
plugins are pinned as Go tools. Generate with `./scripts/proto.sh` after
editing the contract; `./scripts/verify.sh` checks generated files, formatting,
module tidiness, vet, race tests, and the build. `./scripts/test-r2.sh`
requires Node 24 and npm. It exercises the signed adapter against a temporary
Miniflare bucket on loopback using fixture credentials, including invalid
signature rejection, startup probe, restart, replay and deletion.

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

## R2 mode

Set `BUCKET_URL=r2://bucket-name/cluster`, `R2_ENDPOINT` to the account's
HTTPS S3 endpoint (`https://<account-id>.r2.cloudflarestorage.com`), and
provide `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` with object read, list
and write permissions. Run `CGO_ENABLED=1 go run ./cmd/godo` without flags.
Use one exclusive prefix per cluster. The runtime appends `v1/` and checks
the full encoded keys against R2's 1,024-byte limit. Startup writes a unique
probe under `meta/probes/` and verifies LIST, readback, conditional create,
update and tombstone semantics before opening listeners.

* `LEASE_TTL_S` defaults to 20 (15–60). Each process renews its random boot
  ID's heartbeat every TTL/6 on a separate transport. A released actor can be
  claimed immediately. After a crash, retries on the same contender must span
  a full local monotonic TTL with a fresh, unchanged heartbeat GET. A missing
  heartbeat fails closed. Expiry fences the process. There is no peer routing
  yet: a non-owner returns 503. Use the same TTL throughout the cluster.
  Failed releases retry independently with 5s attempts and up to 10s backoff.
  At 256 outstanding retries, another failed release stops lease renewal so
  peers can recover ownership.
* `GROUP_COMMIT_WINDOW_MS` defaults to 0 (0–20). Only the conditional PUT of
  `leader.json` commits a batch. Reads validate the generation, owner, epoch,
  schema and head against this record. Each delta costs two additional
  create-only PUTs: raw LTX and a SHA-256-bound link to its predecessor. The
  first batch is a snapshot. Recovery follows these links, never LIST order.
  [R2 limits concurrent writes per key](https://developers.cloudflare.com/r2/platform/limits/);
  explicit 429s get two bounded retries with backoff and jitter. Timeouts
  require [conditional reconciliation](https://developers.cloudflare.com/r2/api/s3/conditional-operations/).
  A lost response is successful only with positive evidence of that operation.
* Keep **both metadata and history** out of lifecycle expiry. Never delete
  manifests or heartbeat records. Back up the prefix independently. Logical
  `Publisher.DeleteAll` takes a token from `Publisher.Generation`; retry only
  with that same token. The next activation creates a fresh generation.
  Idempotency does not cross deletion. Old bytes and orphan uploads are
  retained indefinitely; physical erasure and compaction are not implemented.

### Current bounds

The command admits 256 resident actors, 128 outstanding requests per actor,
8 MiB per actor and 128 MiB total request/result/captured data, with a 5s
mailbox wait and 30s pending batch deadline. These are admission budgets, not
RSS limits. There are at most 16 simultaneous publications and four restores
per publisher. Each LTX object is limited to 16 MiB, metadata to 16 KiB, and
SQLite to 1 GiB per actor. Provide disk space for the working copies and WALs
in `TMPDIR`. There is no automatic eviction or disk quota management yet.
The publication and SQLite trackers each retain one checksum per database
page (2 MiB of checksums each at the actor limit).

Until compaction is available, each generation supports **65,536 published
batches including the baseline**. Further writes are rejected. Restore needs
one GET per LTX and one per link; long histories can take hours. The command
allows 6h for cold activation (`actor.Options.ActivationTimeout` defaults to
30s when embedding). A caller may time out while the shared restore continues;
retry with backoff. Shutdown allows 30s for pending activations to drain.

## Embedding

See [`counter()`](cmd/godo/main.go) for an `actor.Registry`. A namespace
provides ordered SQL migrations and named handlers. Keep the registry
immutable. Empty generations start at schema zero. Until the first mutation
commits, reads preview the migrations in a transaction that rolls back;
keep initialization deterministic. Use `turn.SQL` only during the handler,
for CPU and local SQLite work. The runtime owns transactions and the `_do_`
tables. A handler error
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
only committed history on activation. Use `durable.Open` as in
[`cmd/godo`](cmd/godo/main.go), watch `Publisher.Done()` and close the manager
before the publisher. `actor.NewVolatile` provides an in-memory alternative
for local testing. See the [design](go-durable-objects-proposal.md) for the
deployment roadmap.
