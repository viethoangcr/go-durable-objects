# Go Durable Objects

`godo` is a Go runtime and server for durable objects (actors). Durable actors
own an isolated SQLite database with ordered, idempotent mutations, resumable
event streams, optional write-behind with manual sync, and alarms persisted to
object storage (Cloudflare R2, Amazon S3, or Azure Blob). Namespaces can also
opt into ephemeral mode (local disk SQLite or pure RAM with configurable
`IdleTTL`, zero object-storage streaming, and server-side `EmitEphemeral`). The
same runtime is exposed over HTTP, gRPC and WebSocket and ships with runnable
browser and agent examples.

## Motivation

Cloudflare Durable Objects inspired this project, but we wanted a simpler
version: actors backed by SQLite whose durable state and coordination depend
only on object storage, with no extra database or broker to operate. That
keeps the system easy to scale horizontally. `godo` can run together with the
bundled examples as a complete service, or be used as a dependency on
infrastructure behind other services that own the API and business logic, as
shown by the [Node upstream example](examples/chat-upstream/README.md).

## Quick start

Requires Go 1.27 or newer and a C compiler. The minimum follows the
[Go version policy](docs/reference/compatibility.md#minimum-go-version).
A `protoc` toolchain is only needed when regenerating the protocol contract.

```sh
CGO_ENABLED=1 go run ./cmd/godo -local
```

`-local` uses a volatile in-memory publisher and binds loopback. Stopping the
process loses all state. Leave it running and try one of the examples below.

### Beacon · browser chat

Open [Beacon](http://127.0.0.1:8080/chat/) in two browser windows to chat.
Messages use resumable streams, so a disconnected client catches up and
retries pending sends with the same idempotency key. See the
[chat guide](examples/chat/README.md) for the disconnect/replay exercise and
the three-worker Chromium test. The
[Node upstream example](examples/chat-upstream/README.md) serves the same
client from a stateless service that calls `godo` over HTTP and WebSocket.

### Folio · collaborative Markdown

Open [Folio](http://127.0.0.1:8080/editor/) to co-edit Markdown. Try a sample
request, post it, then review the local agent's changes and apply them. See
the [editor guide](examples/editor/README.md) for the agent API, conflict
recovery and the three-worker owner-loss test.

### ACP · agent sessions

Run `go run ./examples/agents/cmd/acp -demo` against the local server to
watch two agent sessions exchange a message and replay the recipient's
transcript. See the
[ACP guide](examples/agents/README.md) for stdio clients, cancellation,
optional external runners and the three-worker sender crash test.

### Counter · HTTP and idempotency

Start the local server, then send a request and a read:

```sh
curl -X POST -H 'Idempotency-Key: first' http://127.0.0.1:8080/v1/actors/counter/demo/increment
curl -X POST http://127.0.0.1:8080/v1/actors/counter/demo/get
```

Repeat the first request with the same key to replay the original result
without applying the increment twice.

## API overview

* **HTTP**: `http://127.0.0.1:8080` accepts raw payload bytes at
  `/v1/actors/{namespace}/{id}/{method}` and optional `X-Request-Timeout-Ms`
  and `X-Actor-Sync: true` (force durable CAS flush in write-behind namespaces)
  headers.
* **gRPC**: plaintext [`ActorService.Invoke`](proto/actor/v1/actor.proto) and
  bidirectional `ActorService.Stream` on `127.0.0.1:9090`. Public and peer
  unary gRPC allow 8 MiB per serialized message, including the envelope and
  metadata. A Go client receiving more than 4 MiB must set
  `grpc.MaxCallRecvMsgSize(actor.DefaultMaxBytes)`. The actor's combined
  budget for requests, results and captured changes still applies.
* **WebSocket**: `GET /v1/actors/chatroom/{room}/ws` for subscriptions,
  ephemeral broadcasts and streamed invocations. See
  [resumable streams](docs/guides/streams.md) for the frame contract and reconnect
  rules.

The [Go client](docs/guides/clients.md) handles retries, unknown outcomes and stream
cursors, and needs no CGO. The same guide shows how to write one in other languages.

The `godo` command accepts every caller on plaintext ports, so keep it behind
trusted infrastructure. Services that embed `godo` can add TLS and
[authorization hooks](docs/guides/transports-and-auth.md).

Mutations require a key that is unique within the actor. Reusing a key for a
different request returns HTTP 409 / gRPC `AlreadyExists`; retry an unknown
outcome with the identical request and key. Admission overload returns HTTP
429 / gRPC `ResourceExhausted`. See
[embedding](docs/guides/embedding.md#idempotency-and-errors) for the full semantics.

## Persistence and deployment

### Cloudflare R2

Set `BUCKET_URL=r2://bucket-name/cluster`, `R2_ENDPOINT` and the
`R2_ACCESS_KEY_ID` / `R2_SECRET_ACCESS_KEY` credentials, then run
`CGO_ENABLED=1 go run ./cmd/godo` without flags. The runtime verifies the
bucket before opening listeners and stores actors under an exclusive cluster
prefix.

See [storage and recovery](docs/guides/storage.md) for R2, S3 and Azure Blob
setup, leases, group commit, v2 binary journal, offline `doctl export`,
point-in-time retention, compaction, admission bounds and the working-copy disk
cache. Export a past or current actor state offline with:

```sh
go build -o doctl ./cmd/doctl
./doctl export counter demo -o latest.sqlite
./doctl export counter demo --at-txid 2 -o first.sqlite
```

### Kubernetes

[`deploy/single.yaml`](deploy/single.yaml) runs a standalone `Recreate`
deployment. [`deploy/multi.yaml`](deploy/multi.yaml) runs three replicas with
peer routing, mTLS handoff and `POD_IP` discovery. Both expect a `godo-r2`
Secret with the R2 settings; multi-replica also requires a `godo-peer` TLS
Secret. See [Kubernetes deployment](docs/guides/kubernetes.md) for secrets, network
policy, routing, leases and graceful shutdown.

[Operations](docs/operations/operations.md) covers rollout gates, alarms, telemetry and
incident response. For workload-specific presets, eviction policy selection and
concurrency tuning, see [setup and tuning](docs/guides/tuning.md).
[Testing and verification](docs/guides/testing.md) documents the
R2, integration, rollback, kind failure, and cloud latency benchmark suites.

### Alarms and operations

With `ALARMS_ENABLED=1`, the counter example supports `set_alarm`,
`get_alarm` and `delete_alarm` through HTTP or gRPC. Delivery is at least
once, so external effects should use durable business IDs and recipient
deduplication. See [operations](docs/operations/operations.md) for rollout order,
retry bounds and repair behavior.

## Embedding

To start a service in your own repository, copy the
[starter application](docs/guides/starter.md).

To learn the parts, read the [inventory quick start](examples/inventory/README.md),
which shows how to copy the inventory example into its own Go module with custom
migrations, methods and tests, then put a
[stateless Node upstream](examples/inventory-upstream/README.md) in front of it. See
[embedding](docs/guides/embedding.md) for handler rules, transactions, `AfterCommit`
effects and the explicit `actor.Publisher` contract. `durable.Open` connects
object storage; `actor.NewVolatile` is the in-memory alternative. The
[`godotest`](docs/guides/testing.md#test-your-own-actors) package tests your
actors without a network or cloud account.
[Transports, authorization and observability](docs/guides/transports-and-auth.md)
shows how to mount it on your own HTTP and gRPC servers, authorize callers and
use your own logger, metrics and tracer; a
[runnable example](example_transports_test.go) covers both servers.
API documentation is on
[pkg.go.dev](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects).
[Compatibility](docs/reference/compatibility.md) lists the packages you can rely
on and what each version number promises. To change versions, follow
[upgrading](docs/guides/upgrading.md), which also covers
[troubleshooting](docs/guides/upgrading.md#troubleshooting).

## Development

```sh
./scripts/proto.sh                       # regenerate protobuf code after editing proto/
./scripts/run-validation.sh --suite fast # <15s offline lint + -short -race inner loop
./scripts/verify.sh                      # formatting, tidy, proto, vet, staticcheck, revive, race coverage, build
./scripts/coverage.sh                    # race tests with the 60% statement coverage baseline
./scripts/verify.sh vuln                 # dependency vulnerability scan
```

Additional suites are described in [testing](docs/guides/testing.md):

* `./scripts/test-r2.sh` exercises the signed adapter against a temporary
  Miniflare bucket.
* `./scripts/test-integration.sh` runs the testcontainers S3Mock suites for
  legacy and PITR formats.
* `./scripts/test-consumer.sh` builds, tests and runs the inventory example as
  an independent Go module.
* `./scripts/test-inventory-compose.sh` runs the inventory service behind its Node
  upstream with Docker Compose.
* `./scripts/test-starter.sh module|compose|kind` copies the starter application out
  of the repository and tests it there.
* `./scripts/test-rollback.sh` verifies reopening a bucket after a canary.
* `./scripts/test-kind.sh single|multi|mixed|rolling` runs the Kubernetes
  failure suites without cloud credentials.

## Repository layout

The root is the published library module. `cmd/godo`, `examples`, `integration`
and `tools` are separate modules that keep their dependencies out of it.
`go.work` joins all but `tools`, so commands run from the root. `./...` still
stops at module boundaries: name the others, such as `./examples/...`.

| Path | Contents |
| --- | --- |
| [`cmd/godo`](cmd/godo/main.go) | Server, examples and Kubernetes entrypoint |
| [`cmd/doctl`](cmd/doctl/main.go) | Offline read-only object-storage export CLI |
| [`examples/agents/cmd/acp`](examples/agents/cmd/acp/main.go) | ACP bridge example |
| [`actor`](actor) | Actor runtime, registry, turns, streams and alarms |
| [`durable`](durable) | Object-storage publisher (R2/S3/Azure), recovery, compaction and retention |
| [`examples`](examples) | Runnable Beacon, Folio, ACP, upstream and embedding examples |
| [`proto`](proto) | HTTP/gRPC protocol contract |
| [`deploy`](deploy) | Kubernetes manifests |
| [`docs`](docs) | Design, operations and subsystem guides |

## Documentation

See the [documentation index](docs/README.md) for the complete map:

* [Architecture overview](docs/architecture.md)
* [Implicit state machines](docs/reference/state-machines.md)
* [Configuration & environment variables](docs/reference/configuration.md)
* [Compatibility](docs/reference/compatibility.md) and [upgrading](docs/guides/upgrading.md)
* [Setup, configuration & eviction tuning guide](docs/guides/tuning.md)
* [3-pod `s3_same_region` optimization & profiling report](docs/reference/performance-benchmarks.md)
* [Evolution (`v1 → v2 → v3`), `workerd` comparison & benchmarks](docs/reference/evolution-v1-to-v3.md)
* [Object storage and recovery (R2, S3, Azure)](docs/guides/storage.md)
* [Resumable streams](docs/guides/streams.md)
* [Operation contract for upstream callers](docs/guides/operation-contract.md)
* [Kubernetes deployment](docs/guides/kubernetes.md)
* [Operations and alarms](docs/operations/operations.md)
* [Embedding](docs/guides/embedding.md)
* [Transports, authorization and observability](docs/guides/transports-and-auth.md)
* [Testing and verification](docs/guides/testing.md)
* [Ephemeral actors, `EmitEphemeral`, `EphemeralKV` & write-behind manual sync RFC](docs/rfcs/ephemeral-actors.md)
* [Idle-actor eviction policies & selection guide](docs/rfcs/eviction-policies-comparison.md)
* [Engineering playbooks](docs/playbooks/review-checklist.md)
