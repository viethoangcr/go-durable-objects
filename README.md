# Go Durable Objects (`godo`)

`godo` is a Go framework for building stateful services without operating a
central database, cache, message broker, or consensus cluster. You define actors
in Go, build your own server, and call it from any language.

Instead of storing every user's or room's data in one shared database, `godo`
gives each entity its own small **SQLite database** controlled by one
single-writer worker (**an actor**) at a time. Examples include a chat room, a
document, a shopping cart, or an AI agent session. All durable state, ownership
locks, and optional point-in-time history live in **object storage** (Cloudflare
R2, Amazon S3, or Azure Blob). Object storage is the only external service you
need.

## Why durable actors?

Inspired by Cloudflare Durable Objects, `godo` keeps state and coordination
simple:

- **One writer, no lock contention:** Requests to the same actor run one at a
  time inside normal SQLite transactions (**turns**). Local disk is just a
  disposable cache.
- **Safe retries:** Write requests carry an **idempotency key** so retrying a
  timed-out call replays the original result instead of applying it twice.
- **Real-time updates:** Clients subscribe to **resumable streams** (WebSocket
  or gRPC) and catch up from their last event cursor after a disconnect or pod
  restart.
- **Scheduled work:** Each durable actor can schedule an **alarm** that fires
  even if the actor is unloaded from memory.
- **Easy to adopt:** Embed `godo` directly in your Go service, or build a private
  actor server in Go and call it from any language.

Read [VISION.md](VISION.md) for the project's guiding principles and
[docs/architecture.md](docs/architecture.md) for how requests, leases, and
object storage fit together.

## Quick start

Requires **Go 1.27 or newer** and a C compiler (SQLite uses CGO). A `protoc`
toolchain is only needed when editing `proto/`.

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo -local
```

This is a demo server with sample actors. For your own app, copy the
[starter application](docs/guides/starter.md).

`-local` uses an in-memory store on `127.0.0.1` and loses all state when
stopped. Leave it running and try any of the bundled examples:

- **Counter (HTTP + idempotency):** Send a write with an `Idempotency-Key`,
  then read the value. Repeating the first command replays the saved result
  without incrementing twice.
  ```sh
  curl -X POST -H 'Idempotency-Key: first' http://127.0.0.1:8080/v1/actors/counter/demo/increment
  curl -X POST http://127.0.0.1:8080/v1/actors/counter/demo/get
  ```
- **Beacon (browser chat):** Open [http://127.0.0.1:8080/chat/](http://127.0.0.1:8080/chat/)
  in two tabs to see resumable WebSocket streams and offline retry. See the
  [chat guide](examples/chat/README.md) and the
  [Node upstream example](examples/chat-upstream/README.md).
- **Folio (collaborative Markdown):** Open [http://127.0.0.1:8080/editor/](http://127.0.0.1:8080/editor/)
  to co-edit Markdown with an automated agent. See the
  [editor guide](examples/editor/README.md).
- **ACP (agent sessions):** Run `go run ./examples/agents/cmd/acp -demo` to
  watch two agent sessions exchange a durable handoff. See the
  [ACP guide](examples/agents/README.md).
- **Matinee (seat booking with alarms):** Stop the demo server, then run
  `CGO_ENABLED=1 go run ./examples/booking -local` and open
  [http://127.0.0.1:8080](http://127.0.0.1:8080) in two tabs. See the
  [booking guide](examples/booking/README.md).
- **Scheduler (one-time and cron jobs):** Stop the demo server, then run
  `CGO_ENABLED=1 go run ./examples/scheduler -local`. See the
  [scheduler guide](examples/scheduler/README.md).

## API overview

Every actor is addressed by `(namespace, id)`. For example, namespace `counter`
and actor ID `demo`:

- **HTTP (`127.0.0.1:8080`):** `POST /v1/actors/{namespace}/{id}/{method}` with
  raw request bytes and optional `Idempotency-Key` / `X-Request-Timeout-Ms`
  headers.
- **gRPC (`127.0.0.1:9090`):** Plaintext [`ActorService.Invoke`](proto/actor/v1/actor.proto)
  and bidirectional `ActorService.Stream`. The maximum unary message is 8 MiB.
  Go gRPC callers that receive more than 4 MiB must set
  `grpc.MaxCallRecvMsgSize(actor.DefaultMaxBytes)`.
- **WebSocket (`127.0.0.1:8080`):** `GET /v1/actors/{namespace}/{id}/ws` for
  durable event replay, ephemeral broadcasts, and streamed calls. See
  [resumable streams](docs/guides/streams.md).

Use the CGO-free [Go client](docs/guides/clients.md) (or the same guide's
TypeScript/Python checklist) for safe retries and stream cursors.

> **Security:** The bundled server listens on plaintext, unauthenticated ports.
> Keep it behind a trusted network or authenticating upstream, or embed `godo`
> with TLS and [authorization hooks](docs/guides/transports-and-auth.md).

Mutations require a key unique within the actor's current generation (deleting
the actor starts a new generation). Reusing a key for different request bytes
returns HTTP `409` / gRPC `AlreadyExists`. Overload returns HTTP `429` / gRPC
`ResourceExhausted`. See
[idempotency and errors](docs/guides/embedding.md#idempotency-and-errors).

## Persistence, deployment, and alarms

- **Object storage (R2, S3, Azure Blob):** Set `BUCKET_URL` (for example,
  `r2://bucket-name/cluster`), `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, and
  `R2_SECRET_ACCESS_KEY`, then run `CGO_ENABLED=1 go run ./examples/cmd/godo`.
  See [storage and recovery](docs/guides/storage.md) for R2, S3, and Azure
  setup, leases, compaction, and optional point-in-time recovery. Point-in-time
  history is off by default (`PITR_WINDOW_DAYS=0`). Export any actor's SQLite
  file offline with the same storage environment variables and no running
  cluster:
  ```sh
  CGO_ENABLED=1 go build -o doctl ./cmd/doctl
  ./doctl export counter demo -o latest.sqlite
  ```
- **Kubernetes:** [`deploy/single.yaml`](deploy/single.yaml) runs one pod;
  [`deploy/multi.yaml`](deploy/multi.yaml) runs three pods with mTLS peer
  routing and automatic failover. See
  [Kubernetes deployment](docs/guides/kubernetes.md),
  [setup and tuning](docs/guides/tuning.md), and
  [operations](docs/operations/operations.md).
- **Alarms:** Set `ALARMS_ENABLED=1` to enable per-actor scheduled callbacks
  (at-least-once delivery). See [alarms](docs/guides/alarms.md).

## Build your own service

1. **Start from a template:** Copy the [starter application](docs/guides/starter.md)
   (complete with Docker, Compose, and Kubernetes manifests).
2. **Learn the moving parts:** Walk through the
   [inventory quick start](examples/inventory/README.md) and its
   [stateless Node upstream](examples/inventory-upstream/README.md). To write your
   business logic in another language, see the
   [generic state actor](examples/state/README.md).
3. **Go deeper:** Read [embedding `godo`](docs/guides/embedding.md),
   [schema design](docs/guides/schema-design.md),
   [transports & auth](docs/guides/transports-and-auth.md), and
   [testing with `godotest`](docs/guides/testing.md#test-your-own-actors).
   Browse the [Go API docs](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects),
   [compatibility](docs/reference/compatibility.md), and
   [upgrading](docs/guides/upgrading.md).

## Development and repository layout

```sh
./scripts/run-validation.sh --suite fast # ~1 min offline lint + -short -race loop
CGO_ENABLED=1 ./scripts/verify.sh        # format, tidy, proto, lint, race coverage, build
./scripts/proto.sh                       # regenerate protobuf code after editing proto/
./scripts/verify.sh vuln                 # dependency vulnerability scan
```

Additional R2, S3/Azure, consumer, starter, and Kubernetes (`kind`) suites are
documented in [testing and verification](docs/guides/testing.md).

The root module is the published library. `examples` (including the bundled
server), `integration`, and `tools` are separate Go modules (`go.work` joins
all except `tools`; `./...` stops at module boundaries).

| Path | Contents |
| --- | --- |
| [`actor`](actor) | Actor registry, turns, streams, alarms, HTTP/gRPC/WS server, auth hooks |
| [`durable`](durable) | Object-storage publisher (R2/S3/Azure), leases, compaction, PITR, export |
| [`client`](client) | CGO-free HTTP and WebSocket client |
| [`godotest`](godotest) | In-memory test library for your actors |
| [`cmd/doctl`](cmd/doctl/main.go) | Offline read-only SQLite export CLI |
| [`examples/cmd/godo`](examples/cmd/godo/main.go) | Bundled demo server and Kubernetes entrypoint |
| [`examples`](examples) | Beacon chat, Folio editor, ACP agents, inventory, upstreams, starter |
| [`proto`](proto) | gRPC service and message definitions |
| [`deploy`](deploy) | Kubernetes manifests (`single`, `multi`, `hpa`, `sticky-ingress`) |
| [`docs`](docs/README.md) | Full documentation index |

## Documentation

Start with the [documentation index](docs/README.md), or jump directly to:

- [Architecture overview](docs/architecture.md): mental model, concepts, and data flow
- [Starter application](docs/guides/starter.md) and [Embedding `godo`](docs/guides/embedding.md): build a custom service
- [Schema design](docs/guides/schema-design.md): SQLite tables, JSON columns, and safe migrations
- [Object storage and recovery](docs/guides/storage.md): R2, S3, Azure, leases, and `doctl export`
- [Configuration reference](docs/reference/configuration.md) and [Tuning](docs/guides/tuning.md): every env var and production preset
- [Kubernetes](docs/guides/kubernetes.md) and [Operations](docs/operations/operations.md): deploy, monitor, and handle incidents
- [Compatibility](docs/reference/compatibility.md) and [Upgrading](docs/guides/upgrading.md): version guarantees and migration steps
