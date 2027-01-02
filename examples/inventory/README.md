# Inventory: embed godo in your own module

A minimal durable-actor service built on `godo` (one isolated SQLite database
per item SKU, addressed by `/v1/actors/<namespace>/<actor-id>/<method>`). It
uses only the public `godo`, `actor` and `godotest` packages: no fork,
godo `internal/` imports, `protoc` or demo assets.

| File | What you change |
| --- | --- |
| [`actor.go`](internal/actors/inventory/actor.go) | Methods and the list of migrations |
| [`migrations/`](internal/actors/inventory/migrations) | One SQL file per schema change |
| [`main.go`](main.go) | Flags and namespace registration |
| [`Dockerfile`](Dockerfile) | Image built from this module alone |
| [`actor_test.go`](internal/actors/inventory/actor_test.go) | [`godotest`](../../docs/guides/testing.md#test-your-own-actors) tests: errors, replay, rollback, isolation, events and migration |
| [`contract/`](contract) | [Operation contract](../../docs/guides/operation-contract.md) and fixtures for upstream callers |
| [`contract_test.go`](internal/actors/inventory/contract_test.go) | Runs the fixtures over HTTP and gRPC |
| [`client_test.go`](internal/actors/inventory/client_test.go) | Runs them through the Go [client](../../docs/guides/clients.md), with lost replies, overload and disconnects |
| [`testbucket/`](testbucket) | In-memory S3 server for tests that restart the service |

`internal/actors/inventory` is one
[actor package](../../docs/guides/embedding.md#lay-out-an-actor-package).

## Start a module

Requires Go 1.27 or newer, `CGO_ENABLED=1` and a C compiler. SQLite is
compiled in, so a build without CGO fails.

```sh
mkdir inventory && cd inventory
# Copy main.go, Dockerfile, contract/, internal/ and testbucket/ from this directory, then:
grep -rl examples/inventory --include='*.go' . | xargs perl -pi \
  -e 's#github.com/viethoangcr/go-durable-objects/examples/inventory#example.com/inventory#g'
go mod init example.com/inventory
go get github.com/viethoangcr/go-durable-objects@<version>
go mod tidy
CGO_ENABLED=1 go test -race ./...
CGO_ENABLED=1 go run . -local
```

`<version>` is a [release tag](https://github.com/viethoangcr/go-durable-objects/tags)
such as `v0.1.0`. For an unreleased commit, use a full commit hash from `main`.
Avoid `@latest` and branch names in builds. `go.mod` records the exact version.

```sh
curl -H 'Idempotency-Key: restock-1' -d '{"quantity":10}' http://127.0.0.1:8080/v1/actors/inventory/widget/restock
# {"available":10}
curl -H 'Idempotency-Key: order-1' -d '{"quantity":3}' http://127.0.0.1:8080/v1/actors/inventory/widget/reserve
# {"outcome":"reserved","available":7,"reservation_id":1}
curl -X POST http://127.0.0.1:8080/v1/actors/inventory/widget/get
# {"available":7}
```

Repeat the `order-1` request: it returns the same reservation and takes no more
stock. `-local` loses all state on exit. For durable state, drop the flag and
set `BUCKET_URL` with a prefix no other deployment uses, plus the credentials in
[storage](../../docs/guides/storage.md). In durable mode, `CACHE_DIR` sets a
directory for working copies. godo **deletes it at every start**, so give it a
directory of its own; the image uses `/tmp/cache`. Run one replica: this
example does not set
[`Config.Cluster`](../../docs/guides/embedding.md#reusable-application-lifecycle-root-package-godo).
It also sets no `Config.Auth`, so keep the listener private or add
[TLS and authorization](../../docs/guides/transports-and-auth.md).

To serve users, put a service such as the
[Node upstream](../inventory-upstream/README.md) in front of it. That guide also
covers the image, a Compose deployment and adding an operation.

## Upgrade

```sh
go list -m -versions github.com/viethoangcr/go-durable-objects
go get github.com/viethoangcr/go-durable-objects@<new-version>
go mod tidy
CGO_ENABLED=1 go test -race ./...
```

Read [upgrading](../../docs/guides/upgrading.md) and the release notes first; APIs can
change between v0 minor versions. To
change your own schema, append a migration and never edit a deployed one. Older
builds cannot open an actor once a newer migration has been committed to it.

## Rules the handlers rely on

- **Transaction:** a handler runs in one SQLite transaction. Returning an error
  rolls back everything, including the idempotency key, so the same request can
  succeed later. Never do network or file I/O in a handler.
- **Replay:** keys are scoped to one actor generation. The same key and
  identical request returns the stored response without running the handler. A
  different request under that key fails with `actor.ErrConflict` (HTTP 409).
  Keys are kept for at least 24 hours, so a later retry can reserve twice. See
  [how long to keep keys](../../docs/guides/embedding.md#how-long-to-keep-keys).
- **Expected rejections:** return them as a result, not an error. Running out of
  stock commits `"outcome":"out_of_stock"`, so a retry replays that answer.
- **After commit:** `turn.AfterCommit` is best effort: it can be lost in a crash
  and does not run on replay. If delivery matters, insert an outbox row in the
  same transaction and send it from outside the turn.

See [embedding](../../docs/guides/embedding.md) for the details, and
[`durable.Open`](../../durable/example_test.go) to wire the manager, lease loss
and shutdown yourself.

`./scripts/test-consumer.sh` runs this directory as an independent module.
