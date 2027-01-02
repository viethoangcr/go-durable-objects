# starter-app

Durable actors behind a stateless public API, built on
[godo](https://github.com/viethoangcr/go-durable-objects).

| Path | What you change |
| --- | --- |
| [`internal/actors/counter`](internal/actors/counter/actor.go) | Actor definition: methods, tests and SQL [migrations](internal/actors/counter/migrations) |
| [`cmd/server`](cmd/server/main.go) | Private server: registers the actors. Holds storage credentials |
| [`cmd/upstream`](cmd/upstream/main.go) | Public API: routes, authentication, validation. Keeps no state |
| [`Dockerfile`](Dockerfile), [`compose.yaml`](compose.yaml) | Both images, and a one-machine deployment |
| [`deploy/`](deploy/README.md) | Kubernetes or [Docker Swarm](deploy/swarm/README.md): one server or a cluster, rollout, recovery and export |

The two services build, deploy and scale separately. The upstream can be written
in any language: see the
[Node version](https://github.com/viethoangcr/go-durable-objects/tree/main/examples/inventory-upstream).

## Quick start

Requires Go 1.27 or newer and a C compiler, because SQLite is compiled in.
*(If browsing this folder inside the `godo` repository, follow the
[starter guide](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/guides/starter.md)
to copy it and rename `go.mod.tmpl` to `go.mod` first.)*

```sh
go mod tidy                        # once: writes go.sum. Commit it
CGO_ENABLED=1 go test -race ./...
CGO_ENABLED=1 go run ./cmd/server -local
```

`-local` keeps state in memory and loses it on exit. In a second terminal:

```sh
API_TOKENS='{"dev-token":"acme"}' go run ./cmd/upstream
```

```sh
curl -H 'Authorization: Bearer dev-token' -H 'Idempotency-Key: op-1' \
  -d '{"amount":3}' http://127.0.0.1:8081/counters/visits/add
# {"value":3,"changes":1}
curl -H 'Authorization: Bearer dev-token' http://127.0.0.1:8081/counters/visits
# {"value":3,"changes":1}
```

Repeat the first request: it returns the same result and adds nothing.

### With containers

Add a local S3 server to run without a cloud account. State survives a restart of
the server, but not the removal of the storage container:

```sh
export BUCKET_URL=unused # replaced by compose.local.yaml
docker compose -f compose.yaml -f compose.local.yaml up --build --wait
```

For real storage, set `BUCKET_URL` and its credentials, and leave out
`compose.local.yaml`. Only the upstream has a published port.

## Configuration

Server:

| Setting | Default | |
| --- | --- | --- |
| `-local` | off | Development only. Refuses `BUCKET_URL` and other durable-only settings |
| `-http`, `-health` | `127.0.0.1:8080`, `127.0.0.1:7001` | The image listens on all interfaces. `-health` serves `/ready` and `/metrics` |
| `BUCKET_URL` | required | `r2://` or `s3://` then `bucket/prefix`, or `az://` then `container/prefix`. Give each deployment its own prefix |
| `R2_*`, `AWS_*`, `AZURE_STORAGE_*` | | Credentials for that provider (`compose.yaml` forwards `AZURE_STORAGE_ACCOUNT` and `AZURE_STORAGE_KEY`; add `AZURE_STORAGE_SERVICE_ENDPOINT` / `AZURE_STORAGE_TOKEN` there if needed) |
| `CACHE_DIR` | temporary directory; `/tmp/cache` in the image | Working copies. When set, godo **deletes the directory at every start**, so use a directory of its own. Without it, godo puts each actor's working directory under the system temp directory and removes it when the actor closes; a crash can leave old `actor-*` directories behind |
| `POD_IP` | unset | Turns on clustering; peers use port 7000 and certificates in `/peer` |

Tuning variables such as `LEASE_TTL_S` are in the
[configuration reference](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/reference/configuration.md).

Upstream:

| Setting | Default | |
| --- | --- | --- |
| `-http` | `127.0.0.1:8081` | Public listener |
| `GODO_URL` | `http://127.0.0.1:8080` | Private server address |
| `API_TOKENS` | required | JSON object from bearer token to tenant. **A sample**: replace `authorize` with your identity provider |

## Public API

| Route | Success |
| --- | --- |
| `GET /healthz` | 200; no token needed |
| `POST /counters/{id}/add` with `Idempotency-Key` and `{"amount":n}` | 200 with `value` and `changes` |
| `GET /counters/{id}` | 200 with `value` and `changes` |

On 504 `outcome_unknown` the change may exist: repeat the **same** request and key
until it settles. On 503 nothing was applied. 409 means the key belongs to another
request.

## Make it yours

1. **Rename the actor.** Change `Namespace` in `internal/actors/counter` and the
   `namespace` constant in `cmd/upstream`, before you store any data.
2. **Add an operation.** Write a handler, add it to `Methods`, and test it. Then
   add a route in `cmd/upstream` that calls it. Deploy the server first: an older
   one answers a new method with 404.
3. **Change the schema.** Add a file to `migrations/`, embed it and append it to the
   `migrations` list in `actor.go`. Never edit or reorder one that has been deployed.
   Each actor migrates on its next write, and older builds cannot open it after that.
4. **Set `RequireDurable: true`** on methods that confirm something to a user.
5. **Add an actor.** Give it its own package in `internal/actors`, and register it in
   `cmd/server`.

A handler runs in one transaction and must not call the network. The
[embedding guide](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/guides/embedding.md)
has all the rules.

## Upgrade godo

```sh
go get github.com/viethoangcr/go-durable-objects@<version>
go mod tidy
CGO_ENABLED=1 go test -race ./...
```

Read [upgrading](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/guides/upgrading.md)
and the release notes first. They say what to change and which storage changes limit
a rollback.
