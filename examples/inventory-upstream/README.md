# Inventory upstream: a stateless Node service in front of private actors

A first deployment has two services:

| | [`inventory`](../inventory/README.md) (Go) | `inventory-upstream` (Node) |
| --- | --- | --- |
| Owns | Actor definition, migrations, SQLite state | Public routes, authentication, tenant and item authorization, input validation |
| Address | Private | Public |
| Storage credentials | Yes | Never |
| State | Object storage | None; run any number of replicas |

It has no npm dependencies and calls the backend with plain `fetch` and
`WebSocket`, following the checklist in
[write your own client](../../docs/guides/clients.md#write-your-own-client).

| File | What you change |
| --- | --- |
| [`server.ts`](server.ts) | Routes, identity, authorization and the fixed backend methods |
| [`events.ts`](events.ts) | Optional event stream; delete it and its route if you only need HTTP |
| [`server.test.ts`](server.test.ts) | Runs both services with lost replies, conflicts and restarts |
| [`compose.yaml`](compose.yaml) | Both services on a durable store |

## Run locally

State is lost when the backend stops. From the repository root, with Go, a C
compiler and Node 24.2 or newer:

```sh
CGO_ENABLED=1 go run ./examples/inventory -local
```

In a second terminal:

```sh
export DEV_IDENTITIES='{"dev-alice":{"user":"alice","tenants":{"acme":["widget"]}}}'
node examples/inventory-upstream/server.ts
```

Add stock with the operator method, which only the private address offers. Then
reserve and read through the upstream:

```sh
curl -H 'Idempotency-Key: restock-1' -d '{"quantity":10}' http://127.0.0.1:8080/v1/actors/inventory/acme%3Awidget/restock
# {"available":10}

curl -H 'Authorization: Bearer dev-alice' -H 'X-Tenant: acme' -H 'Idempotency-Key: order-1' \
  -d '{"quantity":3}' http://127.0.0.1:8081/items/widget/reservations
# {"outcome":"reserved","available":7,"reservation_id":1}
curl -H 'Authorization: Bearer dev-alice' -H 'X-Tenant: acme' http://127.0.0.1:8081/items/widget
# {"available":7}
```

| Variable | Default | |
| --- | --- | --- |
| `GODO_URL` | `http://127.0.0.1:8080` | Private backend address. Operators set it; requests cannot |
| `DEV_IDENTITIES` | required | Sample tokens, **for development only** |
| `HOST`, `PORT` | `127.0.0.1`, `8081` | Public listener |
| `REQUEST_BUDGET_MS` | `10000` | Total time for the attempts of one call |

## Run with durable storage

Copy both directories side by side and make the Go service its own module, as in
[Start a module](../inventory/README.md#start-a-module). The image build needs
only that module: `go.mod`, `go.sum` and your source.

```sh
export BUCKET_URL=s3://my-bucket/inventory # a prefix no other deployment uses
export AWS_REGION=... AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
cd inventory-upstream && docker compose up --build --wait
```

Compose refuses to start without `BUCKET_URL`. For R2, set the `R2_*` variables
instead ([storage](../../docs/guides/storage.md)); for Azure Blob, add the
`AZURE_STORAGE_*` env vars to `compose.yaml`. The upstream starts once the
backend reports `/ready`, which includes its storage probe. Only the upstream has a
published port. To add stock, call the operator method from the private network:

```sh
docker compose exec upstream node -e 'fetch(process.env.GODO_URL + "/v1/actors/inventory/acme%3Awidget/restock", {
  method: "POST", headers: { "Idempotency-Key": "restock-1" }, body: `{"quantity":10}` }).then((r) => console.log(r.status))'
```

To try this checkout without a cloud account, run
`./scripts/test-inventory-compose.sh` from the repository root. It adds a local S3
server with [`compose.test.yaml`](compose.test.yaml).

Run **one** backend replica: this service is single-node. Scale the upstream
freely; it needs no sticky sessions.

## Public API

Every item route needs `Authorization: Bearer <token>` and `X-Tenant`.
`GET /healthz` is open.

| Route | Backend method | Success |
| --- | --- | --- |
| `GET /healthz` | none | 200 with `{}` |
| `POST /items/{id}/reservations` with `Idempotency-Key` | `reserve` | 200 with an `outcome` |
| `GET /items/{id}` | `get` | 200 with `available` |
| `GET /items/{id}/events` with optional `Last-Event-ID` | WebSocket `stock` events | Server-sent events |

`outcome` is `reserved` or `out_of_stock`. Both are final answers that a repeat
of the request returns again. Failures are different:

| Status | `error` | The caller should |
| --- | --- | --- |
| 504 | `outcome_unknown` | Retry with the **same** key and quantity. The reservation may exist |
| 503 | `unavailable` | Retry later. Nothing was applied by this request |
| 409 | `idempotency_conflict` | Stop. The key belongs to another request |
| 409 | `cursor_reset` | Read the item again and follow from `0` |
| 502 | `backend_error` | Stop and alert |
| 404, 405 | `not_found`, `method_not_allowed` | Fix the path or method |
| 400, 401, 403, 413 | | Fix the request. The backend was not called |

### Who keeps what

The upstream keeps nothing between requests, so losing a replica loses no work.

- **Pending operations: the caller.** It creates the operation ID, stores it with
  the item and quantity before sending, and repeats the same request until it gets
  an answer. Any replica can finish what another started.
- **Cursors: the caller.** Each event has an `id`. Store the last one applied and
  send it as `Last-Event-ID` to any replica.
- **Results: the actor.** It commits the stock change, the reply and the event in
  one transaction.

If a caller cannot store its operations, the upstream needs its own database for
them. The backend stays the same.

### How requests are mapped

- **Actor ID:** `{tenant}:{item}`. The tenant must be one the verified identity
  belongs to, and both parts must match a strict pattern. `X-Tenant` only selects
  among the caller's own tenants.
- **Method:** each route has one fixed method. Actor paths, method names and
  backend URLs are never taken from a request.
- **Key:** `reserve:{user}:{operation ID}`, inside the actor's own scope. Two
  users with the same ID cannot see or block each other's operation.
- **Bytes:** the validated body is serialized again as `{"quantity":n}`. This must
  never change for `reserve`, or a retry across an upgrade would conflict. See
  [changing the contract](../../docs/guides/operation-contract.md#changing-the-contract).

## Before production

- **Keep the backend private.** Anyone who can reach it can call every method,
  including `restock`, for every tenant. Allow only the upstream with a network
  policy, and do not publish its ports, including `/metrics`. Compose relies on its
  private network; to authenticate and encrypt this hop as well, see
  [transports and auth](../../docs/guides/transports-and-auth.md).
- **Replace the sample identity.** `DEV_IDENTITIES` holds plain, permanent tokens.
  Have `authenticate` verify a session or a signed token from your identity
  provider, and load tenants and items from there. Serve the upstream over TLS.
- **Limit event streams.** Access is checked when a stream opens. End streams when
  the credential expires, and limit how many each user can open.

A handler never calls the network. For an effect outside the actor that must
happen, such as a payment, write an outbox row in the same transaction and send it
outside the turn.

## Add an operation

`TestAddOperation` in
[`actor_test.go`](../inventory/internal/actors/inventory/actor_test.go) shows the Go
part of this example: `release`, which releases a reservation and returns its
stock.

1. **`actor.go`:** add `migrations/003_released.sql`, embed it and append it to
   `migrations`. Write the handler, and add
   `"release": {RequireDurable: true, Handle: release}` to `Methods`. `main.go`
   registers the whole definition, so it does not change.
2. **`actor_test.go`:** cover the result, its replay and each rejection.
3. **`contract/`:** add the operation and a fixture.
4. **`server.ts`:** add the route, its authorization and validation, and `release`
   to the methods `invoke` accepts. Prefix its keys with `release:`.

Deploy the backend first. An older one answers a new method with 404.

## Test

```sh
node --test examples/inventory-upstream/server.test.ts # needs Go and a C compiler
./scripts/test-inventory-compose.sh                    # needs Docker
```

The first starts the real Go service on an in-memory S3 server, kills an upstream
that is waiting for a committed reply, finishes the operation through another one,
and restarts the backend.
