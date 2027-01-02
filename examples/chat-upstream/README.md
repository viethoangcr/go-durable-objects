# Beacon upstream · Node service calling godo

A stateless TypeScript and Node 24 upstream service in front of the
[Beacon chat demo](../chat/README.md). Putting a stateless upstream in front of
`godo` keeps the actor server private (holding no user-facing ports or public
routes) while the edge service owns HTTP and WebSocket translation, retries, and
future authentication and rate limits. The browser still speaks `/v1/actors/chatroom/{room}/ws`:
stream frames (`subscribe`, `ping`, `attach`, `ephemeral.broadcast`) proxy over
one `godo` WebSocket per browser connection, while `invoke send_message` calls
`godo`'s HTTP API with the same `Idempotency-Key` and payload bytes.

Transient failures (`429`, `502`, `503`, `504` and network errors) are retried
with exponential backoff and the identical request so an ambiguous commit can
be replayed safely. Exhausted retries and other backend failures close the
browser socket with `1013`, so Beacon reconnects and resends its pending
message. Fatal rejections (`400`, `404`, `409`, `413`) close with `1008`. The
service has no npm dependencies, is stateless, and can run multiple replicas.

## Run locally

Requires **Go 1.27+**, a C compiler (CGO), and **Node 24+**:

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo -local
```

In a second terminal:

```sh
node examples/chat-upstream/server.ts
```

Open **[the harbor](http://127.0.0.1:8081/chat/?room=harbor)** in two browser
windows. Environment variables: `GODO_URL` (default `http://127.0.0.1:8080`),
`HOST` (`127.0.0.1`), `PORT` (`8081`), and `CHAT_DIR` (default: the `../chat/`
directory next to the service).

Run the service tests (fake godo, no Go server needed):

```sh
node --test examples/chat-upstream/server.test.ts
```

## Kubernetes

Build from the repository root and deploy alongside `deploy/multi.yaml` (or
`deploy/single.yaml`) in the same namespace:

```sh
docker build -f examples/chat-upstream/Dockerfile -t godo-chat-upstream .
# Push to your registry (or run `kind load docker-image godo-chat-upstream` for local kind)
kubectl apply -f deploy/chat-upstream.yaml
kubectl port-forward svc/chat-upstream 8081:80
```

Open `http://127.0.0.1:8081/chat/?room=harbor`. The Deployment runs two
stateless replicas and reaches godo at `http://godo:8080`; no R2 credentials
are mounted in this service. The chat API is unauthenticated; expose it only
through a trusted gateway that enforces identity and room access.
