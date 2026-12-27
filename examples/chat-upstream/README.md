# Beacon upstream · Node service calling godo

A TypeScript/Node 24 upstream service for the Beacon chat client. The browser
still speaks the same WebSocket protocol at `/v1/actors/chatroom/{room}/ws`,
but the service implements the endpoints itself and calls godo as its backend:
stream frames (`subscribe`, `ping`, `attach`, `ephemeral.broadcast`) are
proxied over one godo WebSocket per browser connection, while `invoke
send_message` is decoded and sent to godo's HTTP API with the same
`Idempotency-Key` and payload bytes.

[`chatroom.ts`](chatroom.ts) is a typed facade for the `chatroom` actor. It makes
all calls and connections through the shared
[TypeScript client](../../client/ts/godo.ts).
Transient failures (`408`, `429`, `502`, `503`, `504` and network errors) are
retried for up to 30 seconds with exponential backoff and the identical request,
so an ambiguous commit can be replayed safely. The browser owns the cursor, so
the service relays stream frames instead of reconnecting for it. Exhausted
retries close the browser socket with `1013` so Beacon reconnects and resends its
pending message; fatal rejections (`400`, `404`, `409`, `413`) close with `1008`.
The service has no npm dependencies, is stateless, and can run multiple replicas.

## Run locally

With Go 1.27.5 and a C compiler:

```sh
CGO_ENABLED=1 go run ./cmd/godo -local
```

In another terminal:

```sh
node examples/chat-upstream/server.ts
```

Open **[the harbor](http://127.0.0.1:8081/chat/?room=harbor)** in two browser
windows. `GODO_URL` defaults to `http://127.0.0.1:8080`; `HOST` defaults to
`127.0.0.1` and `PORT` to `8081`.

Run the service tests (fake godo, no Go server needed):

```sh
node --test examples/chat-upstream/server.test.ts
```

## Kubernetes

Build from the repository root and deploy alongside `deploy/multi.yaml` (or
`deploy/single.yaml`) in the same namespace:

```sh
docker build -f examples/chat-upstream/Dockerfile -t godo-chat-upstream .
kubectl apply -f deploy/chat-upstream.yaml
kubectl port-forward svc/chat-upstream 8081:80
```

Open `http://127.0.0.1:8081/chat/?room=harbor`. The Deployment runs two
stateless replicas and reaches godo at `http://godo:8080`; no R2 credentials
are mounted in this service. The chat API is unauthenticated; expose it only
through a trusted gateway that enforces identity and room access.
