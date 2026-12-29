# Transports, authorization and observability

By default the client ports are plaintext and accept every caller. This guide
covers mounting `godo` on servers you own, authorizing callers before a request
is admitted to an actor's turn queue, and sending logs, metrics and traces to
your own sinks. The compiled [example](../../example_transports_test.go) mounts
an HTTP mux and a gRPC server with unary and stream interceptors.

## Choose a transport

A listener starts only when its address or pre-bound listener is set in
`godo.ServerOptions`. With none set, the app binds no client or health port;
clustering still needs its peer listener.

| Mode | How | Who owns limits and TLS |
|---|---|---|
| Managed HTTP | `HTTPAddr` or `HTTPListener`, middleware in `HTTPWrap` | `ReadTimeout`, `WriteTimeout`, `ClientTLS` |
| Managed gRPC | `GRPCAddr` or `GRPCListener`, interceptors in `GRPCOptions` | `ClientTLS` |
| Your HTTP server | Mount `app.HTTPHandler()` at `/v1/actors/` | Your `http.Server` |
| Your gRPC server | `grpc.NewServer` with `app.GRPCOptions()`, then `app.RegisterGRPC(server)` | Your `grpc.Server` |
| In process | `app.Invoke(ctx, req)` | The caller |

- Mount after `Start` succeeds. `HTTPHandler` returns nil before that, and
  `http.ServeMux` panics on a nil handler. To build the mux earlier, call
  `app.HTTPHandler()` inside your handler on each request and answer 503 when it
  is nil. `Shutdown` first refuses new streams and disconnects open ones across
  `StreamDrainWindow` (default 5s) with `Unavailable` or close 1012. In a
  cluster this follows the cordon. A mounted handler still serves unary calls until
  actor admission closes, then answers 503 itself. Give `Shutdown` more time than
  `StreamDrainWindow`.
- `GRPCOptions` and `RegisterGRPC` return `godo.ErrNotStarted` before `Start`,
  and gRPC requires registration before the server starts serving.
- HTTP bodies are always capped at `Actor.Admission.MaxBytes`. gRPC enforces its
  message cap in the server, so pass `app.GRPCOptions()` to a server you own.
- `ServerOptions.RequestTimeout` caps unary HTTP and gRPC calls on managed and
  caller-owned servers, as well as auth hook calls on unary and stream
  transports. It never extends a client's shorter deadline. A mutation that
  times out may still commit; retry it with the same key and bytes. It cannot
  interrupt a stalled HTTP body, so also set `ReadTimeout` on an `http.Server`
  you own. Open streams themselves have no overall cap, but the first frame and
  its `Authorize` calls share a fixed 10s limit. A hook that exceeds it ends the
  stream with `Unavailable` or close 1012.
- On shutdown, call `app.Shutdown` first to drain turns and streams, then stop
  the servers you own.
- `actor.Server` offers the same handlers, `Auth` and `RequestTimeout` to code
  that uses `actor.NewManager` directly.

### TLS and proxies

Set `ServerOptions.ClientTLS` to serve both managed client listeners over TLS.
Add `ClientAuth: tls.RequireAndVerifyClientCert` and `ClientCAs` for client
certificates. Reload certificates without a restart through `GetCertificate` or
`GetConfigForClient`.

Behind a proxy that terminates TLS, `Credentials.TLS` and `RemoteAddr` describe
the proxy, not the client. Accept identity headers such as
`X-Forwarded-Client-Cert` only when all of these hold:

1. The listener is unreachable except through the proxy.
2. The proxy authenticates itself, for example with mTLS, and your hook checks it.
3. The proxy strips client-sent copies of those headers.

`godo` never interprets forwarding headers itself.

### Private diagnostics

`/ready`, `/metrics` and opt-in pprof live only on the health listener.
It is plaintext and ignores `Config.Auth`, so bind it to loopback or a private
network and never expose it through the client ingress.

## Authorize callers

`Config.Auth` has two hooks. Setting either one denies callers without an identity.

```go
cfg.Auth = actor.AuthOptions{
    Authenticate: func(ctx context.Context, c actor.Credentials) (actor.Identity, error) {
        claims, err := verifier.Verify(ctx, c.Header.Get("Authorization"))
        if err != nil {
            return actor.Identity{}, err // 401
        }
        return actor.Identity{Service: claims.Subject, Tenant: claims.Tenant, ExpiresAt: claims.Expiry}, nil
    },
    Authorize: func(ctx context.Context, id actor.Identity, op actor.Operation) error {
        if op.Namespace != "orders" || !strings.HasPrefix(op.ActorID, id.Tenant+":") {
            return actor.ErrForbidden
        }
        if op.Action == actor.ActionInvoke && !allowed[id.Service][op.Method] {
            return actor.ErrForbidden
        }
        if !limiter(id).Allow() {
            return actor.ErrOverloaded
        }
        return nil
    },
}
```

`Authenticate` runs once per unary call or stream. `Authorize` runs before a turn
is queued, for each of these:

| Transport | Actions |
|---|---|
| HTTP, unary gRPC | `invoke` |
| WebSocket | `connect` before the upgrade, then per frame |
| gRPC stream | Per frame; the first is `subscribe` |

Stream frames map to `subscribe` (with `Tag` and `Tags`), `invoke`, `attach`,
`broadcast` and `ping` (custom `StreamConfig.Ping` or unknown frame types also
map to `ping`). A `subscribe` frame carrying a non-empty `attachment` runs
**two** `Authorize` calls: `ActionSubscribe`, then `ActionAttach`. Default to
deny in your policy so new actions stay closed.

| Hook returns an error matching | HTTP and upgrade | gRPC | Open WebSocket |
|---|---|---|---|
| `actor.ErrUnauthenticated`, or any `Authenticate` error not listed here | 401 | `Unauthenticated` | Close 1008 |
| `actor.ErrForbidden`, or any `Authorize` error not listed here | 403 | `PermissionDenied` | Close 1008 |
| `actor.ErrOverloaded` (rate limited) | 429 | `ResourceExhausted` (unary adds trailer `overloaded: true`) | Close 1013 |
| `actor.ErrUnavailable` (verifier down) | 503 | Unary `Aborted`, stream `Unavailable` | Close 1012 |
| `context.DeadlineExceeded`, including `RequestTimeout` | 504 | Unary `DeadlineExceeded`, stream `Unavailable` | Close 1012 |
| `context.Canceled`, such as a caller disconnect | 408 | Unary `Canceled`, stream `Unavailable` | Close 1012 |

One refused frame ends its stream. Clients see a fixed message, never the hook's
error text. A panicking hook denies the operation like any other error, and the
runtime logs the panic's type and stack. Hooks run concurrently on the request path: cache keys, keep them
fast, honor `ctx` and return its error when it ends.

The last three rows count as `godo_rejections_total{reason="auth_unavailable"}`.
A caller cannot tell whether a hook or a turn timed out, so it follows the
[retry rules](operation-contract.md#retries) with the same key and bytes.

Check access in `Authorize`, not in method handlers. A handler that returns
`actor.ErrUnauthenticated` or `actor.ErrForbidden` rolls back its turn and the
caller sees a handler failure: 500 or `Internal`. When a denial depends on actor
state, return it as a [committed result](operation-contract.md#domain-rejections).

### Identity sources

- **Bearer JWT with JWKS:** verify signature, issuer, audience and expiry with
  your library, and let it refresh the key set in the background. Set `ExpiresAt`
  so open streams disconnect when the token expires (idle expiry closes with
  `Unavailable` / `1012`; a frame sent after expiry closes with
  `Unauthenticated` / `1008`).
- **Rotating shared secrets:** keep the accepted secrets in an `atomic.Pointer`
  and compare them in constant time. Accept old and new during rotation, then
  store the new one alone. No restart is needed. An open stream keeps its
  identity, so set `ExpiresAt` or recheck in `Authorize`.
- **mTLS:** read `Credentials.TLS.VerifiedChains`, which is set only when the
  listener verified the certificate, and map its SAN to a service.
- **Your middleware or interceptor:** verify there, attach the result with
  `actor.WithIdentity` and set only `Authorize`. On gRPC, install both a unary and
  a stream interceptor. The stream one must wrap the `ServerStream` so that
  `Context` returns the new context, as in the
  [example](../../example_transports_test.go).

### Service-to-service rules

- Identity comes only from verified credentials. Stream tags, attachments, the
  gRPC `metadata` field, payload fields and routing hints such as `x-actor-key`
  are chosen by the client.
- When an upstream acts for an end user, it authenticates as itself and sends a
  signed, short-lived token for the user. Do not pass a bare user or tenant header.
- Bind the tenant to the actor ID in `Authorize`. The key to compare is
  `Operation.ActorID`, not a tenant claimed in the payload.
- A handler that must record the actor of a change takes it from a payload the
  trusted upstream built. `IdentityFromContext` is for hooks and middleware: it
  does not follow a request forwarded to another replica.
- Keep trace IDs, tokens and timestamps out of the payload and the gRPC
  `metadata` field. Both are part of the
  [request fingerprint](operation-contract.md#retries), so a value that changes
  between attempts turns a retry into a conflict. Send them as HTTP headers or
  gRPC call metadata.

`Config.Auth` covers client traffic only. Forwarded calls, proxied streams and
handoff use the peer listener's mTLS after the first replica has authorized the
client, and alarms run internally. `App.Invoke` trusts its caller, so authorize
before calling it.

## Observability per runtime

`Config.Diagnostics` takes your sinks. Nil fields use the process defaults, and
the app never replaces a global.

| Field | Default |
|---|---|
| `Logger`, also used by the managed HTTP and health servers | `slog.Default()` |
| `MetricsRegisterer` | `prometheus.DefaultRegisterer` |
| `MetricsGatherer`, served at `/metrics` | `MetricsRegisterer` if it implements `prometheus.Gatherer`; `prometheus.DefaultGatherer` when both are nil. **Required** when `MetricsRegisterer` cannot gather (such as `WrapRegistererWith`) and the health listener is enabled (otherwise `godo.New` returns an error) |
| `TracerProvider`, `Propagator` | The OpenTelemetry globals |

Give each app in a process its own registry, or wrap a shared one with
`prometheus.WrapRegistererWith(prometheus.Labels{"runtime": "orders"}, reg)` and
set `MetricsGatherer` to the shared registry. Apps on the same registerer reuse
the collectors without an error, but their counters add up and their gauges
overwrite each other. Do not mix bare and wrapped registerers on one registry:
`Start` fails because the metric labels differ. Collectors stay registered after
shutdown.

Labels are fixed sets. They never hold actor IDs, tenants, payloads or
credentials; keep it that way in metrics you add from hooks.

### Tell upstream and backend problems apart

Measure the call in the upstream under its own metric name, with a counter for
retries and a gauge for calls in flight, then compare:

| Signal | Upstream | Backend |
|---|---|---|
| Latency | Your call histogram | `godo_operation_seconds{operation="invoke"}` |
| Retries | Your retry counter | `godo_idempotent_replays_total` |
| Saturation | Your in-flight gauge | `godo_rejections_total{reason="overloaded"}`, `godo_pending_bytes` |
| Refused callers | 401, 403 and 429 responses | `godo_rejections_total{reason=...}` (`unauthenticated`, `forbidden`, `rate_limited`, `auth_unavailable`, `overloaded`; `Authorize` returning `ErrOverloaded` increments `rate_limited`, not `overloaded`) |

Slow upstream calls with a fast backend point to the network, the proxy or client
queueing. Replays mean a retry arrived after the first attempt had committed.
