# Starter application

[`examples/starter/template`](../../examples/starter/template) is a complete
production-ready service to copy into your own repository. Use it when you want
a working deployment to start from instead of wiring `godo` yourself. It splits
cleanly into two binaries:

- **`cmd/server`**: the private stateful `godo` service. It owns SQLite actors
  and object-storage credentials, and runs unauthenticated on a private network.
- **`cmd/upstream`**: the public stateless HTTP API. It handles bearer-token
  auth, input validation and safe retries, and calls `cmd/server`.

It includes unit tests, a multi-target Dockerfile, Docker Compose, and Swarm and
Kubernetes manifests.

**Prerequisites:** Go 1.27+, a C compiler (for SQLite/CGO), and `perl` (for the
rename command below).

## Create it

Clone this repository at the release you want to use, so that `go.mod` pins that
version. Then, from its root, copy the template and replace `my-app` and
`example.com/team/my-app` in the command below with your own names:

```sh
cp -R examples/starter/template ../my-app && cd ../my-app
mv go.mod.tmpl go.mod
grep -rl starter . | xargs perl -pi \
  -e 's#github.com/viethoangcr/go-durable-objects/examples/starter/template#example.com/team/my-app#g;' \
  -e 's#starter-app#my-app#g;'
gofmt -w .
go mod tidy
```

`my-app` names the images and the Compose and Kubernetes resources, so use
lowercase letters, digits and hyphens. `../my-app` must not exist yet.

The template requires `v0.1.0`, the first release with every package it uses.
Until that is published, run
`go mod edit -replace github.com/viethoangcr/go-durable-objects=<checkout>` before
`go mod tidy`. For images, also run `go mod vendor`, because the build sees only
your module.

Your copy's `README.md` covers the code and configuration, and
[`deploy/README.md`](../../examples/starter/template/deploy/README.md) covers
Kubernetes, rollout, recovery and the export drill.

## Run it

Start the private actor server in one terminal:

```sh
CGO_ENABLED=1 go run ./cmd/server -local
```

Start the public upstream in a second terminal and send a keyed request:

```sh
API_TOKENS='{"dev-token":"acme"}' go run ./cmd/upstream
curl -H 'Authorization: Bearer dev-token' -H 'Idempotency-Key: k1' \
  -d '{"amount":3}' http://127.0.0.1:8081/counters/visits/add
# {"value":3,"changes":1}
```

In `-local` mode, **all state is lost on exit**, and startup fails if
`BUCKET_URL` or any other durable-only variable from
[configuration](../reference/configuration.md) is set.

## Change the template (for `godo` contributors)

It is part of the `examples` module, so `./scripts/verify.sh` compiles, lints and
tests it in place. `go.mod.tmpl` has that suffix because a `go.mod`
would make the template a separate module that needs a published release. `./scripts/test-starter.sh`
checks a copy made with the commands above; see [testing](testing.md#static-checks-coverage-and-fuzzing).
