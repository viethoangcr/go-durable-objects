# Starter application

[`examples/starter/template`](../../examples/starter/template) is a complete service
to copy into your own repository: one actor, a private server, a stateless public
API, tests, images, Compose and Kubernetes manifests.

## Create it

Clone this repository at the release you want to use, so that `go.mod` pins that
version. Then, from its root, copy the template and replace `my-app` and
`example.com/team/my-app` with your own names:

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

```sh
CGO_ENABLED=1 go run ./cmd/server -local
```

**All state is lost when it stops**, and it refuses to start when `BUCKET_URL` or
another durable-only environment variable is set.

## Change the template

It is part of the `examples` module, so `./scripts/verify.sh` compiles, lints and
tests it in place. `go.mod.tmpl` has that suffix because a `go.mod`
would make the template a separate module that needs a published release. `./scripts/test-starter.sh [module|compose|kind]`
checks a copy made with the commands above; see [testing](testing.md#static-checks-coverage-and-fuzzing).
