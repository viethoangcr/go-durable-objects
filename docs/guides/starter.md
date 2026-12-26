# Starter application

[`examples/starter/template`](../../examples/starter/template) is a complete service
to copy into your own repository: one actor, a private server, a stateless public
API, tests, images, Compose and Kubernetes manifests.

## Create it

```sh
godo new my-app -module example.com/team/my-app
```

`godo` is the server binary. Run it from the image, which pins the generated
`go.mod` to its own version:

```sh
docker run --rm -u "$(id -u):$(id -g)" -v "$PWD:/work" -w /work \
  ghcr.io/viethoangcr/go-durable-objects:<version> new my-app -module example.com/team/my-app
```

or from a checkout of this repository:

```sh
CGO_ENABLED=1 go run ./cmd/godo new ../my-app -module example.com/team/my-app
```

- The last path element names the images and the Compose and Kubernetes resources.
  Without `-module`, the module is `example.com/<name>`.
- The directory may exist. If any file of the template is already there, the
  command lists it and writes nothing.
- It needs no network. Run `go mod tidy` afterwards.

A build from a checkout pins the version in the template, `v0.1.0`, which is the
first release with every package it uses. Until that is published, run
`go mod edit -replace github.com/viethoangcr/go-durable-objects=<checkout>` before
`go mod tidy`. For images, also run `go mod vendor`, because the build sees only
your module.

The generated `README.md` covers the code and configuration, and
[`deploy/README.md`](../../examples/starter/template/deploy/README.md) covers
Kubernetes, rollout, recovery and the export drill.

### Without the command

```sh
cp -R examples/starter/template ../my-app && cd ../my-app
mv go.mod.tmpl go.mod
grep -rl . | xargs sed -i \
  -e 's#github.com/viethoangcr/go-durable-objects/examples/starter/template#example.com/team/my-app#g' \
  -e 's#starter-app#my-app#g'
```

## Run it with `godo dev`

```sh
cd my-app && godo dev
```

`godo dev` builds `./cmd/server` in the current directory and runs it with `-local`,
passing on any other flags. **All state is lost when it stops**, and it refuses to
start when storage settings are present. It needs Go and a C compiler, so the godo
image cannot do this. In any other directory it serves the
bundled examples, like `godo -local`.

The existing flags (`-local`, `-pod`, `-version`, `-help-config`) are unchanged, and
`godo` without arguments still serves the examples from durable storage.

## Change the template

It is part of the `examples` module, so `./scripts/verify.sh` compiles, lints and
tests it in place. `go.mod.tmpl` has that suffix because Go does not embed a
directory with a `go.mod`. `./scripts/test-starter.sh [module|compose|kind]`
checks a generated copy; see [testing](testing.md#static-checks-coverage-and-fuzzing).
