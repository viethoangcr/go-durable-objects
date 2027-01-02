# Agent guide

`godo` is a SQLite-backed durable actor runtime with HTTP, gRPC and WebSocket APIs and object-storage persistence (R2, S3, Azure Blob). See `README.md` and `docs/README.md`.

## Vision

Read `VISION.md` before designing, reviewing or adding a feature. Work must align with
it. If it does not, stop and say which principle conflicts; the vision changes first, in
its own PR approved by the maintainer.

## Modules

- `/` is the published library: `godo`, `actor`, `client`, `durable`, `godotest`, `proto`, `internal/*`, `cmd/doctl` and `scripts/*`. `examples/` (including the server, `examples/cmd/godo`), `integration/` and `tools/` are separate modules; the root must **never** require them, including in tests. Examples stand for outside projects: they use only the public packages or a deployed server, never `internal/*`. `./scripts/verify.sh` checks both directions.
- `./...` stops at module boundaries. Add new modules to `go.work`, which `scripts/modules.sh` reads for the verification scripts, and to `.github/dependabot.yml`.
- After changing a dependency, run `GOWORK=off go mod tidy` in every module.
- `client/` must build with `CGO_ENABLED=0` and never import `actor`, `durable` or `internal/*`; it is the only supported client (other languages follow `docs/guides/clients.md`).
- `godotest/` uses only root-module dependencies.

## Commands

Native SQLite needs CGO and a C compiler. Run from the repo root:

```sh
./scripts/run-validation.sh --suite fast # ~1 min offline inner loop
CGO_ENABLED=1 ./scripts/verify.sh        # format, lint, test, build
./scripts/proto.sh                       # regenerate protobuf
CGO_ENABLED=1 go test -race ./actor -run TestName  # focused test
./scripts/test-github.sh                 # every slow suite on GitHub, for the pushed branch
```

Other suites are in `docs/guides/testing.md`. Go tools are pinned in `tools/go.mod` (`GOWORK=off go tool -modfile=tools/go.mod <name>`).

## Invariants

- Never hand-edit `proto/actor/v1/*.pb.go`; edit `actor.proto` and run `./scripts/proto.sh`.
- No external I/O inside actor turns. Use `Turn.AfterCommit` for best-effort work; persist an outbox for crash-safe delivery.
- Preserve idempotency: keys are scoped to one actor generation, bound to the complete request fingerprint, and retries reuse the same key and bytes.
- Preserve manifest CAS, lease fencing, generation boundaries, recovery chains and PITR retention rules. Ambiguous outcomes and lost responses are intentional.
- Keep local volatile mode (`-local`, `actor.NewVolatile`) separate; durable-only features must reject it clearly.
- Config structs (`internal/config.Runtime`, `godo.Config`, `actor.Options`, `durable.Config`) use 1-level subsystem structs; never add unrelated flat top-level fields.
- Never log credentials or secret environment values. Client ports are plaintext and unauthenticated by default; deploy behind trusted infrastructure or set `godo.Config.Auth` and `ServerOptions.ClientTLS`.
- Log, count and trace through `internal/telemetry.Telemetry`, never `log`, `promauto` or OTel globals; keep metric labels to fixed sets.
- Update docs and cross-links when moving files or changing public behavior.
- Package guides: `actor/AGENTS.md`, `durable/AGENTS.md`, `internal/store/AGENTS.md`.

## Commits & PRs

Conventional Commits: `<type>(<scope>): <summary>`. Types: `feat`, `fix`, `refactor`, `perf`, `docs`, `test`, `chore`, `ci`, `build`, `revert` (add `!` for breaking changes). Scopes: `actor`, `durable`, `store`, `cluster`, `config`, `sqlite`, `ltxlog`, `godo`, `doctl`, `bench`, `kind`, `docs`, `ci`, `repo`.

## Checklist

Before building, state the need and the smallest option, including no code. In the PR, explain any large net addition and show before/after usage for public API changes.

Add focused tests for behavior changes and regression tests for bug fixes; update exported comments and `docs/guides/upgrading.md` for breaking or deprecated public APIs; run `./scripts/verify.sh` and the relevant integration suite; keep `.github/workflows/release.yml`, `go.work`, `Dockerfile`, `examples/inventory/Dockerfile`, `examples/starter/template/{Dockerfile,go.mod.tmpl}` and `internal/version` consistent on releases.
