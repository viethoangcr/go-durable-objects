# Agent guide

This repository is a single Go module implementing `godo`, a SQLite-backed
durable actor runtime with HTTP, gRPC and WebSocket APIs and Cloudflare R2
persistence.

## Layout

- `actor/` — public actor runtime: registry, turns, streams, alarms, admission.
- `durable/` — public R2 publisher: leases, recovery, compaction, PITR, export.
- `cmd/godo/` — server and bundled examples entrypoint.
- `cmd/doctl/` — offline R2 export CLI.
- `examples/` — Beacon chat, Folio editor, ACP agents and Node upstream example.
- `examples/agents/cmd/acp/` — ACP stdio bridge used by the agent example.
- `internal/` — private packages: cluster routing, config, SQLite, LTX, R2 store,
  telemetry and version.
- `proto/actor/v1/` — protobuf contract and generated Go files.
- `docs/` — subsystem guides, operations, testing and design history.
- `scripts/` — verification, proto generation and integration/kind test suites.
- `deploy/` — Kubernetes single- and multi-replica manifests.

## Commands

Run from the repository root. Native SQLite requires CGO and a C compiler.

```sh
CGO_ENABLED=1 ./scripts/verify.sh       # format, tidy, proto, vet, linters, coverage, build
./scripts/verify.sh lint                # static checks only (CI lint job)
./scripts/verify.sh test                # race coverage and build only (CI test job)
./scripts/coverage.sh                   # race tests + 60% statement coverage baseline
./scripts/proto.sh                      # regenerate protobuf Go files
go tool govulncheck ./...               # vulnerability scan (needs network)
shellcheck scripts/*.sh                 # shell lint
actionlint                             # workflow lint (if installed)
CGO_ENABLED=1 go test -race ./actor -run TestName  # focused test
```

Optional environment-dependent suites are documented in `docs/testing.md`:
`./scripts/test-integration.sh`, `./scripts/test-r2.sh`,
`./scripts/test-rollback.sh` and `./scripts/test-kind.sh <mode>`. Fuzz targets
live beside their packages and can be run with
`go test -fuzz=FuzzParseBucket ./internal/config`.

Pull requests run lint, race tests, integration and `kind-single`. Pushes to
`main`, manual runs and PRs labeled `full-ci` run the complete kind matrix.

Go tools are pinned with the `tool` directive in `go.mod` (protobuf plugins,
staticcheck, revive and govulncheck). They run through `go tool <name>`.
Staticcheck checks all packages; revive checks exported and package comments
on `actor`, `durable`, `examples` and `cmd` using `revive.toml`.

## Invariants

- Do **not** hand-edit `proto/actor/v1/*.pb.go`; edit `actor.proto` and run
  `./scripts/proto.sh`. `verify.sh` checks generated files for drift.
- Handler turns are serialized SQLite transactions. Do not perform external
  I/O inside a turn. Use `Turn.AfterCommit` only for best-effort work; persist
  an outbox in the same transaction when delivery must survive crashes.
- Preserve idempotency semantics: keys are scoped to one actor generation, a
  key is bound to the complete request fingerprint, and retries reuse the same
  key and bytes. Never reuse a key for a different request.
- Preserve manifest CAS, lease fencing, generation boundaries, recovery
  chains and PITR retention rules. Errors such as ambiguous outcomes and lost
  responses are intentional; do not weaken them for convenience.
- Keep local volatile mode (`-local`, `actor.NewVolatile`) separate from
  durable R2 behavior. Durable-only features must reject local mode clearly.
- Never log credentials or secret environment values. Client ports are
  plaintext and unauthenticated; deploy behind trusted infrastructure.
- Update docs and cross-links when moving files or changing public behavior.
  Keep `README.md` readable and move long operational detail into `docs/`.

## Change checklist

1. Keep changes minimal and consistent with adjacent code.
2. Add or adjust focused tests for behavior changes; add regression coverage
   for bug fixes.
3. Update exported comments when changing the public API.
4. Run `CGO_ENABLED=1 ./scripts/verify.sh` and the relevant integration suite.
5. For release changes, keep `.github/workflows/release.yml`, the `Dockerfile`
   and `internal/version` consistent.
