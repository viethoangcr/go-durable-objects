# Agent guide

This repository implements `godo`, a SQLite-backed durable actor runtime with
HTTP, gRPC and WebSocket APIs and object-storage persistence
(Cloudflare R2, Amazon S3, Azure Blob).

## Modules

- `/` is the published library: `godo`, `actor`, `client`, `durable`, `godotest`, `proto`, `internal/*`, `cmd/doctl` and `scripts/*`.
- `cmd/godo/`, `examples/`, `integration/` and `tools/` each have their own `go.mod`. They depend on the root; the root must **never** require them, including in tests.
- `go.work` joins all but `tools` for development. `./...` stops at module boundaries, so name each module (`./... ./cmd/godo/... ./examples/...`) and add a new one to `go.work`, `scripts/verify.sh`, `scripts/coverage.sh`, `scripts/run-validation.sh` and `.github/dependabot.yml`.
- After changing a dependency, run `GOWORK=off go mod tidy` in every module.
- The root `go` directive is the library's minimum, `1.(N-1).0` for latest stable Go `1.N`. Raise it only in a minor release (see `docs/reference/compatibility.md`). `toolchain` in `go.work` and the `Dockerfile` set the build version.

## Layout

- `actor/` — public actor runtime: registry, turns, streams, alarms, write-behind, admission, and pluggable idle-actor eviction (see `actor/AGENTS.md`).
- `internal/eviction/` — pluggable two-tier eviction policies (`static`, `sieve`, `s3fifo`, `wtinylfu`, `hyperbolic`, `gdsf`, `cost_s3fifo`, `cost_wtinylfu`/`adaptive`), dimension-routed pressure controller, and 8-scenario simulation suite.
- `client/` — public HTTP and WebSocket client for upstream services; must build with `CGO_ENABLED=0` and never import `actor`, `durable` or `internal/*`. `client/ts/godo.ts` is the TypeScript equivalent: keep one dependency-free file with the same rules.
- `durable/` — public object-storage publisher: leases, v1/v2 publish & restore, compaction, PITR, export (see `durable/AGENTS.md`).
- `godotest/` — public test harness for actor definitions; uses only root-module dependencies.
- `cmd/godo/` — server and bundled examples entrypoint, `godo new` and `godo dev`.
- `cmd/doctl/` — offline read-only export CLI.
- `examples/` — counter and chatroom demo actors (`demo/`), Beacon chat, Folio editor, ACP agents, Node upstream, and the embedded inventory service (`inventory/`) with its stateless upstream (`inventory-upstream/`), and the `godo new` template (`starter/template/`).
- `examples/agents/cmd/acp/` — ACP stdio bridge used by the agent example.
- `integration/` — testcontainers S3Mock and Azurite suites (`integration` build tag).
- `tools/` — pinned linters, `govulncheck` and protobuf plugins.
- `internal/` — private packages: cluster routing, centralized config, SQLite, LTX, R2/S3/Azure store adapters (`internal/store/AGENTS.md`), telemetry, version and test-only helpers (`testutil/`).
- `proto/actor/v1/` — protobuf contract and generated Go files.
- `docs/` — canonical index (`docs/README.md`), architecture (`docs/architecture.md`), `guides/`, `operations/`, `playbooks/`, `rfcs/`, and `reference/`.
- `scripts/` — verification, proto generation, modular benchmark suite (`scripts/bench/`), and integration/kind test suites.
- `deploy/` — Kubernetes single- and multi-replica manifests.

## Commands

Run from the repository root. Native SQLite requires CGO and a C compiler.

```sh
./scripts/run-validation.sh --suite fast # <15s offline lint + -short -race inner loop
CGO_ENABLED=1 ./scripts/verify.sh        # format, tidy, proto, vet, linters, full coverage, build
./scripts/verify.sh lint                 # static checks only (CI lint job)
./scripts/verify.sh test                 # race coverage and build only (CI test job)
./scripts/verify.sh vuln                 # vulnerability scan (needs network)
./scripts/coverage.sh                    # race tests + 60% statement coverage baseline
./scripts/proto.sh                       # regenerate protobuf Go files
shellcheck scripts/*.sh                  # shell lint
actionlint                               # workflow lint (if installed)
node --test client/ts/*.test.ts            # TypeScript client (needs Node 24, Go and a C compiler)
CGO_ENABLED=1 go test -short -race ./... # fast race run of the root module (5 DST seeds vs 50 in full/CI)
CGO_ENABLED=1 go test -race ./actor -run TestName  # focused test
```

Optional environment-dependent suites are documented in `docs/guides/testing.md`:
`./scripts/test-integration.sh`, `./scripts/test-inventory-compose.sh`, `./scripts/test-starter.sh <mode>`, `./scripts/test-r2.sh`, `./scripts/test-consumer.sh`, `./scripts/test-upgrade.sh`,
`./scripts/test-rollback.sh` and `./scripts/test-kind.sh <mode>`. Fuzz targets
live beside their packages and can be run with
`go test -fuzz=FuzzParseBucket ./internal/config`.

Pull requests run lint, race tests, the root module on the minimum and latest
Go, integration and `kind-single`. Pushes to `main`, manual runs and PRs labeled
`full-ci` run the complete kind matrix.

Go tools are pinned with the `tool` directive in `tools/go.mod` (protobuf
plugins, staticcheck, revive and govulncheck). From the root, run them with
`GOWORK=off go tool -modfile=tools/go.mod <name>`.
Staticcheck checks all packages; revive checks exported and package comments
on `actor`, `client`, `durable`, `godotest`, `examples` and `cmd` using `revive.toml`.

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
- Keep configuration structs (`internal/config.Runtime`, `godo.Config`,
  `actor.Options`, and `durable.Config`) grouped into well-scoped 1-level
  subsystem structs (e.g., `ActorRuntime`, `EvictionRuntime`, `StorageRuntime`,
  `AlarmRuntime`, `DiagnosticsRuntime`; `godo.ClusterOptions`, `ServerOptions`,
  `AlarmOptions`, `DiagnosticsOptions`; `actor.CacheOptions`, `AdmissionOptions`,
  `DurabilityOptions`, `EvictionConfig`; `durable.StoreConfig` (`R2Config`,
  `S3Config`, `AzureBlobConfig`), `CompactionConfig`, `FormatConfig`,
  `AlarmConfig`, `ConcurrencyConfig`); do **not** add unrelated flat fields
  directly onto top-level config structs.
- Never log credentials or secret environment values. Client ports are
  plaintext and unauthenticated by default; deploy behind trusted infrastructure
  or set `godo.Config.Auth` and `ServerOptions.ClientTLS`.
- Library packages log, count and trace through the runtime's
  `internal/telemetry.Telemetry`, never through `log`, `promauto` or OTel globals.
  Keep metric labels to fixed sets.
- Update docs and cross-links when moving files or changing public behavior.
  Keep `README.md` readable and move long operational detail into `docs/`.

## PR & commit convention

Use Conventional Commits format for PR titles (enforced by `.github/workflows/pr-title.yml`) and commit subjects:

```text
<type>(<scope>): <concise imperative summary>
```

- **Allowed types:** `feat`, `fix`, `refactor`, `perf`, `docs`, `test`, `chore`, `ci`, `build`, `revert` (add `!` before `:` for breaking changes).
- **Recommended scopes:** `actor`, `durable`, `store`, `cluster`, `config`, `sqlite`, `ltxlog`, `godo`, `doctl`, `bench`, `kind`, `docs`, `ci`, `repo` (scope is optional for cross-cutting changes).
- **Examples:** `feat(actor): add pressure-aware idle eviction`, `fix(durable): preserve idle ack on takeover`, `refactor(config): centralize cloud credential loading`.

## Change checklist

1. Keep changes minimal and consistent with adjacent code.
2. Add or adjust focused tests for behavior changes; add regression coverage
   for bug fixes.
3. Update exported comments when changing the public API.
4. Run `CGO_ENABLED=1 ./scripts/verify.sh` and the relevant integration suite.
5. For breaking or deprecated public APIs, update the migration guide in `docs/guides/upgrading.md`.
6. For release changes, keep `.github/workflows/release.yml`, `go.work`, the `Dockerfile`,
   `examples/inventory/Dockerfile`, `examples/starter/template/{Dockerfile,go.mod.tmpl}` and `internal/version` consistent.
