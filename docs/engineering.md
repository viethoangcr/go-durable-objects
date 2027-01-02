# Engineering Standards & Conventions

Code structure, design standards, runtime conventions, testing discipline, and
review rules for `godo`.

For long-term product direction and non-goals, see [VISION.md](../VISION.md).
For quick agent orientation and verification commands, see
[AGENTS.md](../AGENTS.md). For low-level subsystem invariants, see
[actor/AGENTS.md](../actor/AGENTS.md),
[durable/AGENTS.md](../durable/AGENTS.md), and
[internal/store/AGENTS.md](../internal/store/AGENTS.md).

## Where a new idea belongs

Before writing code, state the need and the smallest option, including no code.
Take the first option that works:

1. **Application code** — existing primitives suffice (add a recipe if broadly useful).
2. **An example** — teaches a tricky pattern.
3. **An optional helper package** — reuses hard code over the public API only; the
   runtime never depends on it.
4. **The runtime** — only when it cannot be done correctly or efficiently outside it.

Existing code that conflicts with [VISION.md](../VISION.md) or these standards is
not precedent—fix it when touched while honoring compatibility promises.

## Design standards

### Failure handling and resource bounds

- Enumerate failure scenarios in every design—crash mid-operation, lost reply,
  stale owner, lease expiry, partial write, timeout, caller cancellation, slow or
  failing storage, rolling upgrade—and define explicit handling and recovery.
- Bound memory, disk, connections, and queues. At a limit, shed load or return a
  clear error—never grow unbounded or crash.
- Isolate faults so one slow client, busy actor, or unhealthy peer does not
  degrade others.

### Latency and object-storage cost

- Compute request counts, round trips, and bytes for every design. Object-storage
  round trips dominate tail latency, and request pricing drives operating cost.
- On blob storage (S3, R2, Azure Blob), write and list calls (`PUT`, `LIST`,
  conditional and multipart writes) are significantly more expensive than reads
  (`GET`, `HEAD`)—often by ~10x.
- Minimize `PUT` and `LIST` calls: batch and coalesce writes, serve hot reads
  locally within lease bounds, and avoid `PUT`s on read-only, idle, or no-op
  paths.
- Keep hot paths lean: avoid unnecessary copies, allocations, and serialization
  overhead.

### Defaults and configuration

- Ship the best known behavior as the default, the same for the server and the
  embedded library. Defaults must be safe and right for most users.
- Keep configuration minimal. A flag or setting exists only while a real use case
  needs a different value; "just in case", old behavior, and test convenience are
  not use cases. When one choice wins everywhere, make it the only behavior and
  remove the setting.
- Config structs (`internal/config.Runtime`, `godo.Config`, `actor.Options`,
  `durable.Config`) use 1-level subsystem structs; never add unrelated flat
  top-level fields.
- Keep local volatile mode (`-local`, `actor.NewVolatile`) separate; durable-only
  features and settings must reject it clearly.

## Code structure and module boundaries

- `/` is the published library: `godo`, `actor`, `client`, `durable`, `godotest`,
  `proto`, `internal/*`, `cmd/doctl`, and `scripts/*`.
- `examples/` (including the server, `examples/cmd/godo`), `integration/`, and
  `tools/` are separate modules; the root must **never** require them, including
  in tests.
- Examples stand for outside projects: they use only the public packages or a
  deployed server, never `internal/*`. `./scripts/verify.sh` checks both
  directions.
- `./...` stops at module boundaries. Add new modules to `go.work`, which
  `scripts/modules.sh` reads for the verification scripts, and to
  `.github/dependabot.yml`.
- After changing a dependency, run `GOWORK=off go mod tidy` in every module.
- `client/` must build with `CGO_ENABLED=0` and never import `actor`, `durable`,
  or `internal/*`; it is the only supported client (other languages follow
  [docs/guides/clients.md](guides/clients.md)).
- `godotest/` uses only root-module dependencies.
- Never hand-edit `proto/actor/v1/*.pb.go`; edit `actor.proto` and run
  `./scripts/proto.sh`.

## Runtime and observability conventions

- **No external I/O inside actor turns.** Use `Turn.AfterCommit` for best-effort
  work; persist an outbox for crash-safe delivery.
- **Preserve idempotency.** Keys are scoped to one actor generation, bound to the
  complete request fingerprint, and retries reuse the same key and bytes.
- **Preserve durability invariants.** Maintain manifest CAS, lease fencing,
  generation boundaries, recovery chains, and PITR retention rules. Ambiguous
  outcomes and lost responses are intentional.
- **Security and secrets.** Never log credentials or secret environment values.
  Client ports are plaintext and unauthenticated by default; deploy behind
  trusted infrastructure or set `godo.Config.Auth` and `ServerOptions.ClientTLS`.
- **Telemetry.** Log, count, and trace through `internal/telemetry.Telemetry`,
  never `log`, `promauto`, or OTel globals; keep metric labels to fixed sets.
- **Documentation.** Update exported comments, docs, and cross-links when moving
  files or changing public behavior.

## Testing and measurement

- Every guarantee and failure handler has a test that fails if broken, including
  under injected faults.
- Performance and cost work starts and ends with measurements: state the
  workload, storage op counts (`PUT`/`GET`/`LIST`), latency, and what the numbers
  exclude (separate real Go runtime/cloud benchmarks from deterministic
  virtual-clock or in-memory simulations).
- Remove tests that cannot fail or duplicate existing coverage.
- Add focused tests for behavior changes and regression tests for bug fixes.

## Design and review questions

Answer these in proposals and PRs (skip for behavior-preserving fixes). A "no" or
"don't know" means stop and discuss.

1. What real problem does this solve, and why can't existing primitives do it?
2. Does it weaken a guarantee or require a new service?
3. What is its cost and latency profile (`PUT`, `LIST`, and `GET` counts, round
   trips, and bytes on hot, idle, and recovery paths)?
4. What fails (crash, lost reply, stale owner, slow/failing storage, timeout,
   rolling upgrade), and how is each handled?
5. What bounds its memory, disk, and work, and what happens at the limit?
6. What is the smallest generic design (name two unrelated uses), and what can we
   remove? For each new setting, which real use case needs a value other than the
   default?
7. Which tests and benchmarks prove correctness, failure handling, and
   performance?

Before merging non-trivial changes, also walk through the
[pre-merge invariant review checklist](playbooks/review-checklist.md).

## Commits, PRs, and releases

- **Conventional Commits:** `<type>(<scope>): <summary>`.
  - Types: `feat`, `fix`, `refactor`, `perf`, `docs`, `test`, `chore`, `ci`,
    `build`, `revert` (add `!` for breaking changes).
  - Scopes: `actor`, `durable`, `store`, `cluster`, `config`, `sqlite`, `ltxlog`,
    `godo`, `doctl`, `bench`, `kind`, `docs`, `ci`, `repo`.
- **Pull requests:** Explain any large net addition and show before/after usage
  for public API changes. Update exported comments and
  [docs/guides/upgrading.md](guides/upgrading.md) for breaking or deprecated
  public APIs.
- **Verification:** Run `CGO_ENABLED=1 ./scripts/verify.sh` and the relevant
  integration suite (see [docs/guides/testing.md](guides/testing.md)).
- **Releases:** Keep `.github/workflows/release.yml`, `go.work`, `Dockerfile`,
  `examples/inventory/Dockerfile`,
  `examples/starter/template/{Dockerfile,go.mod.tmpl}`, and `internal/version`
  consistent on releases (see
  [docs/playbooks/release-checklist.md](playbooks/release-checklist.md)).
