# Agent guide

`godo` is a SQLite-backed durable actor runtime with HTTP, gRPC, and WebSocket
APIs and object-storage persistence (R2, S3, Azure Blob). See `README.md` and
`docs/README.md`.

## Required reading

- **`VISION.md`** — Long-term direction, core principles, and non-goals. Read it
  before designing, reviewing, or adding a feature. Work must align with it; if
  it does not, stop and say which principle conflicts (the vision changes first,
  in its own PR approved by the maintainer).
- **`docs/engineering.md`** — Engineering standards, code structure and module
  boundaries, runtime/config/observability conventions, testing and measurement
  rules, design/review questions, and commit/PR/release checklists. Read and
  follow it for all code, design, and review work.
- **Package guides:** `actor/AGENTS.md`, `durable/AGENTS.md`,
  `internal/store/AGENTS.md`.
- **Pre-merge invariants:** `docs/playbooks/review-checklist.md`.

## Commands

Native SQLite needs CGO and a C compiler. Run from the repo root:

```sh
./scripts/run-validation.sh --suite fast # ~1 min offline inner loop
CGO_ENABLED=1 ./scripts/verify.sh        # format, lint, test, build
./scripts/proto.sh                       # regenerate protobuf
CGO_ENABLED=1 go test -race ./actor -run TestName  # focused test
```

Other suites are in `docs/guides/testing.md`. Go tools are pinned in
`tools/go.mod` (`GOWORK=off go tool -modfile=tools/go.mod <name>`).

## Quick reminders

Full details live in `docs/engineering.md`. Always enforce:

- **Module boundaries:** Root never requires `examples/`, `integration/`, or
  `tools/`; examples never import `internal/*`; `client/` builds with
  `CGO_ENABLED=0` and never imports `actor`, `durable`, or `internal/*`.
- **Generated code:** Never hand-edit `proto/actor/v1/*.pb.go`; edit
  `actor.proto` and run `./scripts/proto.sh`.
- **Actor & durability invariants:** No external I/O inside turns; preserve
  idempotency, manifest CAS, lease fencing, generation boundaries, recovery
  chains, PITR retention rules, and `-local` rejection of durable-only features.
- **Config, security & telemetry:** Use 1-level subsystem config structs; never
  log credentials or secrets; use `internal/telemetry.Telemetry` with fixed
  metric labels.
- **Commits & PRs:** Use Conventional Commits (`<type>(<scope>): <summary>`),
  add focused/regression tests, update docs/cross-links, and verify with
  `./scripts/verify.sh`.
