<!-- PR Title Convention: <type>(<scope>): <summary>
     Types: feat | fix | refactor | perf | docs | test | chore | ci | build | revert
     Examples: feat(actor): add adaptive eviction | fix(durable): preserve ack on takeover -->

## Summary

<!-- Briefly describe what changed and why. Link related issues (e.g., Closes #29). -->

## Invariants Checklist

- [ ] Aligns with [`VISION.md`](https://github.com/viethoangcr/go-durable-objects/blob/main/VISION.md) (or the vision was changed first in its own PR) and [`docs/engineering.md`](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/engineering.md)
- [ ] No hand-edits to `proto/actor/v1/*.pb.go` (regenerated via `./scripts/proto.sh` if `actor.proto` changed)
- [ ] No external I/O inside serialized SQLite handler turns (`Turn.AfterCommit` or transactional outbox used instead)
- [ ] Preserves idempotency key scoping, request-fingerprint binding, manifest CAS, lease fencing, generation boundaries, and PITR retention rules
- [ ] Local volatile mode (`-local`) rejects durable-only configuration flags clearly
- [ ] No credentials or secret environment values logged
- [ ] Exported comments and docs (`docs/README.md`, `AGENTS.md`, guides) updated for public/behavioral changes

## Verification

- [ ] `CGO_ENABLED=1 ./scripts/verify.sh`
- [ ] `./scripts/run-validation.sh --suite fast` (or `--suite quick`)
- [ ] Relevant integration / `kind` / benchmark suite (note results below)

<!-- Paste command outputs or benchmark deltas if applicable -->
