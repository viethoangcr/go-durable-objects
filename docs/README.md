# Documentation Index

This directory is the canonical documentation home for `godo`. Stale draft RFCs
and superseded single-run reports have been removed so every document below
reflects the current implementation or an active proposal.

## Start Here

- **[Architecture Overview](architecture.md)** — Core glossary, package
  boundaries, request and publication data flow, lock ordering, and core state
  machines.
- **[Implicit State Machines](reference/state-machines.md)** — Runtime, storage,
  and cluster lifecycles encoded in flags and records: calls, idempotency,
  write-behind, streams, alarms, eviction queues, manifests, sessions, leases,
  routing, and peer pools.
- **[Configuration & Environment Variables](reference/configuration.md)** —
  Canonical reference for every operator and runtime env var grouped by
  `internal/config` subsystem.
- **[Compatibility](reference/compatibility.md)** — Supported packages, platforms and
  version promises, and how protocol, schema, peer and storage versions mix.
- **[Go API reference](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects)** —
  Package documentation on pkg.go.dev.
- **[Evolution (`v1 → v2 → v3`), `workerd` Comparison & Benchmarks](reference/evolution-v1-to-v3.md)** —
  Self-contained technical reference covering Litestream/`superfly/ltx`,
  `v1 → v2 → v3` design trade-offs, Cloudflare `workerd` (`12d79f4`)
  comparison, the 5-layer test taxonomy, and all measured benchmarks (loopback,
  AWS S3, Cloudflare R2, brownout/blackout chaos, and 2C/4G 1k RPS `pprof`).
- **[3-Pod `s3_same_region` Optimization & Profiling Report](reference/performance-benchmarks.md)** —
  Self-contained benchmark report covering `main` → Round 1 → Round 2 → Round 3
  (`gos3mock` & Miniflare), `pprof` evolution, manifest v2 micro-benchmarks,
  HPA drain simulations, and recommended 3 × `1 CPU / 2 GiB` parameter presets.
- **[Deployment Sizing & Scaling Matrix (`main @ e51b944`)](../scripts/bench/sizing/results/2026-12-21-e51b944-report.md)** —
  Reproducible 15-topology × 6-workload Kubernetes sizing benchmark (`1–6`
  replicas, `250m/256Mi` → `4 CPU/8 GiB`), raw data, and runner scripts in
  [`scripts/bench/sizing/`](../scripts/bench/sizing/README.md).

## Guides

- **[Starter Application](guides/starter.md)** — A complete
  service to copy into your own repository with images, Compose and Kubernetes
  manifests, rollout, recovery and an export drill.
- **[Upgrading](guides/upgrading.md)** — Steps, migration guide and troubleshooting
  for moving a service to a newer release.
- **[Embedding quick start](../examples/inventory/README.md)** — Build, test and
  run a custom actor service from your own Go module; version pinning and upgrades.
- **[First deployment](../examples/inventory-upstream/README.md)** — The same
  service kept private behind a stateless Node upstream: public routes, tenant
  authorization, safe retries, durable Compose setup, and adding an operation.
- **[Embedding `godo`](guides/embedding.md)** — Handler rules, SQLite turns,
  `AfterCommit`, idempotency, ephemeral actors (`EphemeralKV`, `IdleTTL`),
  write-behind manual sync, and error semantics.
- **[Transports, Authorization & Observability](guides/transports-and-auth.md)** —
  Caller-owned HTTP and gRPC servers, TLS and proxies, auth hooks, and per-app
  logging, metrics and tracing.
- **[Operation Contract](guides/operation-contract.md)** — Versioned contract and
  shared fixtures for upstream callers in any language: HTTP, gRPC and WebSocket
  calls, retries, cursors, and breaking-change rollout.
- **[Clients](guides/clients.md)** — The Go client for safe retries and resumable
  streams, and a checklist with TypeScript and Python examples for writing your own.
- **[Object Storage & Recovery](guides/storage.md)** — Cloudflare R2, Amazon S3,
  and Azure Blob setup, leases, v2 binary journal, PITR, compaction,
  write-behind manual sync, temporary ephemeral handoff blobs, and offline
  `doctl export`.
- **[Resumable Streams](guides/streams.md)** — WebSocket & gRPC stream frames,
  server-side `EmitEphemeral` / `BroadcastEphemeral`, ephemeral streams,
  cursors, reconnects, replay guarantees, and stream scaling knobs.
- **[Kubernetes Deployment](guides/kubernetes.md)** — Single- and multi-replica
  manifests, Secrets, mTLS peer routing, and graceful drain.
- **[Setup, Configuration & Eviction Tuning](guides/tuning.md)** — Benchmark-backed
  presets, eviction policy selection, durability/latency trade-offs, sizing, and
  troubleshooting for production clusters.
- **[Testing & Verification](guides/testing.md)** — `godotest` harness, fast inner loop (`-short`),
  DST, S3Mock, Miniflare R2, `kind` suites, and cloud latency benchmarks.

## Operations

- **[Alarms & Operations](operations/operations.md)** — Rollout gates, alarm
  scheduling/repair, Prometheus telemetry, and incident response.

## Engineering Playbooks

- **[Rolling-Safe Storage Format Changes](playbooks/storage-format-changes.md)** —
  How to evolve manifests, `.seg` seals, or SQLite metadata without breaking
  zero-downtime rolling upgrades or rollbacks.
- **[Pre-Merge Invariant Review Checklist](playbooks/review-checklist.md)** —
  Concurrency, CAS fencing, retention GC, and write-behind checklist.
- **[Release Checklist](playbooks/release-checklist.md)** — Checks before and
  after running the release workflow.
- **[Benchmarking & Baseline Comparison](playbooks/benchmarking.md)** — Running
  local, S3/R2 latency, blackout, and 2C/4G stress suites against
  [`scripts/bench/baseline.json`](../scripts/bench/baseline.json).

## Design RFCs & Evaluations (Implemented)

- **[Ephemeral Actors, `EmitEphemeral`, `EphemeralKV` & Write-Behind Manual Sync](rfcs/ephemeral-actors.md)** —
  3-tier durability spectrum (`DurableSync`, `DurableWriteBehind` + manual sync,
  `Ephemeral` disk-SQLite vs. pure-RAM), Cloudflare DO comparison, Rendezvous
  hashing & hot-replica mitigations, Transfer-Before-Drain blob handoff,
  `A → B → A` disk hygiene, and `EphemeralKV` RAM-only privacy contract.
- **[Pressure-Aware Smart Idle-Actor Eviction](rfcs/adaptive-eviction.md)** —
  Two-tier resident lifecycle (`Hot → WarmDormant → ColdReleasing`),
  dimension-routed pressure controller, and Stage-1/Stage-2 restore reservation.
- **[Idle-Actor Eviction Policies: Comparative Evaluation & Selection Guide](rfcs/eviction-policies-comparison.md)** —
  ELI5 guide, pros/cons, 8-scenario production benchmark matrix, and decision
  guide across `static`, `sieve`, `s3fifo`, `wtinylfu`, `hyperbolic`, `gdsf`,
  `cost_s3fifo`, and `cost_wtinylfu` (`adaptive`).

## Subsystem Agent Guides

- **[Root `AGENTS.md`](../AGENTS.md)** — Repo commands, global invariants, and
  change checklist.
- **[`actor/AGENTS.md`](../actor/AGENTS.md)** — Turn serialization, lock
  ordering, admission budgets, and write-behind rules.
- **[`durable/AGENTS.md`](../durable/AGENTS.md)** — Manifest CAS, lease fencing,
  v1/v2 dual-format history, and PITR retention rules.
- **[`internal/store/AGENTS.md`](../internal/store/AGENTS.md)** — Conditional
  write contract, `PutIfSettled`, and adding new cloud storage adapters.
