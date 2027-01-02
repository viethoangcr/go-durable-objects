# Documentation Index

Choose the section that matches what you are doing. If you are new to `godo`,
read **Start Here** first.

## Start Here (New to `godo`)

- **[Architecture Overview](architecture.md)** — Plain-English mental model,
  core glossary (`actor`, `turn`, `lease`, `manifest`, `generation`), data
  flow, and package map.
- **[How an Actor's Data Works](guides/actor-data.md)** — Follow one actor from
  its first request to its deletion: `leader.json`, leases, snapshots, recovery
  and what is guaranteed. Needs no knowledge of `godo`.
- **[Vision](../VISION.md)** — Core principles, non-goals, and design review
  questions.
- **[Starter Application](guides/starter.md)** — Copy a complete service
  (actor server, public upstream, Docker, Compose, Swarm, Kubernetes) into your own
  repo.
- **[Embedding Quick Start (Inventory)](../examples/inventory/README.md)** —
  Step-by-step walkthrough of a minimal custom actor module, then placing a
  [stateless Node upstream](../examples/inventory-upstream/README.md) in front
  of it.
- **[Generic State Actor](../examples/state/README.md)** — A small Go service that
  lets an application in TypeScript or any language keep its own business logic.

## Building an Application

- **[Embedding `godo`](guides/embedding.md)** — `godo.App` lifecycle, writing
  actor handlers, SQLite turns, `AfterCommit`, idempotency, and write-behind.
- **[Designing an Actor's Schema](guides/schema-design.md)** — Columns vs.
  JSON, safe append-only migrations, and long migration histories.
- **[Transports, Authorization & Observability](guides/transports-and-auth.md)** —
  Mounting on your own HTTP/gRPC servers, TLS, auth hooks, logging, metrics,
  and tracing.
- **[Clients](guides/clients.md)** — CGO-free Go client for safe retries and
  resumable streams, plus TypeScript and Python patterns.
- **[Operation Contract](guides/operation-contract.md)** — Language-agnostic
  HTTP, gRPC, and WebSocket wire contract, retry rules, and breaking-change
  rollouts.
- **[Resumable Streams](guides/streams.md)** — Durable event replay, ephemeral
  broadcasts, connection attachments, cursors, and reconnect rules.
- **[Alarms](guides/alarms.md)** — Per-actor durable timers, at-least-once
  execution, retry rules, and rollout order.
- **[Testing Your Actors](guides/testing.md#test-your-own-actors)** — Unit and
  recovery testing with `godotest` (no cloud account required).

## Deploying & Operating

- **[Object Storage & Recovery](guides/storage.md)** — Cloudflare R2, Amazon
  S3, and Azure Blob setup, leases, journaling, compaction, optional PITR, and
  offline `doctl export`.
- **[Running on Azure](guides/azure.md)** — Microsoft Entra ID token hooks,
  Azure hosting options, and storage account settings.
- **[Kubernetes Deployment](guides/kubernetes.md)** — Single- and multi-replica
  manifests, Secrets, mTLS peer routing, sticky ingress, HPA, and graceful
  drain.
- **[Docker Compose and Swarm](guides/docker.md)** — One server on one machine, or a
  cluster without Kubernetes.
- **[Setup, Configuration & Eviction Tuning](guides/tuning.md)** — Workload
  presets, eviction, durability/latency trade-offs, and
  troubleshooting.
- **[Operations & Incident Runbook](operations/operations.md)** — Rollout
  verification, Prometheus metrics/alerts, large databases, migration failures,
  and incident response.
- **[Upgrading](guides/upgrading.md)** — Version upgrade checklist, breaking
  changes, and troubleshooting.

## Reference

- **[Configuration & Environment Variables](reference/configuration.md)** —
  Every env var, default, valid range, and CLI flag.
- **[Compatibility](reference/compatibility.md)** — Supported packages, Go
  floor, platforms, storage backends, and mixed-version rollout rules.
- **[Go API Reference](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects)** —
  Generated package documentation on pkg.go.dev.
- **[Implicit State Machines](reference/state-machines.md)** — Complete
  cluster, runtime, and storage state transitions and invariants.

## Design, Benchmarks & History

- **[History Window, Off by Default (RFC)](rfcs/pitr-window.md)** — How much history to
  keep, what is deleted and when, and how we check that no data is lost. The
  [algorithms](rfcs/pitr-window-algorithms.md) come with a proof.
- **[Idle-Actor Eviction Policies (RFC)](rfcs/eviction-policies-comparison.md)** —
  The 8-scenario simulation of eight policies that led to `adaptive`. Only
  `adaptive` and `static` remain.
- **[Pressure-Aware Adaptive Eviction (RFC)](rfcs/adaptive-eviction.md)** —
  Two-tier resident lifecycle (`Hot → WarmDormant → Cold`) and pressure
  controller design.
- **[3-Pod Optimization & Profiling Report](reference/performance-benchmarks.md)** —
  Cloud-latency profiling, manifest v2 micro-benchmarks, and HPA drain results.
- **[Deployment Sizing & Scaling Matrix](../scripts/bench/sizing/results/2026-12-21-e51b944-report.md)** —
  15-topology × 6-workload Kubernetes benchmark and runner scripts in
  [`scripts/bench/sizing/`](../scripts/bench/sizing/README.md).
- **[Evolution (`v1 → v2 → v3`) & `workerd` Comparison](reference/evolution-v1-to-v3.md)** —
  Historical architecture evolution, Litestream/`superfly/ltx` deep dive, and
  Cloudflare `workerd` comparison.

## Contributing & Playbooks

- **[Testing & Verification (Contributors)](guides/testing.md#verifying-godo)** —
  Fast offline loop, DST, fuzzing, R2/S3/Azure integration, `kind` failure, and
  soak suites.
- **[Specification of the File Rules (TLA+)](../spec/README.md)** — Which files are
  kept and deleted, checked by a computer in every order of steps. Change it
  before you change these rules.
- **[Benchmarking & Baselines](playbooks/benchmarking.md)** — Running latency,
  chaos, and stress suites against
  [`scripts/bench/baseline.json`](../scripts/bench/baseline.json).
- **[Rolling-Safe Storage Format Changes](playbooks/storage-format-changes.md)** —
  Safely evolving manifests, `.seg` seals, or SQLite metadata.
- **[Pre-Merge Invariant Review Checklist](playbooks/review-checklist.md)** —
  Concurrency, CAS fencing, retention GC, and write-behind checks.
- **[Release Checklist](playbooks/release-checklist.md)** — Pre- and
  post-release workflow steps.
- **Subsystem Agent Guides:** [`AGENTS.md`](../AGENTS.md) ·
  [`actor/AGENTS.md`](../actor/AGENTS.md) ·
  [`durable/AGENTS.md`](../durable/AGENTS.md) ·
  [`internal/store/AGENTS.md`](../internal/store/AGENTS.md)
