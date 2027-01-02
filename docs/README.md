# Documentation index

Choose the section that matches what you are doing. If you are new to `godo`,
read **Start here** first.

## Start here (new to `godo`)

- **[Architecture overview](architecture.md)** gives the plain-English mental
  model, a glossary of core terms (`actor`, `turn`, `lease`, `manifest`,
  `generation`), data flow, and package map.
- **[How an actor's data works](guides/actor-data.md)** follows one actor from its
  first request to its deletion: `leader.json`, leases, snapshots, recovery and
  what is guaranteed. It needs no knowledge of `godo`.
- **[Vision](../VISION.md)** states the core principles, non-goals, and design
  review questions.
- **[Starter application](guides/starter.md)** lets you copy a complete service
  (actor server, public upstream, Docker, Compose, Swarm, Kubernetes) into your
  own repo.
- **[Embedding quick start (inventory)](../examples/inventory/README.md)** walks
  through a minimal custom actor module, then places a
  [stateless Node upstream](../examples/inventory-upstream/README.md) in front
  of it.
- **[Generic state actor](../examples/state/README.md)** is a small Go service
  that lets an application in TypeScript or any language keep its own business
  logic.
- **[Seat booking](../examples/booking/README.md)** is a web page that holds seats
  while customers pay, with an alarm that frees them.
- **[Scheduler](../examples/scheduler/README.md)** runs one-time and cron jobs, with one
  actor and one alarm for each job.

## Building an application

- **[Embedding `godo`](guides/embedding.md)** covers the `godo.App` lifecycle,
  writing actor handlers, SQLite turns, `AfterCommit`, idempotency, and
  write-behind.
- **[Designing an actor's schema](guides/schema-design.md)** covers columns and
  JSON, safe append-only migrations, and long migration histories.
- **[Transports, authorization, and observability](guides/transports-and-auth.md)**
  covers mounting on your own HTTP/gRPC servers, TLS, auth hooks, logging,
  metrics, and tracing.
- **[Clients](guides/clients.md)** covers the CGO-free Go client for safe
  retries and resumable streams, plus TypeScript and Python patterns.
- **[Operation contract](guides/operation-contract.md)** is the
  language-agnostic HTTP, gRPC, and WebSocket wire contract, with retry rules
  and breaking-change rollouts.
- **[Resumable streams](guides/streams.md)** covers durable event replay,
  ephemeral broadcasts, connection attachments, cursors, and reconnect rules.
- **[Alarms](guides/alarms.md)** covers per-actor durable timers, at-least-once
  execution, retry rules, and rollout order.
- **[Testing your actors](guides/testing.md#test-your-own-actors)** covers unit
  and recovery testing with `godotest` (no cloud account required).

## Deploying and operating

- **[Object storage and recovery](guides/storage.md)** covers Cloudflare R2,
  Amazon S3, and Azure Blob setup, leases, journaling, compaction, optional
  PITR, and offline `doctl export`.
- **[Running on Azure](guides/azure.md)** covers Microsoft Entra ID token hooks,
  Azure hosting options, and storage account settings.
- **[Kubernetes deployment](guides/kubernetes.md)** covers single- and
  multi-replica manifests, Secrets, mTLS peer routing, sticky ingress, HPA, and
  graceful drain.
- **[Docker Compose and Swarm](guides/docker.md)** covers one server on one
  machine, or a cluster without Kubernetes.
- **[Setup, configuration, and eviction tuning](guides/tuning.md)** covers
  workload presets, eviction, durability and latency trade-offs, and
  troubleshooting.
- **[Operations and incident runbook](operations/operations.md)** covers rollout
  verification, Prometheus metrics and alerts, large databases, migration
  failures, and incident response.
- **[Upgrading](guides/upgrading.md)** covers version upgrade checklists,
  breaking changes, and troubleshooting.

## Reference

- **[Configuration and environment variables](reference/configuration.md)**
  lists every env var, default, valid range, and CLI flag.
- **[Compatibility](reference/compatibility.md)** covers supported packages, Go
  floor, platforms, storage backends, and mixed-version rollout rules.
- **[Go API reference](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects)**
  is generated package documentation on pkg.go.dev.
- **[Implicit state machines](reference/state-machines.md)** documents the
  cluster, runtime, and storage state transitions and invariants.

## Design, benchmarks, and history

- **[Adaptive storage format, delta compaction & flexible PITR (RFC)](rfcs/adaptive-storage-pitr.md)**
  evaluates Rollup-First L1/L2 deltas, single-frame `raw_zstd`, parallel ranged
  LTX restore, CoW striped snapshots, and flexible time-tiered PITR across 8
  actor archetypes and 3 clouds, with reproducible benchmarks in
  `internal/storagesim/`.
- **[History window, off by default (RFC)](rfcs/pitr-window.md)** explains how
  much history to keep, what is deleted and when, and how we check that no data
  is lost. The [algorithms](rfcs/pitr-window-algorithms.md) come with a proof.
- **[Idle-actor eviction policies (RFC)](rfcs/eviction-policies-comparison.md)**
  describes the 8-scenario simulation of eight policies that led to `adaptive`.
  Only `adaptive` and `static` remain.
- **[Pressure-aware adaptive eviction (RFC)](rfcs/adaptive-eviction.md)**
  describes the two-tier resident lifecycle (`Hot`, `WarmDormant`, `Cold`) and
  the pressure controller design.
- **[3-pod optimization and profiling report](reference/performance-benchmarks.md)**
  covers cloud-latency profiling, manifest v2 micro-benchmarks, and HPA drain
  results.
- **[Deployment sizing and scaling matrix](../scripts/bench/sizing/results/2026-12-21-e51b944-report.md)**
  covers a 15-topology, 6-workload Kubernetes benchmark and links to the runner
  scripts in [`scripts/bench/sizing/`](../scripts/bench/sizing/README.md).
- **[Evolution (v1, v2, v3) and `workerd` comparison](reference/evolution-v1-to-v3.md)**
  covers historical architecture evolution, a Litestream/`superfly/ltx` deep
  dive, and a Cloudflare `workerd` comparison.

## Contributing and playbooks

- **[Testing and verification (contributors)](guides/testing.md#verifying-godo)**
  covers the fast offline loop, DST, fuzzing, R2/S3/Azure integration, `kind`
  failure, and soak suites.
- **[Specification of the file rules (TLA+)](../spec/README.md)** shows which
  files are kept and deleted, checked by a computer in every order of steps.
  Change it before you change these rules.
- **[Benchmarking and baselines](playbooks/benchmarking.md)** covers running
  latency, chaos, and stress suites against
  [`scripts/bench/baseline.json`](../scripts/bench/baseline.json).
- **[Rolling-safe storage format changes](playbooks/storage-format-changes.md)**
  covers evolving manifests, `.seg` seals, or SQLite metadata safely.
- **[Pre-merge invariant review checklist](playbooks/review-checklist.md)**
  covers concurrency, CAS fencing, retention GC, and write-behind checks.
- **[Release checklist](playbooks/release-checklist.md)** covers pre- and
  post-release workflow steps.
- **Subsystem agent guides:** [`AGENTS.md`](../AGENTS.md) ·
  [`actor/AGENTS.md`](../actor/AGENTS.md) ·
  [`durable/AGENTS.md`](../durable/AGENTS.md) ·
  [`internal/store/AGENTS.md`](../internal/store/AGENTS.md)
