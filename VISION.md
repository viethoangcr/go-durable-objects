# Vision

What `godo` is for, what it will not become, and the long-term direction that
guides it. Designs, reviews, and features must align with this document; if a
good idea conflicts, [change this document first](#changing-this-document).

For current behavior, see [architecture](docs/architecture.md) and
[guides](docs/README.md). For engineering standards, code conventions, and design
review practices, see [engineering](docs/engineering.md).

## What we are building

A small, fast, reliable Go runtime for durable actors. Each actor is a single-writer
SQLite database using object storage as its only dependency for durability, ownership,
and history—so a team with a bucket and a container can run stateful services without
a database, message broker, or consensus cluster.

## Principles

Performance and reliability are critical. When two principles conflict, the earlier one
wins.

### 1. Never lose or fork acknowledged state

- A normal write reply means the change is durable in object storage.
- Each actor has one valid writer; a process that loses ownership cannot publish.
- Retries with the same idempotency key never apply twice while the key is kept: at least
  one day by default; an actor type can choose another window or keep keys forever.
- Unknown outcomes are reported as unknown—never guessed as success.
- Weaker guarantees (provisional replies, unsaved events) require explicit opt-in and
  must be distinguishable from durable ones.

### 2. Object storage is the only required service

- State, ownership, history, and discovery live in object storage; no database, broker,
  cache, or consensus service is required.
- Any replica can take over any actor; losing a node must not stop the rest.
- Local disk and memory are disposable caches; losing them never loses durable state.
- Integrations (tracing, metrics, auth) stay optional.
- We accept the trade-offs (remote write latency, lease-expiry failover, storage-outage
  impact) and mitigate them with caching, batching, and fencing—not extra services.

### 3. Stay safe under failure and pressure

- Failures are normal, not exceptional; crashes, partitions, slow storage, and rolling
  upgrades are first-class operating conditions.
- Resources (memory, disk, connections, queues) stay bounded; under pressure the
  runtime sheds load or returns clear errors rather than growing unboundedly or
  crashing.
- Faults are isolated so one slow client, busy actor, or unhealthy peer does not
  degrade others.

### 4. Optimize for low latency and object-storage efficiency

- Object-storage round trips dominate tail latency, and storage request volume drives
  operating cost; the runtime is engineered to keep both low.
- Serve hot reads locally within lease bounds, batch and coalesce writes, and avoid
  unnecessary storage traffic on read-only and idle paths.

### 5. Provide mechanisms, not use cases

- Ship generic primitives (turns, SQLite, events, streams, alarms) that move bytes
  without interpreting them.
- Application logic (chat, queues, workflows, presence, permissions) belongs in user
  code, examples, or recipes.
- Prefer one primitive serving multiple unrelated use cases over a single-purpose
  feature.

### 6. Keep it small

- Every feature carries years of test, doc, and compatibility cost; the default is no.
- Prefer deleting, reusing, or generalizing over adding a concept, mode, or setting.
- Keep one way to do a thing; a second actor type, storage path, or lifecycle needs
  strong evidence.
- Ship safe, sensible defaults with minimal configuration.

### 7. Be easy to adopt and to leave

- Actors are defined in Go: embed `godo` in a Go service, or build a standalone server
  with it that callers in any language can use.
- Store state in plain SQLite, exportable offline without a running cluster.
- Support zero-downtime rolling upgrades and provide migration paths for breaking
  changes.

## What we will not build

- Cross-actor queries or transactions (not a distributed database).
- A consensus layer or any required service beyond object storage.
- Multi-writer actors (split hot actors instead).
- Product features (workflows, brokers, chat, user/permission models); provide hooks and
  let applications build on top.

## Changing this document

The vision should evolve when we learn something—never by accident.

1. Open a PR changing only `VISION.md`, stating what we learned, what we give up, and
   which features are affected.
2. Merge it before any design or code that depends on it.
3. When a proposal conflicts with a principle, link the principle; revise the proposal
   or propose a vision change here.
