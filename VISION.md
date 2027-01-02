# Vision

What `godo` is for, what it will not become, and how to decide between them. Designs,
reviews and features must align with this document; if a good idea conflicts,
[change this document first](#changing-this-document). For current behavior, see
[architecture](docs/architecture.md) and [guides](docs/README.md).

## What we are building

A small, fast, reliable Go runtime for durable actors. Each actor is a single-writer
SQLite database using object storage as its only dependency for durability, ownership
and history—so a team with a bucket and a container can run stateful services without
a database, message broker or consensus cluster.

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

- State, ownership, history and discovery live in object storage; no database, broker,
  cache or consensus service is required.
- Any replica can take over any actor; losing a node must not stop the rest.
- Local disk and memory are disposable caches; losing them never loses durable state.
- Integrations (tracing, metrics, auth) stay optional.
- We accept the trade-offs (remote write latency, lease-expiry failover, storage-outage
  impact) and mitigate them with caching, batching and fencing, not extra services.

### 3. Design for failure and stay safe under pressure

- Failures are normal. Every design must enumerate its failure scenarios (crash
  mid-operation, lost reply, stale owner, lease expiry, partial write, timeout, caller
  cancellation, slow or failing storage, rolling upgrade) and define explicit handling
  and recovery.
- Bound memory, disk, connections and queues. At a limit, shed load or return a clear
  error—never grow unbounded or crash.
- Isolate faults: one slow client, busy actor or unhealthy peer must not degrade others.

### 4. Engineer for low latency and object-storage cost

- Compute request counts, round trips and bytes for every design. Object-storage round
  trips dominate tail latency, and request pricing drives operating cost.
- On blob storage (S3, R2, Azure Blob), write and list calls (`PUT`, `LIST`, conditional
  and multipart writes) are significantly more expensive than reads (`GET`, `HEAD`)—often
  by ~10x.
- Minimize `PUT` and `LIST` calls: batch and coalesce writes, serve hot reads locally
  within lease bounds, and avoid `PUT`s on read-only, idle or no-op paths.
- Keep hot paths lean: avoid unnecessary copies, allocations and serialization overhead.

### 5. Provide mechanisms, not use cases

- Ship generic primitives (turns, SQLite, events, streams, alarms) that move bytes
  without interpreting them.
- Application logic (chat, queues, workflows, presence, permissions) belongs in user
  code, examples or recipes.
- Prefer one primitive serving multiple unrelated use cases over a single-purpose feature.

### 6. Keep it small

- Every feature carries years of test, doc and compatibility cost; the default is no.
- Prefer deleting, reusing or generalizing over adding a concept, mode or setting.
- Keep one way to do a thing; a second actor type, storage path or lifecycle needs
  strong evidence.
- Ship the best known behavior as the default, the same for the server and the embedded
  library. Defaults must be safe and right for most users.
- Keep configuration minimal. A flag or setting exists only while a real use case needs a
  different value; "just in case", old behavior and test convenience are not use cases.
  When one choice wins everywhere, make it the only behavior and remove the setting.

### 7. Prove it

- Every guarantee and failure handler has a test that fails if broken, including under
  injected faults.
- Performance and cost work starts and ends with measurements: state workload, storage
  op counts (`PUT`/`GET`/`LIST`), latency and what the numbers exclude.
- Remove tests that cannot fail or duplicate existing coverage.

### 8. Be easy to adopt and to leave

- Actors are defined in Go: embed `godo` in a Go service, or build a standalone server
  with it that callers in any language can use.
- Store state in plain SQLite, exportable offline without a running cluster.
- Support zero-downtime rolling upgrades and provide migration paths for breaking changes.

## What we will not build

- Cross-actor queries or transactions (not a distributed database).
- A consensus layer or any required service beyond object storage.
- Multi-writer actors (split hot actors instead).
- Product features (workflows, brokers, chat, user/permission models); provide hooks and
  let applications build on top.

## Where a new idea belongs

Take the first option that works:

1. **Application code** — existing primitives suffice (add a recipe if broadly useful).
2. **An example** — teaches a tricky pattern.
3. **An optional helper package** — reuses hard code over the public API only; the
   runtime never depends on it.
4. **The runtime** — only when it cannot be done correctly or efficiently outside it.

## Questions for a design or review

Answer these in proposals and PRs (skip for behavior-preserving fixes). A "no" or
"don't know" means stop and discuss.

1. What real problem does this solve, and why can't existing primitives do it?
2. Does it weaken a guarantee or require a new service?
3. What is its cost and latency profile (`PUT`, `LIST` and `GET` counts, round trips and
   bytes on hot, idle and recovery paths)?
4. What fails (crash, lost reply, stale owner, slow/failing storage, timeout, rolling
   upgrade), and how is each handled?
5. What bounds its memory, disk and work, and what happens at the limit?
6. What is the smallest generic design (name two unrelated uses), and what can we remove?
   For each new setting, which real use case needs a value other than the default?
7. Which tests and benchmarks prove correctness, failure handling and performance?

## Changing this document

The vision should evolve when we learn something—never by accident.

1. Open a PR changing only `VISION.md`, stating what we learned, what we give up and
   which features are affected.
2. Merge it before any design or code that depends on it.
3. When a proposal conflicts with a principle, link the principle; revise the proposal or
   propose a vision change here.

Existing code that conflicts is not precedent—fix it when touched while honoring
compatibility promises.
