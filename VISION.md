# Vision

This document says what `godo` is for, what it will not become, and how to decide
between the two. Designs, reviews and new features must align with it. If a good idea
does not, [change this document first](#changing-this-document).

It describes direction, not current behavior. For that, see the
[architecture](docs/architecture.md) and [guides](docs/README.md).

## What we are building

A small, dependable Go runtime for durable actors. Each actor is one SQLite database
with one writer at a time. Object storage is the only service it needs to keep state
safe and to agree on who owns an actor.

A team that has a bucket and can run a container should be able to run stateful
services without also running a database, a message broker or a consensus cluster.

## Principles

When two principles conflict, the earlier one wins.

### 1. Never lose or fork acknowledged state

- A normal reply to a write means the change is in object storage.
- An actor has one valid writer. A process that lost ownership cannot publish.
- Retrying the same request with the same key does not apply it twice.
- When the outcome is unknown, we say so. We never guess success.

Weaker guarantees, such as provisional replies or unsaved events, are allowed only when
the application opts in and can tell them apart from the normal ones.

### 2. Object storage is the only required service

- Ownership, state, history and discovery use object storage. No database, broker,
  cache service or consensus protocol is required.
- No node is special. Any replica can take over an actor, and losing one node must not
  stop the others.
- Local disk and memory are caches. Losing them must never lose a durable change.
- Integrations such as tracing stay optional.

We accept the cost. Object storage sets the speed of a durable write, a crashed owner's
actors wait for its lease to expire, and an outage of the storage service stops durable
writes at once and everything else when leases expire. We reduce these costs with
batching and caching, not with another service.

### 3. Provide mechanisms, not use cases

- The runtime offers generic building blocks: turns, SQLite, events, streams and alarms.
  It moves bytes and does not interpret them.
- Presence, chat, queues, workflows and permissions are application logic. We show them
  as examples or recipes.
- Prefer a building block that serves several unrelated use cases. If the ones we have
  can already do the job, document the pattern instead of adding a feature.

### 4. Keep it small

- Every feature costs tests, docs and compatibility for years. The default answer to a
  new one is no.
- Prefer deleting, reusing or generalizing to adding a new concept, mode or setting.
- One way to do a thing. A second actor type, storage path or lifecycle needs very
  strong evidence.
- Defaults should be safe and suit most users.

### 5. Stay safe under pressure

- Memory, disk, connections and queues have limits. Reaching one slows or rejects work
  with a clear error; it does not crash the process or grow without bound.
- One slow client or busy actor should not take down the others.
- Failures are normal. Restarts, lost replies, slow storage and rolling upgrades are
  part of the design, not special cases.

### 6. Prove it

- Guarantees have tests that fail when the guarantee is broken, including under injected
  faults.
- Performance work starts from a measurement and ends with one. State where the numbers
  came from and what they do not cover.
- A test that cannot fail, or repeats another, is removed.

### 7. Be easy to adopt and to leave

- `godo` works as a library inside a Go service, or as a server behind one.
- State is ordinary SQLite, and an offline tool can export it without a running cluster.
- Upgrades can roll out without downtime, and breaking changes come with a migration
  path.

## What we will not build

- A general distributed database: no queries or transactions across actors.
- A consensus system, or a required service other than object storage.
- A workflow engine, message broker or chat product inside the runtime.
- More than one writer for an actor. Split a hot actor into several instead.
- User accounts or permission models. We provide hooks; the application decides.

Any of these can be built on top of `godo`.

## Where a new idea belongs

Take the first answer that works:

1. **Application code**, if today's building blocks can do it. Add a recipe if others
   will need it.
2. **An example**, if it teaches a pattern that is hard to get right.
3. **An optional helper package**, if several applications repeat the same difficult
   code. It uses only the public API, and the runtime never depends on it.
4. **The runtime**, only if it cannot be done correctly or efficiently outside it.

## Questions for a design or review

Answer these in the proposal or pull request. Small fixes that change no behavior can
skip them.

1. What real problem does this solve, and who has it?
2. Why can't an application do it with what exists?
3. Does it weaken a guarantee, or need a new service?
4. What is the smallest generic version? Name two unrelated uses.
5. What bounds its memory, disk and work, and what happens at the limit?
6. What happens on a crash, a lost reply, a change of owner and a rolling upgrade?
7. Which test fails if it breaks?
8. What can we remove?

A "no" or "don't know" is a reason to stop and discuss, not to work around the question.

## Changing this document

The vision can be wrong, and it should change when we learn something. It should not
change by accident.

1. Open a pull request that changes only this document. Say what we learned, what we
   give up and which existing features are affected.
2. Merge it before the design or code that depends on it.
3. A reviewer who sees a conflict links the principle. The author then changes the
   proposal or proposes a change here.

Existing code that does not fit is not a precedent. Fix it when there is a good reason
to touch it, and keep the compatibility promises we have made.
