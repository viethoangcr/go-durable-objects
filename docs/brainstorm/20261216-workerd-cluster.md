# godo and workerd: how their clusters handle writes, failures and recovery

**Date:** 2026-12-16 · **Status:** DRAFT · **Decision:** Open

**Recommendation: keep godo’s manifest commit protocol.** Borrow workerd’s
concurrent failure tests, shared routing lookups and parallel recovery. Those
address measurable costs without giving up keyed retries, exact history or
strong read validation.

Scope: godo `ec54fa8` in multi-replica R2 mode and the [self-hosted workerd
2026-12-14 release][wd-config] (`a28e38f`, experimental). Cloudflare’s managed
Durable Objects service is outside this comparison. The question is how to
improve godo while keeping object storage as its only shared dependency.

## How a workerd cluster works

Think of three processes, A, B and C, serving a counter named `alice`. There
is no cluster-wide leader. A could own `alice` while B owns `bob`. Each object
has one serving leader, not three synchronous database replicas. The bucket
provides the coordination primitive: compare-and-swap (CAS), a write that
succeeds only if the version you read is still current.

1. **Join.** Start compatible Workers with `serve --experimental`, a reachable
   `--cluster-addr`, a shared `WORKERD_CLUSTER_BUCKET` prefix and cluster key.
   Each process needs its own writable disk. Only disk-backed namespaces join;
   memory-backed objects stay local. Startup [probes the bucket][wd-proof]
   for conditional writes and listing behavior. Recovery requires strongly
   consistent reads **and listings**. Kubernetes is optional.
2. **Stay live.** Each process publishes its identity, address and absolute
   expiry in `v1/nodes/<node>.json`. A [separate thread][wd-keeper] renews
   a 20-second lease every 3 seconds. A separate membership loop lists and
   reads node records. The process fences itself (stops serving and exits)
   if renewal becomes unsafe, clock skew against the bucket exceeds 2 seconds,
   or a watched event loop stops progressing for 60 seconds. The [timing
   rules][wd-lease] reserve 4 seconds for clock differences and another
   4 seconds for a renewal attempt. The 20 seconds are not a serving budget.
3. **Find or claim.** An HTTP request reaches a Worker on A. Its first call
   through a Durable Object stub resolves `alice`. The runtime reuses a local
   container, shares a cold lookup with concurrent callers, or consults
   `v1/do/<namespace-hash>/<actor-id>/leader.json`. A fresh object opens
   with a conditional create. Two contenders can race; only one wins.
   Normal placement follows demand, not a fixed hash ring. Adding a pod
   does not move live objects to it.
4. **Forward.** If B owns `alice`, A sends the call over a reusable peer RPC
   session. A can use a cached live route while refreshing it in the background
   after 5 seconds. A refusal invalidates the route. A failed connection alone
   does not give A ownership. See [local resolution][wd-resolve],
   [claim rules][wd-claim] and [peer routing][wd-route].
5. **Commit.** B runs the object against local SQLite. Its [WAL capture][wd-capture]
   records changed pages, merges commits into a compressed batch and uploads
   it under that object's epoch (ownership term). The [uploader][wd-push] then
   reads `leader.json` and checks that the epoch still matches. The [output
   gate][wd-gates] holds outputs that depend on confirmed writes until the
   durability check succeeds. This includes read responses reflecting those
   writes, errors, outbound I/O and streamed chunks. A clean, already-proven
   read on a resident leader can avoid bucket I/O.

```mermaid
sequenceDiagram
    participant A as A (ingress)
    participant B as B (owner)
    participant S as Bucket
    participant C as C (successor)
    A->>B: Increment alice via cached route
    B->>B: Commit SQLite and capture pages
    B->>S: PUT log batch in epoch 7
    S-->>B: Stored
    B->>S: GET leader.json
    S-->>B: Epoch 7
    B-->>A: Release result
    Note over B,S: B crashes and its lease expires
    Note over C: Next request arrives at C
    C->>S: Read leader and check B's lease
    S-->>C: Epoch 7, no live owner
    C->>S: CAS claim, epoch 8, from 7
    C->>S: List and fetch epoch 7 snapshot and tail
    S-->>C: Recovery files
    C->>C: Replay in sequence
    C->>S: Upload inherited snapshot for epoch 8
    C->>S: CAS open, epoch 8, from 8
    S-->>C: Opened, ready to serve
```

### Why the claim and open are separate

The [record][wd-record] contains `node`, `epoch` and `from`. `from` means
**last successfully opened epoch**. If C crashes after claiming epoch 8 but
before opening it, the next claimant can take epoch 9 with `from=7`. It
ignores any partial epoch 8. After 8 opens, future restores start from 8.
The [takeover code][wd-takeover] uploads a new baseline for nonempty inherited
state before opening. It can later prune old epochs.

Two orderings explain the durability guarantee:

- B uploads and verifies epoch 7 **before** C's claim. C's subsequent consistent
  listing must include the acknowledged data or a snapshot covering it.
- C claims **before** B's verification. B cannot acknowledge that batch. If
  it uploaded in time, C may still recover it. Once C opens, a delayed upload
  to prefix 7 cannot change epoch 8. **A failed request is not a rollback.**

With SIGTERM, workerd instead fails readiness, drains busy objects first,
finishes or cancels in-flight calls within a budget, flushes and clears
ownership. A call known not to have started can wait and follow the object.
The default stop budget is 8 seconds after any configured shutdown delay.
An unread response body can delay release. WebSockets close on handoff;
a JS RPC call may surface a retryable failure. See [shutdown rules][wd-stop].

## Where godo makes a different trade

| Decision | Self-hosted workerd | godo |
|---|---|---|
| Application model | JS/Wasm Workers, bindings, stubs, SQL/KV and child objects (facets). Async handlers can interleave at ordinary I/O awaits. | Embeddable Go registry; HTTP, gRPC and WebSocket APIs. One serialized SQLite transaction per handler; simpler rollback, less freedom inside a turn. |
| Cold placement | First eligible claimant saves a forwarding hop when it wins. Skewed ingress can concentrate ownership. | [Rendezvous hashing](../../internal/cluster/router.go#L159-L240) spreads keys among compatible peers, potentially adding a hop. Neither balances one hot actor across replicas. |
| Membership | Each instance reads listed records concurrently. Roughly quadratic fleet GETs per discovery round with many live peers; long-dead records without alarms are swept. | [Discovery](../../durable/lease.go#L260-L296) caches immutable peer attributes and uses LIST times only for placement. Historical heartbeat records accumulate, increasing LIST cost over time. |
| Crash detection | Expiry is already in the bucket. A late-arriving contender can take over an expired owner immediately, subject to clock and storage assumptions. | [Two observations](../../durable/lease.go#L207-L250) of the same heartbeat span a full local monotonic TTL. No UTC dependency for ownership; missing heartbeat fails closed. |
| Publication | A new log key per group, then an epoch GET. Avoids overwriting the same leadership key for every batch. Relies on a complete listing to find the tail. | [Immutable LTX and parent link, then manifest CAS](../../durable/history.go#L241-L309). Exact committed head, but a hot mutable key and more writes. |
| Recovery | [List, plan, download up to 16 files concurrently, replay in order][wd-log]. Pays for temporary files and usually a fresh snapshot upload on takeover. | [Follow exact SHA-256-bound links](../../durable/history.go#L132-L186), verify LTX positions and stream into a private file. No LIST dependency for the chain or mandatory resnapshot on transfer; serial dependencies cost time. |
| History | Compaction replaces covered batches and prunes previous sessions. The cluster log serves latest-state recovery. | [Optional seven-day history and offline SQLite export](../r2.md#offline-export-and-retention) at published batch boundaries. Extra receipts, retention and compaction work. |
| Handoff | Waits per object, handles nested object calls, then lets demand claim it. More coordination, fewer unnecessary restores. | [Drains and proactively warms a successor](../kubernetes.md#graceful-shutdown-and-handoff). Can hide cold-start time but spends capacity on objects nobody calls. |
| Peers and deployment | S3-compatible including R2, GCS or Azure. Shared-key MAC authenticates peer connections; traffic is unencrypted. Private network and clock discipline required. | [R2-only CLI](../../cmd/godo/main.go#L60-L66), [TLS 1.3 mutual authentication](../../internal/cluster/peer.go#L27-L46) for peer gRPC. Certificate lifecycle cost; public client ports still need trusted infrastructure. |
| Idle state | Can retain leadership and [resume a dormant database][wd-dormant] on the same node. Hibernatable sockets can survive local actor sleep. Better locality, more retained state. | [Closes idle handles](../../actor/cache.go#L16-L50) while retaining sessions, later releases evictable actors. Streams pin residency. [Durable cursors](../streams.md#reconnect) support replay after process loss. |

### What happens when something goes wrong?

**A dead owner is discovered late.** Suppose B last renewed at 12:00:00,
crashed immediately and nobody touched `alice` until 12:05:00. Workerd can
see the expired lease then. With no prior qualifying observation, godo's
first contender starts its 20-second observation at 12:05:00. It needs a
fresh unchanged GET starting at or after roughly 12:05:20, then a successful
claim and restore. Different contenders may start later still. The
[router](../../internal/cluster/router.go#L248-L326) allows four retries
within 30 seconds; fast rejections can exhaust them well before a TTL.
Neither system promises recovery within 20 seconds of the crash.

Godo's [distributed watchdog](../kubernetes.md#discovery-and-leases) closes
admission at 14 seconds and targets exit at 15 seconds by default, measured
from the start of the last successful renewal. This assumes a progressing
monotonic clock and a scheduled watchdog. The separate one-second UTC
assumption for time-based export does not decide ownership.

**A stale writer wakes up.** In godo, ownership changes and commits compete
on the **same manifest version**. If B publishes first, C must claim against
the updated head. If C claims first, B's old CAS fails even if its local
clock still says it is live. Uploaded but unreferenced LTX files cannot be
restored as commits. A read-only batch also [validates the exact manifest
and version](../../durable/publisher.go#L325-L339). This costs availability
during bucket trouble, even with a perfectly good local database. Workerd
can keep serving already-proven resident reads while its lease holds.

**A reply is lost after incrementing `alice`.** Workerd's application needs
its own stable operation ID and durable deduplication. In godo, retrying the
same key and identical request in the same generation returns the stored
result. Another payload under that key conflicts. [The receipt lives as
long as the generation](../embedding.md#idempotency-and-errors), consuming
space. Neither provides exactly-once external effects. Workerd controls I/O
through runtime gates; godo relies on Go handlers respecting the no-I/O rule.
Use a transactional outbox for required delivery; `AfterCommit` is best effort.

**An idle object has an alarm.** Both keep the schedule in SQLite. Workerd
[indexes by node][wd-alarm], persists new or earlier wakeups before success,
and can leave an early hint for a postponed alarm. Survivors divide dead
nodes' hints by rendezvous hash, registering a replacement before deleting
the old hint. The orphan scan finds entries whose node record disappeared.
Godo stages the exact replacement hint before publication, scans 16 shards
every 5 seconds, and independently [repairs missing entries](../../durable/alarm.go#L77-L110)
on a one-minute schedule. With 100,000 manifests and 100 scheduled actors,
a complete healthy repair pass needs about **100,100 GETs** plus pagination.
That is a per-pass estimate, not an assertion that the pass fits in a minute.
The benefit: even a completely missing index can be rebuilt without client traffic.

## How much bucket work does this buy?

I counted logical store calls with a temporary Go test overlay: one local
peer through the production router and manager, native SQLite, a counting
`storetest.Memory`, warm route, sequential calls, no faults, alarms or
background compaction. The workerd column is derived from source, not a
second benchmark. Counts exclude membership, startup and network retries.

| Operation | godo observed | workerd source path |
|---|---|---|
| 10 independent clean reads | 20 GETs | Can be 0 bucket calls on a resident leader with no pending writes |
| 1 ordinary warm mutation | 1 GET + 3 PUTs; 1 GET + 4 PUTs with PITR | 1 batch PUT + 1 epoch GET |
| 1 exact retry of that mutation | 2 GETs, 0 PUTs; counter unchanged | Application-defined |
| Reacquire released object with snapshot + 100 deltas | 203 GETs + 1 ownership CAS, TXID 101 | For the same file count: list log and snapshot prefixes, download 101 files, plus leadership and new baseline work |

The two GETs are [owner verification before enqueue](../../internal/cluster/router.go#L329-L361)
and [validation before delivering a read-only batch](../../actor/gate.go#L31-L61).
The 203 are two manifest reads, 100 parent links and 101 LTX files. The
reacquisition measurement starts at `Publisher.Acquire`, after release,
without routing or a heartbeat wait. A PITR `.ack` witnesses a successful
CAS for time selection; it is not the commit point. Both systems can group
writes, so the per-group PUT count is not a per-request throughput limit.
These counts do **not** measure R2 latency, prices or relative throughput.

## Which improvements should come first?

Workerd paths below are relative to `src/workerd/server/`. Costs and risks are
relative estimates for the next investment.

### 1. Make overlapping failures reproducible

Workerd varies the completion order of pending bucket calls and crashes nodes
mid-operation, then checks acknowledged history and eventual alarm delivery
(`cluster/dst.rs:5–11`, `cluster/leader-test.rs:751–780`, `cluster/alarms-test.rs:853–887`).
Godo already [simulates faults](../testing.md#distributed-simulation); its
[seeded schedule](../../durable/simulation_test.go#L25-L80) randomizes data
writes but deliberately leaves ownership release deterministic.

**Benefit:** Reproduce races between release, publication and takeover before
changing recovery behavior. **Trade-off:** More CI time and model maintenance;
no direct latency improvement or proof of real R2 behavior.
**Effort:** Medium. **Risk:** Low.

### 2. Share routing lookups and overlap restore downloads

Workerd [shares cold route resolution][wd-resolve] and downloads independent
recovery files concurrently. Godo already shares [activation](../../actor/manager.go#L259-L295)
but concurrent router misses can each read the manifest. Share equivalent
lookups first; never let a cached route authorize a turn or replace a fresh
takeover observation. For slow restores, prefetch verified references within
a byte budget and replay in order. This overlaps data downloads; it cannot
remove the serial parent chain. A hash-bound segment index is a larger
format decision only if that chain dominates measured recovery time.

**Benefit:** Fewer duplicate lookups and shorter restores without changing the
commit point. **Trade-off:** Cancellation, memory and disk pressure; one slow
lookup can delay other callers. Track GETs per activation, p99 time to first
successful response and peak temporary bytes.
**Effort:** Medium. **Risk:** Medium.

### 3. Keep unary calls available during planned handoff

Workerd tests that calls known not to have started can wait for the successor,
while potentially executed calls are not replayed (`tests/cluster/cluster-test.mjs:21–41`).
Godo already [warms successors](../kubernetes.md#graceful-shutdown-and-handoff),
but calls can fail before enqueue and [routing retries](../../internal/cluster/router.go#L243-L326)
can run out during a slow handoff.

**Benefit:** Fewer client-visible rollout failures. **Trade-off:** Waiting consumes
deadline and capacity; misclassifying an ambiguous call risks duplicate effects.
Godo’s existing retry eligibility must still apply.
**Effort:** Medium. **Risk:** Medium.

### 4. Reduce the cost of recovering sparse alarms

Workerd looks for alarm entries belonging to dead or missing nodes
(`cluster/alarms.rs:168–212`). Godo’s [minute-by-minute repair](../operations.md#discovery-repair-and-cost)
reads every manifest, even for actors without alarms. That buys
[recovery from a completely empty index](../../durable/alarm.go#L77-L110).

**Benefit:** Less background R2 traffic when few actors have alarms.
**Trade-off:** Orphan discovery alone cannot find a missing entry. Preserving
independent recovery limits savings; slower repair can delay idle actors.
**Effort:** High. **Risk:** High.

## Decision matrix

Scores range from 1 (least favorable) to 5 (most favorable). Totals are weighted
averages. Operational payoff assumes a large fleet with sparse alarms.

| Criterion | Weight | 1. Simulation | 2. Routing/restore | 3. Handoff | 4. Alarm repair |
|---|---:|---:|---:|---:|---:|
| Confidence in correctness | 35% | 5 | 3 | 3 | 2 |
| Direct operational payoff | 25% | 2 | 5 | 4 | 5 |
| Low engineering cost | 20% | 3 | 3 | 3 | 2 |
| Low regression risk | 20% | 5 | 3 | 3 | 2 |
| **Weighted total / 5** | **100%** | **3.85** | **3.50** | **3.25** | **2.75** |

## Recommendation

**Start with 1, then 2.** Test that every acknowledged state survives a
takeover when a delayed upload, a lost CAS reply, an eviction and a new claim
overlap. For the first performance experiment, compare a burst of concurrent
calls to one cold actor with 100 independent actors. Measure routing, lease
wait and restore separately. If lease wait dominates, investigate bounded
early observation of suspect peers while retaining the full monotonic TTL.

Move 3 up if planned rollouts consume the error budget. Move 4 up if repair
traffic dominates R2 cost; retain an independent bounded sweep and test
total index loss. For mostly idle socket-heavy rooms, evaluate hibernation
against resident-slot pressure before changing the stream model.

Only reconsider the commit protocol if **per-key throttling on `leader.json`**
still dominates after measuring group sizes and tuning the existing
[group window](../r2.md#r2-mode). Switching to an epoch log would also change
how godo proves history completeness, resolves lost replies, retains recovery
points and handles deletion. Removing a manifest write in isolation would
remove the very proof those features use.

## Open questions

- What additional CI time is acceptable for reproducible failure coverage?
- During a planned rollout, how long can callers wait, and how many failures are acceptable?
- What fraction of actors have alarms, and how late may an alarm run after its hint disappears?

[wd-config]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/workerd.capnp#L134-L159
[wd-proof]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/site/docs-site/content/docs/guarantees.md
[wd-keeper]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/keeper.rs#L5-L29
[wd-lease]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/logic/lease.rs#L77-L89
[wd-resolve]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/server/actor.rs#L350-L430
[wd-claim]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/leadership.rs#L199-L291
[wd-route]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/server/cluster.rs#L838-L894
[wd-capture]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/capture.rs#L5-L18
[wd-push]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/leader.rs#L352-L403
[wd-gates]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/io/io-gate.h#L6-L21
[wd-record]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/leadership.rs#L22-L63
[wd-takeover]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/leader.rs#L181-L350
[wd-stop]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/workerd.capnp#L392-L446
[wd-log]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/log.rs#L687-L799
[wd-dormant]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/leader.rs#L569-L604
[wd-alarm]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/alarms.rs#L168-L250
