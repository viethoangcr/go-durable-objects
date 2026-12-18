# RFC: Reduce godo publication costs on R2, Amazon S3 and Azure Blob Storage

**Draft for review · 2026-12-17 · Baseline: godo `ec54fa8`**

## 1. Decision

Keep one authoritative `leader.json` per actor. **Make its conditional update
do more work:** store a bounded journal of recent batch descriptors in the
manifest, optionally including the actual LTX bytes of small batches. Move
older entries into immutable, verified segments only when the journal fills.
This replaces one predecessor PUT per delta with one index PUT per segment.
Small batches can also avoid their individual LTX PUT.

For a warm actor with room in the journal, an inline batch needs **one PUT
without point-in-time recovery (PITR), two with PITR**. The second PUT records
when publication was observed. External batches need one more PUT. Sealing,
claims, alarms, retries and snapshots cost extra. These are design targets,
not measured production rates. The first release should enable the journal
for PITR histories first; do not turn off PITR to hit a cost target.

**Optimize the bill, not the request count.** At the [example rates](#5-economics-and-break-even-tests),
avoiding one PUT or LIST page can pay for 12 additional GETs on R2 or S3,
or 15 on Azure Hot ZRS. Retain verification reads. Start with request
accounting, per-actor batching, sharing a manifest write between compaction
and publication, and removing duplicate scans. Introduce the journal only
if it beats that optimized baseline on **total cost per distinct successful
mutation** at the same durability, recovery and latency objectives.
Implement one protocol with three adapters, one primary store per cluster.
No external coordinator, shared multi-actor WAL or peer replication.

**Durable replies remain the default.** A service may opt selected namespaces
into [write-behind](#optional-write-behind) with a crash-loss target of `X`
seconds. This lets sequential callers share a publication without waiting for
it. A successful graceful shutdown must persist all accepted writes in either
mode. The option works with either storage format on all three providers.

### Changes to the [original proposal](go-durable-objects-proposal.md)

| Original sections | Proposed revision |
|---|---|
| §§1, 3, 5, 6.4, 15.2 | §§3.1 and 15.2 already override PUT-then-GET in §6.4. Keep manifest compare-and-swap (CAS) as the sole commit point. Permit the CAS body itself to carry verified transaction bytes. |
| §§1, 6.1, 8–9 | Relax the output gate only for explicitly provisional replies in opted-in namespaces. Keep single-writer fencing and the durable commit point. Require a flush before planned release. |
| §§4, 5, 8, 9 | Keep monotonic heartbeat observation, epoch fencing, schema-aware routing and mTLS. Optimize handoff and dormancy. Neither a 20-second recovery bound nor millisecond handoff is established. |
| §§6.1–6.3, 6.5–6.7, 7 | Keep serialized SQLite turns, LTX, ordered output, idempotency, offline export and independent alarm repair. Change storage layout, batching policy and maintenance scheduling. |
| §§10–11 | Replace fixed multipliers, zero-cost reads and inferred capacity with counted operations, byte budgets and prices per provider. No language rewrite. |
| §§12–15 | Extend the existing fault simulations, require real-provider conformance and use a reader-first format rollout. Keep availability objectives separate from durability. |

## 2. What costs money today

The [publisher](../durable/history.go#L199-L309) uploads the LTX, creates a
SHA-256-bound predecessor `.json`, conditionally advances the manifest, then
attempts a create-only `.ack` for PITR. A [warm routed invocation](../internal/cluster/router.go#L329-L361)
also reads the owner before enqueue. A [read-only group](../actor/gate.go#L31-L61)
validates the manifest before releasing its results. A mutation key replay
uses SQLite, not a separate per-key object.

| Current path | PUTs | GETs | Scope |
|---|---:|---:|---|
| Warm routed mutation, legacy | 3 | 1 | One new delta, cached route |
| Warm routed mutation, PITR | 4 | 1 | Includes confirmation attempt |
| Warm clean read or exact retry | 0 | 2 | One call per read-only group; healthy receipt |
| Released actor acquisition, `d` deltas | 1 | `2d + 3` | Claim, snapshot, `d` links, `d` deltas, final validation; excludes routing and release |
| Successful ordinary PITR compaction | 3 | 2 | Snapshot, index, both readbacks, manifest CAS; no repair or retry |
| New or changed nonempty alarm hint | +1 | 0 | Additional pre-CAS write for the final hint, including postponement |

These rows exclude discovery, retries and unrelated work. An empty generation
also has a [separate runtime baseline](../actor/turn.go#L106-L145): snapshot
and CAS, plus a receipt if enabled. A cold first read is not free. An idle
release and later claim cost two manifest writes even before replay.

**Check against the implementation.** A temporary counting wrapper over
`storetest.Memory` used one local routed peer, native SQLite, a single-row
counter, separate sequential calls and no background compaction. After route
warmup, one new mutation produced 3 or 4 PUTs and 1 GET; ten reads produced
20 GETs; the exact retry produced 2 GETs and no PUT. Reacquiring the released
baseline plus 100 deltas returned TXID 101 with 203 GETs and one CAS. These
are logical calls, not observed provider bills. See [restore](../durable/history.go#L132-L186),
[acquisition](../durable/publisher.go#L196-L269) and [snapshot staging](../durable/compact.go#L314-L332).

### Why not simply copy workerd?

The experimental self-hosted [workerd uploader][wd-push] at `a28e38f` groups
changes, writes a batch under an epoch-specific key and then reads the epoch.
[Takeover][wd-take] recovers the last opened epoch and normally uploads an
inherited snapshot before opening a new epoch. [Restore][wd-log] lists files
and downloads up to 16 concurrently. This avoids rewriting a hot leadership
key on each group. Its ordinary one-PUT/one-GET path is a source comparison,
not a benchmark of managed Cloudflare Durable Objects.

Under the store's consistency and durability assumptions, a successor that
claims after the check must see the earlier upload or a covering snapshot.
But a valid prefix ending at batch 99 looks the same whether batch 100 never
existed or disappeared after acknowledgement. A hash chain detects interior
gaps, not a missing final suffix without a trusted head. Periodic checkpoints
leave that ambiguity between checkpoints. They also cannot reconstruct a
lost post-CAS observation time. Retain godo's independent head, including
the schema and alarm projection, rather than making LIST the commit record.

| Alternative | PUTs per group (without / with PITR) | Decision |
|---|---:|---|
| Tune existing format only | 3 / 4 | Ship first. Helps overlapping requests, not isolated writes. |
| Package parent with LTX, or combine parent with PITR receipt | 2 / 3, before archival work | Fewer objects, but retiring LTX must not remove settlement evidence. A post-CAS parent also needs a recoverable copy in the manifest until receipt creation. |
| Bounded journal with optional inline LTX | 1–2 / 2–3, plus seals | Prototype. Same commit rule for small and large batches, separate lifetimes for evidence and data. |
| Epoch-only log | 1, without equivalent PITR proof | Research only if same-key contention dominates. Requires a different recovery contract and a new proof for deletion, alarms, schema and export. |

## 3. One portable storage contract

Today [configuration](../internal/config/config.go#L78-L107) parses all three
schemes, but [godo](../cmd/godo/main.go#L60-L66) and [doctl](../cmd/doctl/main.go#L82-L93)
reject non-R2 URLs. [Open](../durable/publisher.go#L46-L74) and
[Export](../durable/export.go#L133-L142) construct R2 clients directly.

**S3 and Azure below are required implementation targets, not current support.**

| Proposed profile | Client and endpoint | Conditions and listing |
|---|---|---|
| `r2://bucket/prefix` · R2 Standard | Existing signed S3 endpoint, region `auto`, path-style addressing | [Conditional PutObject][r2-cas], `ListObjectsV2` with continuation tokens; use the [uncached API][r2-consistency]. |
| `s3://bucket/prefix` · Amazon S3 Standard, general purpose bucket | AWS SDK for Go v2, regional endpoint, SigV4, default credential chain including workload roles | [Conditional PutObject][s3-cas], [ListObjectsV2][s3-list] through `NextContinuationToken`; [single-key atomicity and consistent GET/LIST][s3-consistency]. |
| `az://container/prefix` · Azure GPv2 Hot, flat namespace, block blobs, ZRS where available | Azure SDK for Go, explicit storage account and primary Blob endpoint, Microsoft Entra workload identity | [Conditional Put Blob][az-cas] with `BlockBlob`; flat [List Blobs][az-list] until `NextMarker` is empty, even after a short page. [ETag concurrency and strong consistency][az-consistency]. |

Introduce one provider factory for both commands and embedders. Preserve
existing R2 configuration and `-local` behavior. Give the publisher independent
lease and data transports; give `doctl` only a read client, with no write
probe, lease, maintenance or migration. Support streaming reads, seekable
create-only snapshot uploads, paged prefix walks and exact-key immutable
deletion in addition to the [core Store](../internal/store/store.go). Fail
startup for missing required capabilities. Update deployment and identity
examples for each backend. Never fall back to a different provider on error.

**Rules every adapter must pass:**

- Create with `If-None-Match: *`; replace only with `If-Match` on the exact
  ETag obtained with that body. Return the successful write's ETag. Treat it
  as opaque, not a checksum, timestamp or globally unique version. Every new
  mutable transition changes the body with a fresh nonce; retries reuse the
  same guard, bytes and nonce. Use one condition per write. No multi-key atomicity.
- A definite failed condition on the first attempt is a rejection. R2 uses
  412. [S3][s3-put] can also return `409 ConditionalRequestConflict` or a
  missing-key 404 on guarded replacement: re-resolve, never rebase a stale
  write. [Azure][az-errors] can report `409 BlobAlreadyExists` for creation;
  distinguish it and [412 ConditionNotMet][az-common] from lease, policy and
  other errors. Match operation and service code, not just HTTP status.
  Only a confirmed object absence counts as missing; [S3 can return 403][s3-get]
  without list permission. Never treat permission failures as empty actors.
- Disable automatic write retries that hide earlier outcomes. A lost response,
  untrusted success without a valid version, or potentially applied failure
  enters [settlement](../internal/store/settle.go). A later 404, 412, timeout
  or empty LIST does not prove non-commit. Retry explicit throttling only
  within the caller's budget with jitter. Keep control traffic isolated.
- Keep the [mandatory startup probe](../internal/store/probe.go) on a unique
  key: create, list, reject duplicate, read back, update, tombstone, reject
  stale guards and verify bodies and versions. Probe the actual configured
  endpoint. Check every list page and reject malformed or looping tokens.
  Assume neither sorted pages nor one atomic snapshot across pages.
- Store protocol fields in the body, not provider metadata. Preflight every
  generated key including the prefix: [R2][r2-limits] and [S3][s3-keys] limit
  keys to 1,024 bytes; also enforce [Azure naming and segment rules][az-names].
  Use portable ASCII path segments for new layouts. Never silently normalize
  an existing prefix or shorten an actor ID. Use single-request PUTs for now:
  the 1,152 MiB snapshot cap fits [S3][s3-size], R2 and [Azure Put Blob][az-put]
  (service version 2019-12-12 or newer). Avoid SDK auto-multipart/block staging.
- One exclusive prefix, no external mutation or age expiry of live objects.
  Never delete manifests or heartbeats. Versioning, soft delete and backups
  can retain bytes after logical deletion; cost them separately. No reads
  from secondary replicas, CDNs or asynchronous mirrors. S3 Express One Zone,
  hierarchical Azure accounts and arbitrary S3-compatible endpoints need
  separate qualification. [Azure ZRS][az-zrs] is not regional failover.

## 4. Proposed journal format and publication

Use a new **manifest encoding**, not a second ownership key. Preserve the
existing `<prefix>/v1/meta/do/<namespace-hash>/<actor-id>/leader.json` and
its CAS history. The format discriminator is distinct from the actor schema,
binary release, generation and bucket prefix. Keep the runtime baseline,
raw external `.ltx` files, verified snapshots and post-CAS receipts.

| Record | Contents and lifetime |
|---|---|
| Manifest | Existing transition, generation, owner, epoch, tombstone, snapshot and exact head; format tag, latest sealed index reference and ordered open journal. Preserve across claim/release. |
| Batch descriptor | Actor/generation-bound operation ID, original epoch, batch number, LTX pre/post positions and TXID range, SHA-256, length, committed schema, exact alarm hint and time fences. Bind the previous logical descriptor by hash. |
| Sealed index | Ordered descriptors, physical locations, predecessor index reference and covered range. Hash-bound to its successor or manifest. Retain metadata for live-generation settlement independently of payload GC. |
| Payload pack | Length-delimited original LTX byte strings for the inline entries of one sealed index. Each descriptor has offset, length and digest; index binds whole pack. Never combine actors or generations. |
| Confirmation | One create-only proof per PITR batch, bound to the stable logical descriptor and observed time. The key and digest must survive movement from inline to packed storage. |

Use compact, distinct key kinds under the existing generation data prefix,
e.g. `seg/<desc-epoch>/<asc-end-txid>-<operation-id>.idx` and `.pak`.
Reserve fresh seal IDs; derive keys from validated components, never arbitrary
paths. Extend the [canonical key parser](../internal/store/keys.go#L159-L193),
size checks, collector and export together. Keep the **logical descriptor**
independent of location: moving bytes changes the index digest, not the
operation identity, previous hash, receipt or snapshot source identity.

**Contract change:** [Session.Publish](../actor/actor.go#L103-L112) currently
requires staging an immutable LTX before advancing the head. Revise that
contract before enabling inline writes: every committed byte must either be
in the atomic manifest body or reachable by a verified immutable reference.
An inline entry is logically immutable; every later transition preserves it
or replaces it with a verified equivalent until safe reclamation. Preserve
the Go method signatures. Use immutable encoded values or deep copies when
freezing manifests: adding a slice invalidates today's struct comparisons
and shallow copies could mutate an outstanding CAS or snapshot. Compare
canonical bytes and guard versions, including in settlement and release.

### Append and seal

1. Execute serialized turns and record the complete request fingerprint,
   result and durable events in the same transaction. Fold the group into a
   verified LTX against the expected position. Only one publisher advances
   an incarnation. Never publish from speculative SQLite state after a failure.
2. Check the prior PITR receipt, replay limits, lease, generation, owner,
   epoch, schema and base head. Start with descriptors only; enable inlining
   separately. Trial bounds: **16 KiB encoded manifest, 16 descriptors,
   3 KiB raw inline candidate**. These are test parameters, not defaults.
   Measure the complete canonical body, including base64 expansion, variable
   alarm paths, framing and reserved space for snapshot/ownership changes.
3. If appending would overflow, seal the **already committed** open journal.
   Create the pack if needed, then the index. Read back and verify both
   against the prior manifest, including ordering, hashes, offsets and ranges.
   Stage the replacement pointer in memory. Keep the old manifest authoritative.
   A seal does not publish a transaction or reset the snapshot replay limit.
4. Inline the new LTX if eligible; otherwise stage a unique create-only raw
   LTX and record its reference. If even one external descriptor cannot fit,
   reject before publication; prove worst-case descriptor fit before rollout.
   Stage a new nonempty alarm hint under the old transition guard before CAS.
   Derive its key from the actor, generation and unique schedule ID. The
   manifest's head must project the same hint as the final SQLite transaction.
5. **One conditional manifest PUT** installs any seal, appends the new entry
   and advances the exact head together. Check the original version and fresh
   transition ID. No separate CAS for rollover. The store accepting this
   transition is the commit point. A speculative upload alone is never visible.
6. After positive proof, attempt the PITR receipt and apply the existing
   output gate to all durable outputs. Check lease validity, broadcast durable
   events in order, then release outstanding results, including errors and
   dependent reads. Never reply twice. A clean group still validates the exact
   manifest and version. `AfterCommit` remains best effort. Required
   external delivery uses a transactional outbox and recipient deduplication.

```mermaid
sequenceDiagram
    participant P as Actor publisher
    participant S as Primary object store
    Note over P: Local group verified against head H
    opt Journal full
        P->>S: Create pack if needed and sealed index
        P->>S: Read back and verify staged objects
    end
    opt External payload or new alarm hint
        P->>S: Create each required immutable object
    end
    P->>S: CAS manifest from H to new head
    alt Applied or exact publication proven
        opt PITR enabled
            P->>S: Create post-commit observation
        end
        P->>P: Check lease and release gated outputs
    else Unresolved or fenced
        P->>P: Stop incarnation and withhold speculative outputs
    end
```

**Example:** the manifest holds batches 41–48. Publishing 49 first writes and
verifies the immutable representation of 41–48. Until CAS, a claimant sees
41–48 inline. After CAS it sees the index for 41–48 plus 49. A failed seal
cannot remove 48. A failed CAS may leave staged objects, never a shorter
committed history. Do not force a seal on idle close, release or takeover.

### Safety and recovery obligations

| Race or failure | Required outcome |
|---|---|
| Takeover races publication | Both CAS the same version. If publication wins, the claimant must reread its head. If takeover wins, the old guard fails. No new baseline upload solely because the owner changed. |
| Reply lost, head later superseded | Find the exact operation and descriptor in the same generation's reachable journal, sealed indexes or legacy chain. A newer TXID, upload, or staged index alone is insufficient. If unproven return unknown. A proven old batch does not revive its session. |
| Cleanup races a delayed PUT | Consume only the original guard or release the exact attempted transition as in [release](../durable/publisher.go#L386-L407). Never adopt a newer same-boot session's guard. |
| CAS succeeded, receipt missing | Mutation stays committed. Strong reads and latest export use the verified head. Block time selection through missing proof, unsafe collection, further head advance and compaction until repair. Repair uses a later observation, never backdates. |
| Missing or damaged pack, index or delta | Fail any recovery that needs it. Do not truncate to a shorter prefix, prefer an orphan, or synthesize an empty database. |
| Compaction races a seal | Freeze a published source descriptor and snapshot predecessor. Verify replacement snapshot and history index. Under the publication lock, recheck generation, epoch, source coverage and old snapshot. CAS only the snapshot update onto the current journal, preserving a newer tail. |
| Delete and recreate | CAS a tombstone using the original generation token. Remove inline user bytes from the tombstone, retain fencing identity, advance epoch and recreate under a fresh generation. Old hints, operations and staged packs cannot enter the new history. |

**Restore and export.** Resolve the exact target from the manifest. Traverse
the open journal and hash-bound indexes back to a covering snapshot; stop
at the snapshot boundary, not at the start of the generation. Verify every
required predecessor, range and digest. Reject cycles, overlaps, gaps and
oversized lengths before allocation. Prefetch only known immutable objects
under global byte, disk and concurrency limits. Apply in order, checking each
[LTX position and checksum](../internal/ltxlog/restore.go#L65-L145). Install
only at the requested head. Revalidate the live guard before serving;
[offline export](../durable/export.go#L144-L184) checks SQLite integrity,
schema and current generation without claiming or migrating. It must use
the captured journal or its verified successor, never mix unrelated views.

**PITR and retention.** Keep [confirmed-by semantics](r2.md#offline-export-and-retention):
seven days, published batch ends only, no fabricated pre-upgrade times.
Retain the one-second UTC error allowance on all three backends for time
selection and collection; it does not authorize takeover. Keep the verified
snapshot at or before the cutoff and everything needed since, even for idle
actors. Keep the current head indefinitely. Retain any pack that straddles
the floor. A pack is collectible only when a verified replacement covers
**every** entry and no retained restore needs any of them, or the generation
was retired. An index must remain traversable without fetching expired packs.
Never delete a live-generation settlement index just because its
payload expired. Charge the resulting metadata growth. Only delete exact
keys proven permanently unreachable; uncertain candidates stay. Never infer
orphanhood from age, a listing gap, or a pack's final TXID alone.

Preserve [PITR replay barriers](../durable/compact.go#L148-L172): at 512
deltas or 240 MiB, compact before another group. Count logical LTX bytes
including inline and packed bytes, not just external files. Snapshot links
must locate the corresponding logical descriptor even after a seal. Bound
history scans by checked monotone batch descent, pagination and cancellation.
Keep the 16 MiB batch cap and account for temporary buffers and larger GETs.

## 5. Economics and break-even tests

Published example rates checked **2026-12-17**, USD per million ordinary
small requests. These are marginal prices before free allowances, rounding,
discounts, tax, storage, transfer, encryption services and compute.

| Profile | PUT | LIST page | GET | Source |
|---|---:|---:|---:|---|
| R2 Standard | 4.50 | 4.50 | 0.36 | [Class A and B][r2-price]; a failed 412 PUT can still be billed |
| S3 Standard, `us-east-1` | 5.00 | 5.00 | 0.40 | [AWS rate file][s3-price], `Requests-Tier1` and `Requests-Tier2` |
| Azure General Block Blob v2, Hot ZRS, `eastus` | 6.25 | 6.25 | 0.40 | [Retail query][az-price] and [operation categories][az-billing]: $0.0625 and $0.004 per 10,000 |

**Decision rule for every optimization:** compare the change in cost at the
target provider's current rates, not the change in total requests. At the
rates above, one PUT or LIST page costs as much as **12.5 GETs on R2 and S3**
or **15.625 GETs on Azure**. For example, replacing one PUT with 13 extra GETs
per mutation costs $0.18 more on R2 and $0.20 more on S3 per million mutations,
but saves $1.05 on Azure. Replacing a PUT with a LIST page saves nothing here.

For each candidate, report before/after billable attempts by operation and
purpose over the same workload, including background work. Multiply each
count by its own unit price, then include changes in stored bytes, transfer
and compute. Prefer extra reads when they lower total spend and still meet
latency and recovery budgets. Never trade away a correctness check for cost.

Let `N` be distinct committed mutations, `B` publication groups, `X` external
delta uploads, `I` sealed indexes, `P` packs, `C` confirmation writes and `G`
admission/route GETs. For successful, fault-free ordinary writes:

```text
current PUTs = 3B + C                proposed PUTs = B + X + I + P + C
current GETs = G                     proposed GETs = G + I + P
USD per million mutations = (PUTs × PUT rate + GETs × GET rate) / N
```

The proposed path lowers request spend when `(2B − X − I − P) × PUT rate`
exceeds `(I + P) × GET rate`, assuming the same grouping and routing.
Count every actual retry, failed attempt, hint, claim, release, baseline,
snapshot, repair and LIST separately for the full bill. For idle fleets,
report absolute monthly spend even when `N = 0`.

For a full workload comparison use **candidate minus baseline** counts over
the same observation period. Count each conditional PUT once, including CAS;
count LIST by billed page, not by scan or object. Use rates per million:

```text
Δ request USD = (ΔPUT × PUT rate + ΔLIST × LIST rate + ΔGET × GET rate) / 1,000,000
Δ total USD   = Δ request USD + Δ other billed operations + Δ storage + Δ transfer + Δ compute
```

Use actual billing units and allowances for the final comparison. Include
recovery, backfill, retained versions and a full maintenance cycle. If the
estimated saving is smaller than measurement variability, keep the simpler
path. Never put price lookups in the commit or recovery path.

| Scenario per million warm mutations | PUTs/mutation | GETs/mutation | R2 | S3 | Azure |
|---|---:|---:|---:|---:|---:|
| Current legacy, one per group | 3 | 1 | $13.86 | $15.40 | $19.15 |
| Current PITR, one per group | 4 | 1 | $18.36 | $20.40 | $25.40 |
| PITR, all external, 16 groups/index | 3.0625 | 1.0625 | $14.16 | $15.74 | $19.57 |
| PITR, all inline, 8 groups/seal | 2.25 | 1.25 | $10.58 | $11.75 | $14.56 |
| Non-PITR experiment, all inline, 8 groups/seal | 1.25 | 1.25 | $6.08 | $6.75 | $8.31 |
| Current PITR, 5 mutations/group | 0.8 | 1 | $3.96 | $4.40 | $5.40 |
| PITR, 5 mutations/group, all inline, 8 groups/seal | 0.45 | 1.05 | $2.40 | $2.67 | $3.23 |

These are steady-state scenarios, rounded half up. One admission GET per
mutation, one receipt per PITR group, one readback per index/pack. Larger
groups may stop fitting inline. Do not assume both multipliers apply.
At 1,000 mutations/s for 30 days, multiply the **unrounded** per-million
rate by 2,592. For example current unbatched PITR is $47,589.12 on R2;
five per group on the current format is $10,264.32. Neither is a forecast.

For comparison, one PUT and one GET cost $4.86, $5.40 and $6.65 respectively
per million unbatched operations at these rates. To get **below one PUT per
mutation** with PITR and eight inline groups per seal, the mean group must
exceed 2.25 mutations. For sparse, already-warm actors, batching cannot change
the two-write inline floor in this design. For actors evicted between writes,
count the two ownership writes as well. Larger manifests also make every
route miss, read validation, repair read and ownership change more expensive
in bytes. Compare the cost of rewriting that tail against the saved requests.

### Check the inline threshold against real delta sizes

In the local counter run, keys `1` through `100` each incremented one row
and returned an empty result. The **encoded** deltas ranged from 315 to
10,339 bytes. Simulate packing these lengths in order, starting empty:
reserve 4 KiB for fixed fields, allow 12 KiB for up to 16 entries, charge
512 bytes per descriptor plus `4 × ceil(raw_bytes / 3)` for eligible base64
data. Seal before overflow; no final forced seal. This is a sizing model,
not a measured encoder or a guarantee that 512 bytes covers every key.

| Inline cap | External | Indexes | Packs | PITR PUTs / 100 | GETs / 100 | GETs per restore | R2 | S3 | Azure |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Off | 100 | 6 | 0 | 306 | 106 | 109 | $14.15 | $15.72 | $19.55 |
| 2 KiB | 54 | 11 | 9 | 274 | 120 | 77 | $12.76 | $14.18 | $17.61 |
| 3 KiB | 28 | 20 | 19 | 267 | 139 | 70 | $12.52 | $13.91 | $17.24 |
| 4 KiB | 2 | 32 | 32 | 266 | 164 | 69 | $12.56 | $13.96 | $17.28 |
| 5 KiB | 1 | 32 | 32 | 265 | 164 | 68 | $12.52 | $13.91 | $17.22 |

Prices are foreground USD per million mutations at this mix, **excluding**
the separate restore column. Model a released actor with all 100 deltas
since its baseline: two manifest GETs, one snapshot GET, one GET per index,
pack and external LTX (`3 + I + P + X`), plus one claim PUT. Fetch a pack once,
not once per entry. Inline bytes still in the manifest need no further GET.

Moving from 3 to 4 KiB saves one PUT but adds 25 GETs per 100 mutations.
Moving from 3 to 5 KiB saves **two** PUTs for those same 25 GETs: a tie on
R2 and S3, a $0.025 saving per million mutations on Azure before rounding.
One full restore after the 100 writes saves two more GETs at 5 KiB, a small
advantage that larger manifest transfers could erase. Do not pick a universal
cap from this trace. Test actual encoded sizes, alarm keys, chat events,
incompressible data and measured restore frequency before choosing a policy.

### When to spend a write to save reads

An ordinary standalone PITR compaction costs three PUTs and two verification
GETs. If its only benefit is reducing future restore GETs, it must avoid at
least **40 GETs on R2 or S3, or 49 on Azure** to lower request spend. Sharing
the manifest CAS with an already required mutation lowers those thresholds
to **28 and 34** respectively. These are strict break-even counts:
`floor(extra PUTs × PUT rate / GET rate + 2) + 1`. Use expected *cumulative*
GETs avoided before the next required snapshot, not the length of the tail.
Price retained bytes, snapshot transfer and extra retries separately. Apply
this test only to discretionary compaction; replay bounds, integrity checks,
retention obligations and recovery deadlines always take precedence.

## 6. Improvements independent of the format

### Optional write-behind

**Proposed service configuration**, for example on a service with `telemetry`
and `orders` namespaces:

```sh
WRITE_BEHIND_WINDOWS='{"telemetry":"5s","orders":"0s"}'
```

Expose the same duration as `actor.Definition.WriteBehindWindow` for Go
services. Omitted or zero means **durable**: even with `GROUP_COMMIT_WINDOW_MS`,
replies wait for publication. A positive `X` permits **provisional** replies
after local SQLite commit. Use it for replaceable data such as sampled
counters, not orders. Reject invalid durations, unknown namespaces and use
with `-local`. Require matching policy on all serving peers; drain before a
policy change. Clients cannot weaken the service policy per request.

**What can be lost.** A node crash during healthy operation can roll back
the last `X` seconds of provisional writes. A read on that owner can see
those writes and a read after failover can see an earlier value. Ownership,
turn order and CAS fencing stay the same. Only the published prefix survives
recovery, appears in offline export or contributes PITR boundaries. Never
promote a leftover local database on restart.

`X` is a **publication deadline measured from the oldest unpublished local
commit**, not a sleep between uploads. A timer alone cannot guarantee a hard
wall-clock bound if the store is unreachable or the process pauses longer
than `X` before crashing. Check the deadline before every provisional reply,
including after a pause. Stop admission on a missed deadline, alert and
report the oldest unpublished age. This bounds the **span** of provisional
writes at risk to one window per actor, but those writes can then be older
than `X` at loss. Use durable mode if that is unacceptable. Fencing or an
unrecoverable local failure can also lose the
unpublished suffix; fail closed rather than replaying it under another owner.

**First implementation:**

1. Keep one dirty group per actor and separate local and published heads.
   Capture complete LTX bytes, fingerprint and result before replying. Check
   the live lease and validate the exact published guard before releasing a
   provisional group of replies. Mark local results, including dependent
   reads and retries, `provisional` across transports and forwarding. Add the
   marker outside the stored result. A lost key row can allow re-execution;
   callers must still retry with the same key and bytes. Published keys keep
   their existing guarantees.
2. Start a monotonic timer on the first dirty turn, even if no more calls
   arrive. Reserve time within `X` for scheduling, LTX folding, staging, CAS
   and settlement. Later turns never reset the deadline. Flush early on byte,
   WAL, replay or pending-age pressure. If there is insufficient budget,
   switch to synchronous publication or apply backpressure. Pin the actor and
   charge retained bytes independently of [caller lifetime](../actor/manager.go#L353-L360).
   Cancellation after a reply cannot cancel the flush. Clean actors do no
   periodic writes.
3. Pause new turns during flush. Publish the contiguous group via the usual
   CAS and PITR protocol. Resolve lost replies using the same proof as §4;
   never advance the published head on an upload alone. On uncertainty stop
   serving the incarnation. Keep baselines, migrations, alarm changes and
   delivery, stream events, outbox dispatch and `AfterCommit` behind the
   durable gate. Force publication through any such turn before replying.
   Let the service mark individual methods `RequireDurable` even in this
   mode. Flush before a strong read and validate the committed head. A
   durable mutation publishes the entire preceding prefix with its result.
4. **Graceful shutdown is a durability barrier.** On SIGTERM or application
   close, stop admission (including forwarded calls and alarms), finish
   accepted turns and flush every dirty actor immediately, including idle
   ones. Keep lease renewal and storage clients alive until publication is
   proven. Only then release that actor and allow planned handoff, eviction
   or local cleanup. Apply the same barrier to ordinary idle eviction. Extend
   [drain](../actor/manager.go#L404-L442) to return errors to the
   [server](../cmd/godo/main.go#L268-L303) and embedders. Budget for the
   entire dirty set at bounded concurrency. A timeout, fencing or unresolved
   CAS must fail shutdown visibly, never report a clean drain. Forced
   termination follows crash semantics.

**Cost example.** With `X = 5s`, reserving one second to publish leaves up
to four seconds to accumulate writes. Suppose a warm actor averages 40
mutations per flush on today's PITR format. Count one admission GET and
one extra guard GET per mutation, even if validation can be shared. Four
PUTs per flush give `0.1 PUT + 2 GETs` per mutation: **$1.17 on R2, $1.30
on S3 and $1.43 on Azure** per million, versus $18.36, $20.40 and $25.40
for unbatched durable replies. At one mutation per flush the extra GET
only adds cost. Compare against tuned durable batching at the same load;
include early and shutdown flushes, retries and maintenance. Report
provisional replies separately from distinct published mutations. Never
count lost writes as savings.

### Other optimizations

1. **Count attempts at the transport.** Extend [telemetry](../internal/telemetry/telemetry.go)
   with request and byte counters by provider, operation, bounded purpose and
   outcome; count SDK retries and every page. Track new commits, replays,
   group size, seal occupancy, restore bytes, same-key throttles, repair age
   and retention backlog. No actor IDs, raw keys or secrets as labels. Reconcile
   with provider metering. Count storage including retained links, receipts,
   inactive generations, idempotency rows, noncurrent versions and soft deletes.
2. **Batch hot actors first.** The [turn loop](../actor/gate.go#L64-L129)
   already overlaps one publication with a pending group. Compare windows
   of 0, 2, 5, 10 and 20 ms under identical traffic. Trial adaptive waiting
   only within an opted-in cap; flush on pressure, deadline risk, drain or
   maintenance barrier. Keep one transaction and key per mutation. Grouped
   intermediate TXIDs are not PITR points. Sparse actors gain nothing from
   waiting. [R2 documents a same-key concurrent-write limit][r2-limits];
   the journal still rewrites `leader.json`. Test 429s during claim, commit,
   compaction and release, rather than inferring an actor throughput limit.
3. **Share an optional compaction CAS.** Today [ordinary compaction](../durable/compact.go#L269-L291)
   installs a verified snapshot with a separate manifest PUT. Trial keeping
   one verified candidate briefly under the session lock and installing it
   in the next mutation's CAS. Keep both readbacks. Recheck the original
   generation, owner, epoch, prior snapshot, confirmed source and contiguous
   tail under the current guard at publication. Preserve all later deltas
   and count their bytes. The [legacy bridge](../durable/history.go#L272-L300)
   is a precedent, but its tail reset is unsafe for a snapshot with intervening
   commits. A staged candidate never advances the GC floor or bypasses a write
   barrier. Fall back to standalone installation on a bounded timer, drain or
   replay pressure if still valid; discard superseded candidates. On an
   ambiguous combined CAS, settle the exact transition or reachable mutation;
   never infer snapshot installation from the mutation alone. Count discarded
   uploads and retries against the one PUT saved per successful pairing.
4. **Limit activation churn.** Keep existing idle handle close. Trial a
   bounded same-boot dormant cache for repeatedly evicted actors: close the
   database only at a verified position, retain ownership and charge disk,
   memory and descriptors. Resume only on an exact manifest/lease match and
   local checksum verification. On pressure or drain, release safely; after
   restart discard local files. Never drop streams or callbacks to reclaim a
   slot. Measure avoided claims/releases against slower redistribution.
5. **Reduce reads and failover delay.** Coalesce equivalent cold routing
   lookups, not just activation. Refresh advisory routes off the request path;
   invalidate on refusal. Keep boot ID, epoch and schema checks. Share strong
   validation only across a closed group whose reads precede the validation.
   Never serve from a cached lease alone. Start bounded observations of
   suspected failed peers early; still require [two fresh observations](../durable/lease.go#L207-L250)
   spanning a full monotonic TTL on the same contender. Parallel downloads
   reduce potential latency, not request count.
6. **Improve handoff.** During [planned drain](kubernetes.md#graceful-shutdown-and-handoff),
   let provably undispatched calls wait for release within bounded slots and
   original deadlines. Prioritize hot successors; skip wasteful cold warmups.
   Preserve one-hop forwarding, ambiguous retry eligibility, overload behavior
   and [stream reconnect from the last applied sequence](streams.md#reconnect).
7. **Make alarm work proportional to demand.** Today [16 scans every 5s](../durable/scanner.go#L47-L70)
   imply 8,294,400 first-page LISTs per 30 days (~$37.32 on R2) at nominal
   cadence. [Future hints are skipped, not an end-of-walk marker](../durable/alarm.go#L44-L75).
   Trial time-bucketed prefixes with explicit overdue catch-up, late insertion
   checks and an independent sweep. Account for empty-prefix LISTs. Keep
   pre-CAS staging for earlier **and later** replacements, exact generation
   and hint checks, SQLite due-time validation and at-least-once delivery.
8. **Bound independent repair.** [Each complete pass](operations.md#discovery-repair-and-cost)
   reads one manifest per actor and one hint per active schedule. For 100,000
   manifests and 100 schedules, 43,200 completed passes would cost $1,556.76
   in R2 GETs alone per 30 days. The serial walk may finish far fewer. First
   skip unrelated namespaces only when registry coverage is proven. Partition
   audits with bounded cursors, retry missed ranges and measure oldest unaudited
   partition. Do not lengthen the missing-hint recovery objective silently.
   Node orphan adoption alone cannot recover a completely empty index.
9. **Stop redundant collection.** [Every publisher schedules collection](../durable/compact.go#L131-L146)
   after one hour and then daily. First assign the existing walk to one
   healthy peer by rendezvous hash, with takeover and periodic retry. For
   three peers and a one-page prefix this cuts three LISTs to one; splitting
   it blindly into 64 prefixes would instead cost at least 64 LISTs. Only
   partition when scan duration or workload warrants it. Assign prefixes by
   rendezvous hash, e.g. initial namespace-hash characters and, for a large
   namespace, actor-ID subprefixes. Measure skew and empty-list overhead.
   Filtering after a full walk saves no LISTs. Restart incomplete ranges on
   reassignment. Overlap is safe only with the [same deletion proof](../durable/retention.go#L21-L72).
   Do not copy workerd's expired-node cleanup: missing heartbeats fail closed.

## 7. Rollout and evidence required

| Stage | Deliverable | Gate before proceeding |
|---|---|---|
| 0 | Instrument current format; extend [seeded simulation](testing.md#distributed-simulation) with [workerd-style scheduling][wd-dst] of outstanding operations | Reproduce by seed and trace. Vary completion order of GET, LIST, PUT, release and delete; crash at each wait. Compare with an independent acknowledged ledger. |
| 1 | Shared adapter factory, existing format on all three providers | Run the matrix below against isolated real prefixes. Report emulators separately. No fallback to R2 or cross-cloud dual writing. |
| 2 | Batching, shared compaction CAS, routing, handoff, bounded maintenance and dormancy experiments | Compare one change at a time using §5 at matched load and service objectives. Require safe fallback with no next write, concurrent append, lost combined CAS reply, takeover and a full replay tail. |
| 2a | Independent write-behind opt-in, initially on the existing format | Pass the crash and clean-drain matrix below before enabling any namespace. Repeat for the journal. No dependency on enabling this option for subsequent stages. |
| 3 | Read both formats in server, collector, repair tools and `doctl`; writes unchanged | Golden bytes, maximum keys, legacy and PITR restore, rollback after reads, exact retries and maintenance. Old binaries must reject unknown manifests without rewriting or collecting dependencies. |
| 4 | Opt-in descriptor journal, then small inline entries, on canary actors | Pass seal, corruption, migration and crash cases. Compare each variant against stage 2 and the preceding variant. Require lower total spend, including maintenance, and acceptable p99 latency, throttling and restore time for each enabled provider and workload. |
| 5 | Broader rollout | Complete a 24-hour soak and a retention-window exercise including compaction, GC and cold export. Publish per-provider results. No SLA inferred. |

**Migration.** Require all readers and maintenance jobs to understand the
format before any writer emits it. Use a separate rollout gate from
`PITR_ENABLED`. Start with new canary generations. For existing PITR actors,
anchor the first journal entry to the exact previous reference and snapshot
lineage under the first new mutation's CAS. Preserve old links, snapshots,
receipts and operation identities across that bridge. Legacy upgrades must
first respect the existing [PITR bridge and rollback rules](r2.md#offline-export-and-retention).
Leave non-PITR legacy writes unchanged until a separate opt-in passes legacy
TXID, limit and future upgrade tests. No format or schema conversion on reads,
warmups or exact retries. Disabling the gate stops new conversions; converted
actors require compatible readers and writers. Roll back to a dual-reader
release that can still write converted actors. Never rewind a live manifest.

**Acceptance matrix for R2, S3 and Azure:**

- Race two creates and two guarded overwrites; require one winner per guard.
  Exercise stale ETags, same-content attempts, truncated responses, lost
  success followed by a conflict, key limits, multi-page listings, token
  renewal, throttling and denial. Verify the largest supported single PUT,
  streaming readback, private endpoint and read-only offline export.
- Pause the old owner past takeover, lose a CAS reply, crash before and after
  each seal step, race receipt repair with delayed originals, compact during
  append, and delete/recreate with old uploads in flight. Corrupt or remove
  each dependency in an isolated fixture. Test both sides of the seven-day
  cutoff, clock allowance, an idle head older than retention, a pack crossing
  the floor and a historical export concurrent with collection.
- Require no lost durably acknowledged mutations, no stale strong reads, no
  duplicate committed effects of a keyed retry, no speculative events, no
  incompatible schema takeover and no resurrection. Require progress after
  faults clear, including total hint loss, bounded overload and reconnect
  replay. Verify exports against the ledger, including request and event rows.
- For write-behind, track provisional replies and proven publications separately.
  Crash just before and after flush, including a single idle write and a
  continuously busy actor. With healthy storage and scheduling, only the
  last `X` seconds may roll back. Stall uploads beyond `X` and verify admission
  stops, deadline misses surface and no provisional side effects escape. Exercise
  lost CAS replies, keyed retries, fencing and mixed namespace policies.
  SIGTERM, application close, eviction and planned handoff must recover every
  accepted successful write on a fresh node after a clean drain. Inject a
  drain timeout and require an observable failure instead of clean exit.
- Run sparse single writes, hot concurrent bursts, read-heavy traffic,
  rollouts and an idle alarm fleet. Record per-purpose PUT/GET/LIST attempts,
  bytes, cost per million distinct mutations, monthly idle cost, p50/p99 and
  failure-to-first-success time. Set workload-specific budgets before the
  run. Reject apparent savings caused by dropping work or deferring cleanup.

**Evidence boundary:** the current checkout passed `./scripts/verify.sh`,
`./scripts/test-integration.sh` (S3Mock, legacy and PITR) and
`./scripts/test-r2.sh` (Miniflare). These exercise today's implementation.
Write-behind, the journal, new provider adapters and live-cloud matrix are proposed work.

[wd-push]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/leader.rs#L352-L403
[wd-take]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/leader.rs#L181-L350
[wd-log]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/log.rs#L687-L799
[wd-dst]: https://github.com/cloudflare/workerd/blob/a28e38fda113095d392f5441952fc9627bc81be6/src/workerd/server/cluster/dst.rs#L5-L11
[r2-price]: https://developers.cloudflare.com/r2/pricing/
[r2-cas]: https://developers.cloudflare.com/r2/api/s3/conditional-operations/
[r2-consistency]: https://developers.cloudflare.com/r2/reference/consistency/
[r2-limits]: https://developers.cloudflare.com/r2/platform/limits/
[s3-price]: https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/20261214230727/us-east-1/index.json
[s3-cas]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
[s3-consistency]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel
[s3-put]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
[s3-get]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
[s3-list]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
[s3-keys]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
[s3-size]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/upload-objects.html
[az-price]: https://prices.azure.com/api/retail/prices?%24filter=serviceName+eq+%27Storage%27+and+armRegionName+eq+%27eastus%27+and+productName+eq+%27General+Block+Blob+v2%27+and+skuName+eq+%27Hot+ZRS%27+and+priceType+eq+%27Consumption%27
[az-billing]: https://learn.microsoft.com/en-us/azure/storage/blobs/map-rest-apis-transaction-categories
[az-consistency]: https://learn.microsoft.com/en-us/azure/storage/blobs/concurrency-manage
[az-cas]: https://learn.microsoft.com/en-us/rest/api/storageservices/specifying-conditional-headers-for-blob-service-operations
[az-list]: https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs
[az-put]: https://learn.microsoft.com/en-us/rest/api/storageservices/put-blob
[az-names]: https://learn.microsoft.com/en-us/rest/api/storageservices/naming-and-referencing-containers--blobs--and-metadata
[az-errors]: https://learn.microsoft.com/en-us/rest/api/storageservices/blob-service-error-codes
[az-common]: https://learn.microsoft.com/en-us/rest/api/storageservices/common-rest-api-error-codes
[az-zrs]: https://learn.microsoft.com/en-us/azure/storage/common/storage-redundancy
