# Alarms and operations

## Rollout

Use [single](../guides/kubernetes.md#single-replica-on-kubernetes) for a standalone
`Recreate` deployment or [multi](../guides/kubernetes.md#multiple-replicas) for three
peers, never both against one prefix. Build the versioned image, pin its
digest, and mount the R2 and (for multi) peer Secrets described there. Releases
publish a signed image with SBOM and provenance attestations to GHCR through
[the release workflow](../../.github/workflows/release.yml). Verify the digest
from the release notes before deploying it:

```sh
cosign verify ghcr.io/viethoangcr/go-durable-objects@sha256:<digest> \
  --certificate-identity https://github.com/viethoangcr/go-durable-objects/.github/workflows/release.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Use an exclusive bucket prefix and least privilege: signed GET/LIST and
conditional PUT, plus exact-key DELETE on immutable data and alarm hints.
Protect the bucket from lifecycle expiration. Keep client ports private,
enforce NetworkPolicy and use the same TTL on every boot. Check `/ready`
and a keyed write, read and identical retry through each ingress. Verify
worker spread, certificate expiry and space for a rolling surge before
draining a pod. Monitor the replacement through activation and stream replay.

1. Before upgrading a bucket that `v0.1.0-rc.1` wrote to, check for actors in
   the removed v1 format
   ([upgrading](../guides/upgrading.md#v010-rc1-to-v010)). `ALARMS_ENABLED`
   defaults off; set it to `1` and roll all pods before routing schedules. For
   a fresh prefix enable it from boot. Do not route schedules while some pods
   lack the handler or scanner. Disabling alarms pauses delivery; pending work
   survives. Roll back only to
   [compatible readers](../reference/compatibility.md#rollback).
2. Keep counter schema at `1` until the migration is intentional. Keep
   compatible owners for all committed schemas. New mutations, **including
   alarm completion and retry turns**, can migrate SQLite. Roll back a
   release by keeping the compatible pool serving migrated actors.
3. Follow [retention and export](../guides/storage.md#offline-export-and-retention).
   Keep independent, consistent backups of both metadata and data. Rehearse
   `doctl export` at the latest and selected retained batch boundaries on
   an isolated copy. Check SQLite integrity, `user_version`, idempotency
   keys, stream sequences and pending alarms against the client ledger.
   Do not start a second fleet on the live prefix or serve a restored copy
   with active alarms until external effects have been reconciled.

## One alarm per durable actor

With alarms enabled the counter accepts `POST /v1/actors/counter/{id}/set_alarm`
with JSON `{"at_ms":1893456000000,"minimum":0}`. Use UTC Unix milliseconds
and a new `Idempotency-Key`. The alarm increments once when the counter is
at least `minimum` (default zero); otherwise the attempt fails and retries.
`get_alarm` returns decimal milliseconds or an empty body. `delete_alarm`
requires a mutation key. The same methods work over `Invoke`. These methods
are unavailable in `-local`.

For Go handlers, see [the counter](../../examples/demo/alarm.go). Standalone embedders
start `go pub.RunAlarms(ctx, manager, registry, nil)` and cancel and join the
scanner before closing the manager. Multi-pod `godo` provides an `AlarmRouter`.
`Turn.SetAlarm`, `GetAlarm` and `DeleteAlarm` share the user transaction.
Setting an alarm replaces the previous schedule and resets retries. Store
multiple tasks in your own table and schedule the minimum due time.
`Definition.Alarm` receives `AlarmInfo{Key, At, RetryCount, IsRetry}` after
a fenced read. External work runs outside SQLite, so calls may replace or
cancel the alarm concurrently. Honor cancellation and the **15-minute**
context deadline; Go cannot forcibly interrupt arbitrary handler code.
On local teardown the runtime cancels and joins the external callback
before voluntarily releasing ownership.
Return a short `AlarmTurn` for SQL and durable events. It runs under the
ordinary pending deadline, only if the same epoch and schedule still match.
The alarm is cleared before this callback; setting another one here commits
it with the callback's writes. After a confirmed handler rollback, including
a turn deadline, `Turn.Abort()` or a panic, the runtime uses a fresh
transaction to publish retry state under the same epoch and hint. An abort
or panic in `AlarmTurn` also evicts the incarnation and rejects queued
calls. A lost publication reply alone never proves rollback.

Delivery is **at least once**. Duplicate triggers are dropped while an
attempt runs on the owner. A crash or lost response may repeat external
work; use durable business IDs, an outbox and recipient deduplication.
Handler failure schedules up to six retries after 2, 4, 8, 16, 32 and 64
seconds. After failure seven the schedule is cleared. Dispatch and storage
failures leave unconfirmed work for rediscovery. Deadlines are due times,
not start-time guarantees. Cancellation cannot retract an external effect.
`DeleteAll` fences the whole generation, including its pending alarm.

### Discovery, repair and cost

SQLite `_do_meta` stores the millisecond time, retry count and unique hint.
The same published head projects the hint for repair. Before manifest CAS,
both earlier and later replacements stage a key under
`meta/alarms/{00..0f}/{ascending-ms}/{namespace-hash}/{encoded-id}/{generation}-{nonce}`.
The suffix prevents a delayed unconditional DELETE from removing a new
schedule. A scanner leaves a precommit wake alone while its CAS guard is
still live. Replaced keys are queued for cleanup and rechecked when due.

Each healthy peer computes shard ownership from the current non-draining
membership by rendezvous hash. Every five seconds owners walk their shards
(16 first-page LISTs per fleet round plus pagination; temporary overlap
during discovery). Four delivery slots per shard bound concurrency. The
shard owner routes `TriggerAlarm` to the actor owner via the authenticated
control connection. The owner validates identity, epoch, generation, exact
hint and SQLite due time. A standalone instance scans all shards.

With fewer than 16 active shards, the other (legacy) shards are still checked:
after 15 seconds, then doubling to every 15 minutes while empty. A shard that
holds any hint, or whose scan failed, is scanned every 5 seconds. Then, or with
a new owner, the backoff starts again. Writers normally
use only active shards, but older writers, or pods with a larger
`ALARM_SHARDS`, can add a hint to a legacy shard during a rolling change. That
alarm can then be late by up to the current backoff, or until the pod that
owns the shard is replaced.

The shard-zero owner also walks `meta/do/` at startup and every
`ALARM_REPAIR_INTERVAL_S` (default `3600s`, also for a zero-value
`durable.Config`), over the registered alarm
namespace prefixes when configured, independent of the index and cache. Publishing
stages the hint before the manifest CAS, so repair only matters when a hint was
removed some other way, such as by a bucket lifecycle rule or a partial copy.
Such an alarm waits for the next pass, which is later if the owner of shard 0
changes or a pass fails. Each pass costs a GET per manifest and
one per scheduled hint, plus paged LIST and repair PUTs. Budget this linear
cost before enabling alarms at high cardinality. Long walks, outages, clock
error, saturation and lease takeover can delay delivery. Monitor actual
bucket traffic rather than treating the proposal's example prices as quotes.
For all operator, storage, eviction, and alarm tuning variables and their valid
ranges, see [reference/configuration.md](../reference/configuration.md).

## Observe and recover

Scrape `GET /metrics` on the pod readiness listener (7001 multi, 7000
single), separate from the public Service. The multi policy permits a
same-namespace `app=prometheus` scraper.

For traces from the bundled server, set `OTEL_SERVICE_NAME=godo` and
`OTEL_EXPORTER_OTLP_ENDPOINT=https://collector.example:4318` for batched
OTLP/HTTP traces, or give `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` the full
`/v1/traces` URL. Configure sampling with the SDK's `OTEL_TRACES_SAMPLER`
and `OTEL_TRACES_SAMPLER_ARG`. Without an endpoint trace export is off.
Your own service sets [`Diagnostics.TracerProvider`](../guides/transports-and-auth.md)
instead: the library reads no `OTEL_*` variables.

Metrics and spans use bounded operation names, never actor IDs or payloads.

- `godo_operation_seconds` labels are `operation` and `outcome=ok|error`.
  Compare `invoke`, `forward`, `validate`, `publish`, `compact`,
  `lease.renew`, `stream`, `alarm.scan`, `alarm.repair`, `alarm.dispatch`
  and `alarm`. These are internal attempts. Compare logical successes and
  stream replay cursors with an external ledger.
- `godo_rejections_total` counts work refused before its handler ran. `reason` is
  `overloaded` for admission limits, or `unauthenticated`, `forbidden`,
  `rate_limited` or `auth_unavailable` for
  [authorization hooks](../guides/transports-and-auth.md#authorize-callers).
- `godo_idempotent_replays_total` counts retries answered from a stored result.
- `godo_migration_failures_total` counts turns rolled back by a
  [failing migration](#failing-migrations). Alert on any increase.
- `godo_large_databases` and `godo_largest_database_bytes` report [large
  databases](#large-databases).
- Storage and write-behind: `godo_store_requests_total`,
  `godo_store_request_seconds`, `godo_store_bytes_total`,
  `godo_clock_skew_seconds`, `godo_journal_group_size`,
  `godo_journal_seal_entries`, `godo_write_behind_dirty_actors` and
  `godo_write_behind_oldest_unpublished_seconds`.
- On rising `godo_pending_bytes`, overload or stream loss, inspect
  `godo_streams`, `process_resident_memory_bytes`, `process_open_fds`,
  container restarts, disk usage and R2 throttling. Back off with jitter,
  reuse request keys and resume streams from the last contiguous sequence.
  Watch for hot actors before adding replicas. Never delete an active cache.
- To check for load skew across replicas, compare `godo_resident_actors`
  and the rate of `godo_local_turns_total` alongside `godo_eviction_band`.
  `Scarce` or `Critical` pressure sheds cold placements and handoffs without
  changing readiness or moving live owners. See [autoscaling and spillover](../guides/kubernetes.md#autoscaling-hpa-v2--keda--pressure-aware-spillover).
- If readiness or lease renewals fail, check network, credentials, UTC
  offset, certificate trust and CPU throttling. Restore access and allow
  normal takeover. Never edit `leader.json`, delete heartbeats or bypass
  epoch checks. Keep UTC within one second on all hosts.
- An `.ack` holds the commit time of an idle actor's newest batch. If writing it
  fails, the batch stays committed, and reads and writes continue. Only
  `doctl export --at-time` can fail, for a time after that batch started, until
  the actor's next write, release or takeover stores a time. Never write an
  `.ack` by hand.
- At 512 deltas or the byte limit, required compaction runs before the
  idempotency lookup, so during a storage outage even an exact mutation retry
  can fail. Restore storage access, then retry the **same** key. Never shorten
  retention to unblock a writer.
- Alert on `increase(godo_alarm_events_total{event="exhausted"}[5m]) > 0`,
  scanner/repair errors or missing rounds, and increasing
  `godo_alarm_lag_seconds`. Check `retry`, `peer`, `repaired` and
  `cleanup_error` events. Verify all pods have the handler and flag, then
  compare an offline export with the manifest. Restore LIST/GET/PUT access
  for automatic repair. For exhausted work, reconcile effects, correct
  the failed dependency and schedule with a fresh key. Never replay raw hints.

## Large databases

Snapshots, cold restores and disk reservations all cost in proportion to the size of an
actor's database, and at 1 GiB writes that need more space fail. The runtime logs `actor
database is large` with the namespace, actor ID and size when a database reaches 10 MiB,
and again at every doubling. Reloading an actor does not repeat the line.
Nothing is refused.

- `godo_large_databases` counts resident actors at 10 MiB or more.
- `godo_largest_database_bytes` is the largest resident one. Warn at 100 MiB and
  page at 800 MiB.

Both are refreshed about once a second. Under 10 MiB is normal. Plan to shrink or split an
actor before it reaches 100 MiB:

1. Set [`IdempotencyWindow`](../guides/embedding.md#idempotency-and-errors). Without it,
   every key and response is kept. Keys stored before you set it are never pruned.
2. Delete or archive old rows. Later writes [shrink the file](../guides/storage.md#free-pages).
3. Split the actor, for example by month or by user.

A turn that runs out of space answers 507 `actor storage is full`. It is rolled back and
the actor stays usable, so your own methods can still delete data. There are three limits:

- 1 GiB for one actor.
- `ACTOR_GROWTH_RESERVE_MIB` (32 MiB) of growth in one turn. Up to 8 MiB of it, and at
  most half, can be used by earlier turns. Split larger writes.
- The pod's whole `DISK_HIGH_MIB`. The log then says `actor needs more than the whole disk
  budget`, and the actor cannot open until you raise it. An open actor needs up to three
  times its size plus 144 MiB: allow `3120` for a full 1 GiB actor. Each attempt restores
  the actor first, and streams and due alarms keep trying, so act on this line.

## Failing migrations

A migration can work on most actors and fail on one whose data it does not expect.
That actor's reads and writes answer 500 `schema migration failed`, and its stored
data does not change. The first failure of each activation logs `schema migration
failed` with the namespace, actor ID, migration number and SQLite error.

Its alarm stays scheduled, uses no retries and does not call the handler until the
migration works.

1. Roll back to the previous build. Actors not written since the upgrade work again.
2. Correct the actor's data through one of your own methods.
3. Deploy the new build again.

If other actors already saved the migration, never edit it: they need the build that
has it, so do this in a quiet period and expect 503 from them while rolled back.

Some migrations fail for other reasons than a script error. Correcting the data does not
help these; change the migration if no actor has saved it yet:

| Migration | Symptom |
| --- | --- |
| Changes more than the actor's pending limit (8 MiB by default) | Reads work, writes answer 429 on every retry |
| Grows the database by more than about 32 MiB by default | Reads and writes answer 500; logged as `database or disk is full` |
| Runs longer than `MAX_PENDING_AGE_S` (30 s by default) | Reads and writes answer 503 and restart the actor; logged and counted |
| Violates a `DEFERRABLE INITIALLY DEFERRED` foreign key | Reads work, writes answer 503 |
| Fails in a statement with `OR ROLLBACK` | Reads and writes answer 503; logged and counted |

A write that reaches its owner through another replica has only 6 s. A slower migration
finishes but is discarded, so such writes answer 503 and are not logged.

For the pending limit and deferred foreign keys, the failure shows only at commit. It is
not logged as a migration failure, and a due alarm repeats its handler's external work on
every attempt. Keep migrations small and backfill in later writes.

## Conflicting migrations

An app stops at startup with `migrations conflict with the recorded history` when its
migrations differ from those already used in the bucket. The error names the namespace,
the first migration that differs and the stored object. A rollout stops there, and the
old pods keep serving.

- **A deployed migration was edited, reordered or removed:** restore its original text.
  Append a new migration for the change you want.
- **Two apps share a namespace by mistake:** give one of them its own prefix or namespace.
- **The recorded history is wrong:** the wrong app wrote first, or a migration was recorded
  and then changed although no actor saved it. The history is written just before the
  actor, so a crash or storage error between the two can leave it ahead. If the wrong app
  wrote first, export the affected actors, since it may have changed them. Stop every app
  on the prefix, delete the object named in the error with your storage provider's tools,
  then start the correct app and make one write before starting any other: only a write
  records the history.

If two conflicting apps start before either has written, both start. The first to write
owns the namespace. The other logs `schema conflict`, answers 503 for that namespace, and
fails at its next start.

## Local bounded chat soak

Use the [kind prerequisites](../guides/testing.md#distributed-verification). No cloud
credentials are used. Run `./scripts/test-kind.sh soak` for the CI smoke
(90 seconds) or `SOAK_SECONDS=180 ./scripts/test-kind.sh soak` for a short
run. For the full day:

```sh
SOAK_SECONDS=86400 SOAK_INTERVAL_MS=5000 ./scripts/test-kind.sh soak
```

Use a dedicated host with spare disk for growing Miniflare history. Keep
stdout and exit status; the temporary cluster and ledger are deleted at exit.
The profile is one room, one sequential HTTP writer, one direct gRPC reader
and one proxied WebSocket reader on three workers. Set 60–86,400 seconds
and 50–10,000 ms between starts (default 250 ms below one hour, 5,000 ms
otherwise). The driver alternates proxy and owner `SIGKILL` at one fifth
of the run or hourly, whichever is sooner. It checks every sequence and
64-byte random payload, live delivery, exact retries, disconnect and replay
through the missing message. A final offline SQLite export checks all
messages, events and keys. Failures, extra frames, gaps and unexpected
results fail the run. Retryable HTTP attempts are counted separately.

At least three samples are required, every tenth of the run or minute.
Each app container must remain below 1.5 GiB RSS, 4,096 FDs and 9 GiB
allocated `/data` (including open unlinked images) at each sample. Samples
can miss transient spikes. Report achieved throughput; require at least
40% of the nominal count, minimum five. This measures the configured chat
profile, not the proposal's illustrative 100k-actor economics. A full
24-hour run and representative target-load acceptance remain separate gates.

## Local multi-actor soak

Use the same prerequisites on a dedicated Linux Docker host. Allow **26 hours**
for a full run (setup, seeding, 24 measured hours, verification and teardown).
Keep the host awake and the command in the foreground. The Python timeout
adds 30 minutes to the measured window; setup and cleanup are separate.

```sh
./scripts/test-kind.sh fleet                       # 300s CI profile
SOAK_SECONDS=1800 ./scripts/test-kind.sh fleet     # 30-minute pilot
SOAK_SECONDS=86400 ./scripts/test-kind.sh fleet    # local day
```

The three profiles use the same signed, isolated Miniflare fixture on the
control plane (2 CPU limit), three worker replicas (1 CPU each), PITR and
alarms enabled, 15s leases, 5s idle DB close and 10s idle eviction.

- Seed 192 counters and observe an empty cache before timing. Schedule one
  increment and three strong reads per second across 31 counters, weighting
  eight hot actors at 75%. Skip busy slots rather than build a backlog.
  Require ≥90% of each scheduled lane completed within the window. Each
  response must match the host's independent per-actor sequence.
- Rotate five disjoint cohorts of 32 released counters every 30 minutes
  (150s pilot, 100s CI), starting half an interval in. Synchronize 24 clients
  and cap concurrent counter requests at 24. Require HTTP 429 backpressure
  during the waves, new ownership epochs, correct recovered values and
  releases for each cohort. The cache must shrink after at least one wave;
  steady traffic can replace evicted DBs. This exercises restore reservations,
  not the maximum open-handle count.
- Run the same independent 64-byte chat lane every 5s when healthy. Alternate
  proxy and room-owner `SIGKILL` hourly (300s pilot, 100s CI), placing the
  remaining counter on each victim after sampling. Verify the same owner
  and epoch immediately after the kill, then require a new owner at a higher
  epoch after the next increment. Require that increment and
  reconnection through exact chat replay within 80s of the kill. Verify
  the expected boot and container changes, no other restarts, OOM kills
  or evictions, and the complete offline chat export.
- Stop traffic, observe zero cached DBs again, compare **every** counter
  against the external acknowledgment ledger before retrying any acknowledged
  increment, then check first/middle/last keys and read each counter again.
- Sample the same per-pod RSS, FD and disk limits every 30s and around waves
  and restarts; fail on gaps over 60s. Require Miniflare allocation below
  32 GiB and ≥50 GiB free on Docker's filesystem (5 GiB only for the GitHub
  Actions 300s smoke). The pilot also checks that linear growth projected
  from the seeded baseline stays below 32 GiB for a day. This is a planning
  check; history and snapshot growth need not be linear.

The runner prints a private `godo-fleet.*` evidence directory under
`SOAK_ARTIFACTS` (an existing directory; defaults to `$TMPDIR` or `/tmp`).
Keep `run.log`, `acks.tsv` and `chat.tsv` with the exit status. A failed
log write or ledger copy fails the run. The disposable
cluster, kubeconfig, credentials and export files are removed. A passing
pilot or day doesn't establish a seven-day retention plateau.

### Production scale acceptance

The local `kind` suites prove correctness and bounded resource usage under
declared test profiles: `test-kind.sh multi` checks PITR via
`doctl export --at-txid` and failure recovery; `soak` checks chat integrity
across proxy and owner restarts; `fleet` measures a multi-actor workload with
rotating cohorts. Before declaring production readiness at target scale
(e.g., 100,000+ actors at sustained high RPS), agree on production actor
cardinality, DB sizes, stream counts, traffic mix, and pod limits, then sustain
that profile for 24 hours and retain throughput, failure, and RSS/FD/disk
evidence.
