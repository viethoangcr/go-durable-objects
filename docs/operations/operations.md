# Operations & Incident Runbook

This runbook covers deploying `godo` to production, monitoring key metrics, and
responding to incidents. For alarms setup, see [Alarms](../guides/alarms.md);
for local `kind` soak tests, see [Testing & Verification](../guides/testing.md#local-soak-suites).

## Rollout

Run either a [single-replica](../guides/kubernetes.md#single-replica-on-kubernetes)
(`Recreate`) or [multi-replica](../guides/kubernetes.md#multiple-replicas)
deployment—never both against the same bucket prefix.

Releases publish a signed image with SBOM and provenance attestations to GitHub
Container Registry (`ghcr.io/viethoangcr/go-durable-objects`). Verify the
release digest before deploying:

```sh
cosign verify ghcr.io/viethoangcr/go-durable-objects@sha256:<digest> \
  --certificate-identity https://github.com/viethoangcr/go-durable-objects/.github/workflows/release.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

### Pre-flight checklist

- **Exclusive prefix & least privilege:** One bucket prefix per cluster; grant
  `GET`, `LIST`, conditional `PUT`, and exact-key `DELETE` on immutable data,
  alarm hints, cleanup reminders, cluster notices, startup probes and the heartbeats of
  dead nodes only. Keep the prefix out of bucket lifecycle expiry rules.
- **Network & clocks:** Keep client ports private (`NetworkPolicy` enforced),
  match `LEASE_TTL_S` across every pod, and keep host UTC clocks within **1 s**.
- **Rollout order:**
  1. If upgrading a bucket last written by `v0.1.0-rc.1`, confirm no legacy v1
     actors remain ([upgrading](../guides/upgrading.md#v010-rc1-to-v010-rc2)).
  2. When enabling alarms on an existing cluster, roll out `ALARMS_ENABLED=1`
     and the alarm handler to **all** pods before scheduling alarms
     ([alarms](../guides/alarms.md#rollout-and-failure-behavior)).
  3. Keep compatible owners running for all committed SQLite schemas; remember
     that new mutations (including alarm turns) save pending migrations.
  4. Rehearse offline [`doctl export`](../guides/storage.md#offline-export-and-retention)
     on an isolated copy and verify SQLite integrity, `user_version`, keys, and
     streams. Never start a second fleet on a live prefix.

## Observe and recover

Scrape `GET /metrics` on the private health listener (`:7001` in multi-replica,
`:7000` in single-replica). Metrics and spans use bounded operation names—never
actor IDs or payloads.

For OTLP/HTTP traces from the bundled server (`examples/cmd/godo`), set
`OTEL_SERVICE_NAME=godo` and `OTEL_EXPORTER_OTLP_ENDPOINT` (or
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`), plus `OTEL_TRACES_SAMPLER` as needed.
Embedded Go services configure
[`Diagnostics.TracerProvider`](../guides/transports-and-auth.md) directly; the
library reads no `OTEL_*` variables.

### Key Prometheus metrics

| Metric | Labels / Meaning | What to watch |
| --- | --- | --- |
| `godo_operation_seconds` | `operation` (`invoke`, `forward`, `validate`, `publish`, `compact`, `lease.renew`, `stream`, `alarm.scan`, `alarm.dispatch`, `alarm`), `outcome=ok\|error` | Tail latency and error rate per stage. |
| `godo_rejections_total` | `reason` (`overloaded`, `unauthenticated`, `forbidden`, `rate_limited`, `auth_unavailable`) | Admission shedding vs. auth hook denials. |
| `godo_pressure_score` | `dimension` (`mem`, `disk`, `fd`, `actors`, `dirty`, `composite`) | Scale out when `max(composite) >= 0.65` ([HPA](../guides/kubernetes.md#autoscaling-hpa-v2--keda--pressure-aware-spillover)). |
| `godo_eviction_band` | Numeric pressure band (`0=Abundant`, `1=Elevated`, `2=Scarce`, `3=Critical`) | `Scarce`/`Critical` sheds cold placements and handoffs. |
| `godo_actor_demotions_total` / `godo_actor_reopens_total` | `tier` (`hot_to_warm`, `warm_to_evicted` / `from_warm`, `from_cold`) | High `from_cold` indicates thrashing or tight cache limits. |
| `godo_resident_actors` / `godo_local_turns_total` | Per-pod resident count and local turn rate | Spot load skew across replicas. |
| `godo_pending_bytes` / `godo_streams` | Queued bytes and active stream count | Rising values precede `429` shedding and stream drops. |
| `godo_idempotent_replays_total` | Retries served from stored results | Confirms safe retry behavior during faults. |
| `godo_migration_failures_total` | Turns rolled back by a [failing migration](#failing-migrations) | **Alert on any increase.** |
| `godo_large_databases` / `godo_largest_database_bytes` | Resident actors `>= 10 MiB` and largest size | **Warn at `100 MiB`, page at `800 MiB`** ([large databases](#large-databases)). |
| `godo_store_requests_total` / `godo_store_request_seconds` / `godo_store_bytes_total` | Object-storage calls (`outcome` includes `throttled`), latency, bytes | Track storage errors, `throttled` bursts, and request cost. |
| `godo_clock_skew_seconds` | Observed host vs. storage clock skew | Keep within **1 s** for PITR time selection. |
| `godo_journal_group_size` / `godo_journal_seal_entries` | Batching efficiency and `.seg` seal sizes | Low group size on hot actors may warrant tuning `GROUP_COMMIT_WINDOW_MS`. |
| `godo_write_behind_dirty_actors` / `godo_write_behind_oldest_unpublished_seconds` | Unflushed write-behind actors and oldest dirty age | Rising age means storage cannot keep up with provisional writes. |
| `godo_alarm_events_total` / `godo_alarm_lag_seconds` | `event` (`exhausted`, `retry`, `peer`, `no_timer`, `cleanup_error`) and lag | **Alert on `increase(event="exhausted")[5m] > 0`** or growing lag. |

### Incident response

| Symptom | Inspect | Action |
| --- | --- | --- |
| Rising `godo_pending_bytes`, `429`s, or dropped streams | `godo_streams`, RSS, open FDs, disk usage, `godo_store_requests_total{outcome="throttled"}` | Have clients back off with jitter using the same idempotency keys and resume streams from their last contiguous sequence. Check for hot actors before adding pods. |
| Load skew across replicas | `godo_resident_actors`, `godo_local_turns_total`, `godo_eviction_band` | `Scarce`/`Critical` sheds new cold placements automatically without failing `/ready`. Add replicas or enable [sticky routing](../guides/kubernetes.md#optional-actor-sticky-routing-rest--grpc). |
| Readiness or lease renewal failures | Network, bucket credentials, host UTC offset, peer TLS certs, CPU throttling | Restore storage/network access and let surviving pods take over normally. |
| `doctl export --at-time` fails for a recent timestamp | Check that `PITR_WINDOW_DAYS` is set, and whether an idle actor's `.ack` write failed | Reads and writes are unaffected; the batch is still committed. The next write, release, or takeover records a timestamp. |
| Exact mutation retry fails during a storage outage | Check whether the actor hit the 512-delta / 240 MiB compaction barrier | Required compaction runs before idempotency lookup at that barrier. Restore storage access and retry with the **same** key. |
| Alarm exhaustion or growing lag | `godo_alarm_events_total` (`exhausted`, `retry`, `peer`, `no_timer`, `cleanup_error`), `alarm.scan` / `alarm.dispatch` errors | Verify every pod has `ALARMS_ENABLED=1` and the handler. Restore `LIST`/`GET`/`PUT`; overdue alarms then run within seconds. Check that no lifecycle rule deletes objects under `meta/alarms/`, because nothing writes them again. For exhausted alarms, reconcile external effects and reschedule with a fresh key. |

> **Never do these during an incident:**
> - Never hand-edit `leader.json`, delete `meta/nodes/*.json` or `meta/dead/*.json` heartbeats, or write `.ack` files by hand.
> - Never delete an active pod's local cache directory while it is running.
> - Never replay raw `meta/alarms/` hint keys.

### Application failures

Callers get a fixed message, so the log of the pod that ran the actor explains a failure
in application code. Every line has the namespace and actor ID:

| Log message | Cause | Caller sees |
| --- | --- | --- |
| `handler failed` | The handler returned an error without a response of its own, unlike `actor.ErrInvalid`, or overran `MAX_PENDING_AGE_S` or the call's deadline (6 s through another replica) | 500, 503 or 504 |
| `turn failed` | The handler returned no error, but its turn could not be saved: a deferred foreign key failed at commit, SQLite had rolled back, or time ran out. An alarm retries, and also logs a turn that writes too much | 500, 503 or 504 |
| `handler panicked` | A panic; the actor is evicted | 503, so clients retry |
| `effect failed`, `effect panicked` | An `AfterCommit` callback; the write stands | Success |
| `alarm handler failed` / `panicked`, `alarm turn failed` / `panicked` | The alarm retries | – |
| `alarm dropped after its last retry` | The seventh attempt failed | – |

A panic is logged with its type and stack, never its value. Returned errors are logged in
full, so keep credentials and user data out of their text. `turn.Abort()` is not logged.
`context canceled` in `handler failed` or `turn failed` means that the client disconnected
or that the call ran past the 6 s limit through another replica; the owner cannot tell
which.

## Large databases

Snapshots, cold restores, and disk reservations all scale with an actor's SQLite
size, and writes fail at the **1 GiB** hard limit. The runtime logs
`actor database is large` (with namespace, actor ID, and size) at **10 MiB** and
at each doubling (`20`, `40`, `80 MiB`, …). Reloading does not repeat the log,
and requests are not rejected.

- `godo_large_databases` counts resident actors `>= 10 MiB` (refreshed ~1/s).
- `godo_largest_database_bytes` reports the largest resident actor (**warn at
  100 MiB, page at 800 MiB**).

Plan to shrink or split an actor before it reaches 100 MiB:

1. Set [`IdempotencyWindow`](../guides/embedding.md#idempotency-and-errors) so
   new idempotency receipts prune automatically (keys written while the window
   was `0` are never pruned). A receipt takes about 86 bytes with a UUID key and an
   empty response, and at least one 4 KiB page more once the response is about 1 KiB.
   Without a window, 1 GiB lasts about 12 million writes with empty responses, or
   230,000 with responses of 1 to 4 KiB.
2. Delete or archive old rows. Later writes
   [shrink the file](../guides/storage.md#free-pages). Never delete from
   `_do_events`: it [breaks resumable streams](../guides/streams.md#embedding-streams-in-handlers).
   If events use most of the space, split the actor instead.
3. Split the actor along a finer key—for example, by month or by user.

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

A migration that fails on an empty database stops startup with `migration dry run`,
naming the namespace and usually the migration number, so old pods keep serving.

- **No actor has saved it:** fix its SQL.
- **It is already deployed** (it works only on actors with data): appending a migration
  does not help, since this one still runs first. Stay on the old build, or correct the
  SQL so that it also works on an empty database and leaves the same schema. Then stop
  every app on the prefix, delete the namespace's `meta/schemas/` object as for a
  [wrong history](#conflicting-migrations), start the corrected app, and perform one
  write before starting others. Actors that already saved the migration do not rerun it.

A migration can succeed on most actors yet fail on one whose existing data
breaks a new constraint. That actor's reads and writes return **HTTP 500**
(`schema migration failed`) and change nothing. The first failure per activation
logs the namespace, actor ID, migration number, and SQLite error, and increments
`godo_migration_failures_total`. Any due alarm stays scheduled without burning
retries until the migration succeeds.

**Recovery:**

1. Roll back to the previous build (actors not yet written on the new build work
   again; actors that already saved the new migration return `503` while rolled
   back, so do this in a quiet window—never edit a deployed migration).
2. Fix the actor's data via one of your application methods.
3. Deploy the new build again.

Some migration failures come from limits rather than bad rows—fix the migration
itself if no actor has saved it yet:

| Cause | Symptom |
| --- | --- |
| Changes exceed the actor's pending limit (`8 MiB` default) | Reads succeed; writes return `429` on every retry (fails at commit; not logged as migration failure) |
| Grows DB by more than `~32 MiB` default growth step | Reads and writes return `500` (`database or disk is full`) |
| Runs longer than `MAX_PENDING_AGE_S` (`30s` default) | Reads and writes return `503` and restart the actor; logged and counted |
| Violates a `DEFERRABLE INITIALLY DEFERRED` foreign key | Reads succeed; writes return `503` (fails at commit; logged as `turn failed`, not as migration failure) |
| Fails in a statement with `OR ROLLBACK` | Reads and writes return `503`; logged and counted |

Forwarded writes through a peer have a 6 s hop limit; a slower migration is
discarded and returns `503` without logging. For the pending-limit and
deferred-FK rows above, the failure surfaces only at commit, so a due alarm
repeats its handler's external work on every attempt. Keep migrations small and
backfill large tables in normal writes ([schema design](../guides/schema-design.md)).

## Conflicting migrations

At startup, `godo` compares each namespace's migrations against its recorded
history in `meta/schemas/<ns-hash>.json`. If they conflict, startup stops with
`migrations conflict with the recorded history` (naming the namespace, first
differing migration, and object key), leaving old pods serving.

- **A deployed migration was edited, reordered, or removed:** Restore its
  original text and append a new migration instead.
- **Two apps share a namespace by mistake:** Give one its own bucket prefix or
  namespace name.
- **The recorded history is wrong** (e.g., a wrong app wrote first, or a crash
  occurred right after recording before any actor committed): Export affected
  actors first if the wrong app may have written data. Stop every app on the
  prefix, delete the named `meta/schemas/` object using your storage provider's
  tools, start the correct app, and perform one write before starting others.

If two conflicting apps start before either writes, both start; the first to
write claims the history, while the other logs `schema conflict`, answers `503`
for that namespace, and fails on its next restart.
