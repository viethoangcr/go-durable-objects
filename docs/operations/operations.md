# Operations and incident runbook

This runbook covers deploying `godo` to production, monitoring key metrics, and responding to incidents. For alarms setup, see [durable alarms](../guides/alarms.md). For local `kind` soak tests, see [local soak suites](../guides/testing.md#local-soak-suites).

## Rollout

Run either a [single-replica](../guides/kubernetes.md#single-replica-on-kubernetes) (`Recreate`) or [multi-replica](../guides/kubernetes.md#multiple-replicas) deployment. Never run both against the same bucket prefix.

Releases publish a signed image with an SBOM and provenance attestations to GitHub Container Registry (`ghcr.io/viethoangcr/go-durable-objects`). Verify the release digest before deploying:

```sh
cosign verify ghcr.io/viethoangcr/go-durable-objects@sha256:<digest> \
  --certificate-identity https://github.com/viethoangcr/go-durable-objects/.github/workflows/release.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

### Pre-flight checklist

- **Exclusive prefix and least privilege:** Use one bucket prefix per cluster. Grant `GET`, `LIST`, conditional `PUT`, and exact-key `DELETE` on immutable data, alarm hints, cleanup reminders, cluster notices, startup probes, and dead-node heartbeats only. Keep the prefix out of bucket lifecycle expiry rules.
- **Network and clocks:** Keep client ports private (`NetworkPolicy` enforced), match `LEASE_TTL_S` across every pod, and keep host UTC clocks within 1 second.
- **Rollout order:**
  1. If you are upgrading a bucket last written by `v0.1.0-rc.1`, confirm no legacy v1 actors remain ([v0.1.0-rc.1 to v0.1.0-rc.2](../guides/upgrading.md#v010-rc1-to-v010-rc2)).
  2. When enabling alarms on an existing cluster, roll out `ALARMS_ENABLED=1` and the alarm handler to all pods before scheduling alarms ([rollout and failure behavior](../guides/alarms.md#rollout-and-failure-behavior)).
  3. Keep compatible owners running for all committed SQLite schemas. New mutations (including alarm turns) save pending migrations.
  4. Rehearse offline [`doctl export`](../guides/storage.md#offline-export-and-retention) on an isolated copy and verify SQLite integrity, `user_version`, keys, and streams. Never start a second fleet on a live prefix.

## Observe and recover

Scrape `GET /metrics` on the private health listener (`:7001` in multi-replica deployments, `:7000` in single-replica deployments). Metrics and spans use bounded operation names and never include actor IDs or payloads.

For OTLP over HTTP traces from the bundled server (`examples/cmd/godo`), set `OTEL_SERVICE_NAME=godo` and `OTEL_EXPORTER_OTLP_ENDPOINT` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`), plus `OTEL_TRACES_SAMPLER` as needed. Embedded Go services configure [`Diagnostics.TracerProvider`](../guides/transports-and-auth.md) directly; the library does not read `OTEL_*` environment variables.

### Key Prometheus metrics

| Metric | Labels and meaning | What to watch |
| --- | --- | --- |
| `godo_operation_seconds` | `operation` (`invoke`, `forward`, `validate`, `publish`, `compact`, `lease.renew`, `stream`, `alarm.scan`, `alarm.dispatch`, `alarm`), `outcome=ok\|error` | Tail latency and error rate per stage. |
| `godo_rejections_total` | `reason` (`overloaded`, `unauthenticated`, `forbidden`, `rate_limited`, `auth_unavailable`) | Admission shedding compared to auth hook denials. |
| `godo_pressure_score` | `dimension` (`mem`, `disk`, `fd`, `actors`, `dirty`, `composite`) | Scale out when `max(composite) >= 0.65` ([HPA and KEDA](../guides/kubernetes.md#autoscaling-hpa-v2-and-keda-and-pressure-aware-spillover)). |
| `godo_eviction_band` | Numeric pressure band (`0=Abundant`, `1=Elevated`, `2=Scarce`, `3=Critical`) | `Scarce` and `Critical` shed cold placements and handoffs. |
| `godo_actor_demotions_total` and `godo_actor_reopens_total` | `tier` (`hot_to_warm` and `warm_to_evicted`; `from_warm` and `from_cold`) | High `from_cold` indicates thrashing or tight cache limits. |
| `godo_resident_actors` and `godo_local_turns_total` | Per-pod resident count and local turn rate | Spot load skew across replicas. |
| `godo_pending_bytes` and `godo_streams` | Queued bytes and active stream count | Rising values precede `429` shedding and stream drops. |
| `godo_idempotent_replays_total` | Retries served from stored results | Confirms safe retry behavior during faults. |
| `godo_migration_failures_total` | Turns rolled back by a [failing migration](#failing-migrations) | Alert on any increase. |
| `godo_large_databases` and `godo_largest_database_bytes` | Resident actors at least `10 MiB` and largest size | Warn at `100 MiB`, page at `800 MiB` ([large databases](#large-databases)). |
| `godo_store_requests_total`, `godo_store_request_seconds`, and `godo_store_bytes_total` | Object-storage calls (`outcome` includes `throttled`), latency, and bytes | Track storage errors, `throttled` bursts, and request cost. |
| `godo_clock_skew_seconds` | Observed host compared to storage clock skew | Keep within 1 second for PITR time selection. |
| `godo_journal_group_size` and `godo_journal_seal_entries` | Batching efficiency and `.seg` seal sizes | Low group size on hot actors may warrant tuning `GROUP_COMMIT_WINDOW_MS`. |
| `godo_write_behind_dirty_actors` and `godo_write_behind_oldest_unpublished_seconds` | Unflushed write-behind actors and oldest dirty age | Rising age means storage cannot keep up with provisional writes. |
| `godo_alarm_events_total` and `godo_alarm_lag_seconds` | `event` (`exhausted`, `retry`, `peer`, `no_timer`, `cleanup_error`) and lag | Alert on `increase(event="exhausted")[5m] > 0` or growing lag. |

### Incident response

| Symptom | Inspect | Action |
| --- | --- | --- |
| Rising `godo_pending_bytes`, `429`s, or dropped streams | `godo_streams`, RSS, open FDs, disk usage, `godo_store_requests_total{outcome="throttled"}` | Have clients back off with jitter using the same idempotency keys and resume streams from their last contiguous sequence. Check for hot actors before adding pods. |
| Load skew across replicas | `godo_resident_actors`, `godo_local_turns_total`, `godo_eviction_band` | `Scarce` and `Critical` shed new cold placements automatically without failing `/ready`. Add replicas or enable [sticky routing](../guides/kubernetes.md#optional-actor-sticky-routing-rest-and-grpc). |
| Readiness or lease renewal failures | Network, bucket credentials, host UTC offset, peer TLS certs, CPU throttling | Restore storage or network access and let surviving pods take over normally. |
| `doctl export --at-time` fails for a recent timestamp | Check that `PITR_WINDOW_DAYS` is set. The time of the newest save is [recorded later](../guides/storage.md#offline-export-and-retention): within a minute, or if a release wrote it, with the next start. `--at-txid` works at once. Then check whether an idle actor's `.ack` write failed | Reads and writes are unaffected; the batch is still committed. The next write, release, or takeover records a timestamp. |
| Exact mutation retry fails during a storage outage | Check whether the actor hit the 2048-delta or 240 MiB compaction barrier | Required compaction runs before idempotency lookup at that barrier. Restore storage access and retry with the same key. |
| Alarm exhaustion or growing lag | `godo_alarm_events_total` (`exhausted`, `retry`, `peer`, `no_timer`, `cleanup_error`), `alarm.scan` and `alarm.dispatch` errors | Verify every pod has `ALARMS_ENABLED=1` and the handler. Restore `LIST`, `GET`, and `PUT`; overdue alarms then run within seconds. Check that no lifecycle rule deletes objects under `meta/alarms/`, because nothing writes them again. For exhausted alarms, reconcile external effects and reschedule with a fresh key. |

> **Never do these during an incident:**
> - Never hand-edit `leader.json`, delete `meta/nodes/*.json` or `meta/dead/*.json` heartbeats, or write `.ack` files by hand.
> - Never delete an active pod's local cache directory while it is running.
> - Never replay raw `meta/alarms/` hint keys.

### Application failures

Callers receive a fixed error message, so the log of the pod that ran the actor explains any failure in application code. Every log line includes the namespace and actor ID:

| Log message | Cause | Caller sees |
| --- | --- | --- |
| `handler failed` | The handler returned an error without a response of its own (unlike `actor.ErrInvalid`), or overran `MAX_PENDING_AGE_S` or the call deadline (6 seconds through another replica). | 500, 503, or 504 |
| `turn failed` | The handler returned no error, but its turn could not be saved: a deferred foreign key failed at commit, SQLite rolled back, or time ran out. An alarm retries, and also logs a turn that writes too much. | 500, 503, or 504 |
| `handler panicked` | A panic occurred; the actor is evicted. | 503, so clients retry |
| `effect failed`, `effect panicked` | An `AfterCommit` callback failed or panicked; the write stands. | Success |
| `alarm handler failed`, `alarm handler panicked`, `alarm turn failed`, `alarm turn panicked` | The alarm retries. | None |
| `alarm dropped after its last retry` | The seventh attempt failed. | None |

A panic is logged with its type and stack trace, never its value. Returned errors are logged in full, so keep credentials and user data out of error text. `turn.Abort()` is not logged. Seeing `context canceled` in `handler failed` or `turn failed` means either that the client disconnected or that the call exceeded the 6-second limit through another replica; the owner cannot distinguish between them.

## Large databases

Snapshots, cold restores, and disk reservations all scale with an actor's SQLite size, and writes fail at the 1 GiB hard limit. The runtime logs `actor database is large` (with namespace, actor ID, and size) at 10 MiB and at each doubling (`20`, `40`, `80 MiB`, and so on). Reloading does not repeat the log, and requests are not rejected.

- `godo_large_databases` counts resident actors of at least `10 MiB` (refreshed about once per second).
- `godo_largest_database_bytes` reports the largest resident actor (warn at `100 MiB`, page at `800 MiB`).

Plan to shrink or split an actor before it reaches 100 MiB:

1. Check [`IdempotencyWindow`](../guides/embedding.md#how-long-to-keep-keys). By default, later writes delete idempotency receipts older than 24 hours. A negative window keeps them all, and receipts stored without a window are never pruned. A receipt takes about 86 bytes with a UUID key and an empty response, plus at least one 4 KiB page once the response reaches about 1 KiB. Without pruning, 1 GiB holds about 12 million writes with empty responses, or 230,000 with responses of 1 to 4 KiB.
2. Delete or archive old rows. Later writes [shrink the file](../guides/storage.md#free-pages). Never delete from `_do_events`, because deleting events [breaks resumable streams](../guides/streams.md#embedding-streams-in-handlers). If events use most of the space, split the actor instead.
3. Split the actor along a finer key, such as by month or by user.

A turn that runs out of space returns HTTP 507 (`actor storage is full`). The turn rolls back and the actor stays usable, so your methods can still delete data. Three limits can trigger 507:

- 1 GiB for one actor.
- `ACTOR_GROWTH_RESERVE_MIB` (32 MiB) of growth in one turn. Earlier turns can use up to 8 MiB of it (at most half). Split larger writes.
- The pod's total `DISK_HIGH_MIB`. The log reports `actor needs more than the whole disk budget`, and the actor cannot open until you raise that limit. An open actor needs up to three times its size plus 144 MiB (allow `3120` for a full 1 GiB actor). Each request restores the actor before hitting the cap, and streams and due alarms keep trying, so act on this log line promptly.

## Failing migrations

A migration that fails on an empty database stops startup with `migration dry run`, naming the namespace and usually the migration number, so old pods keep serving.

- **No actor has saved it:** Fix its SQL.
- **It is already deployed** (it works only on actors with data): Appending a migration does not help, because the failing one still runs first. Stay on the old build, or update the SQL so it also works on an empty database and produces the same schema. Then stop every app on the prefix, delete the namespace's `meta/schemas/` object as described under [conflicting migrations](#conflicting-migrations), start the corrected app, and perform one write before starting others. Actors that already saved the migration do not rerun it.

A migration can succeed on most actors yet fail on one whose existing data violates a new constraint. That actor's reads and writes return HTTP 500 (`schema migration failed`) and change nothing. The first failure per activation logs the namespace, actor ID, migration number, and SQLite error, and increments `godo_migration_failures_total`. Any due alarm stays scheduled without burning retries until the migration succeeds.

**Recovery:**

1. Roll back to the previous build. Actors that have not written on the new build work again. Actors that already saved the new migration return `503` while rolled back, so do this in a quiet window and never edit a deployed migration.
2. Fix the actor's data through one of your application methods.
3. Deploy the new build again.

Some migration failures come from runtime limits rather than bad rows. Fix the migration itself if no actor has saved it yet:

| Cause | Symptom |
| --- | --- |
| Changes exceed the actor's pending limit (`8 MiB` default) | Reads succeed; writes return `429` on every retry (fails at commit; not logged as migration failure). |
| Grows DB by more than the `~32 MiB` default growth step | Reads and writes return `500` (`database or disk is full`). |
| Runs longer than `MAX_PENDING_AGE_S` (`30s` default) | Reads and writes return `503` and restart the actor; logged and counted. |
| Violates a `DEFERRABLE INITIALLY DEFERRED` foreign key | Reads succeed; writes return `503` (fails at commit; logged as `turn failed`, not as migration failure). |
| Fails in a statement with `OR ROLLBACK` | Reads and writes return `503`; logged and counted. |

Forwarded writes through a peer have a 6-second hop limit. A slower migration is discarded and returns `503` without logging. For the pending-limit and deferred-FK rows above, the failure surfaces only at commit. Because the retry-recording turn also runs the pending migration, it fails at commit too, so a due alarm repeats its handler's external work on every attempt. Keep migrations small and backfill large tables in normal writes ([schema design](../guides/schema-design.md)).

## Conflicting migrations

At startup, `godo` compares each namespace's migrations against its recorded history in `meta/schemas/<ns-hash>.json`. If they conflict, startup stops with `migrations conflict with the recorded history` (naming the namespace, first differing migration, and object key), leaving old pods serving.

- **A deployed migration was edited, reordered, or removed:** Restore its original text and append a new migration instead.
- **Two apps share a namespace by mistake:** Give one its own bucket prefix or namespace name.
- **The recorded history is wrong** (for example, a wrong app wrote first, or a crash happened right after recording before any actor committed): Export affected actors first if the wrong app may have written data. Stop every app on the prefix, delete the named `meta/schemas/` object using your storage provider's tools, start the correct app, and perform one write before starting others.

If two conflicting apps start before either writes, both start. The first to write claims the history, while the other logs `schema conflict`, answers `503` for that namespace, and fails on its next restart.
