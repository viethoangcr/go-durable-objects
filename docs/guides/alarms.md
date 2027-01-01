# Durable Alarms

An **alarm** is a durable timer attached to a single actor. It lets an actor
wake itself up at a future UTC timestamp—even if the actor has been evicted from
memory or its pod restarted—without running a separate cron service or job
queue.

Each durable actor holds **at most one scheduled alarm** at a time. To track
multiple future tasks, store them in a SQLite table inside the actor and
schedule the alarm for the earliest due time. Alarms require durable storage;
`-local` and `actor.NewVolatile` reject them. For one-time and cron jobs, see the
[scheduler example](../../examples/scheduler/README.md).

## Quick try (bundled counter example)

Start the server against durable object storage with `ALARMS_ENABLED=1`, then
schedule, inspect, or cancel an alarm over HTTP or gRPC (`Invoke`):

```sh
# Schedule an alarm at a UTC Unix millisecond timestamp (must include Idempotency-Key)
curl -X POST -H 'Idempotency-Key: alarm-1' \
  -d '{"at_ms":1893456000000,"minimum":0}' \
  http://127.0.0.1:8080/v1/actors/counter/demo/set_alarm

# Read the scheduled timestamp (decimal milliseconds, or empty body if none)
curl -X POST http://127.0.0.1:8080/v1/actors/counter/demo/get_alarm

# Cancel the scheduled alarm (requires Idempotency-Key)
curl -X POST -H 'Idempotency-Key: alarm-del-1' \
  http://127.0.0.1:8080/v1/actors/counter/demo/delete_alarm
```

In the counter demo ([`alarm.go`](../../examples/internal/actors/counter/alarm.go)),
the alarm increments the counter once if its value is at least `minimum`
(default `0`); otherwise it fails and retries.

## Using alarms in Go

Register an `Alarm` handler on your `actor.Definition` and manage the schedule
from normal write turns using `Turn.SetAlarm`, `Turn.Alarm`, and
`Turn.DeleteAlarm`—all participate in the same SQLite transaction as your
application SQL. Setting an alarm replaces any previous schedule and resets its
retry count.

An alarm runs in **two phases** so external I/O never blocks SQLite turns:

1. **External phase (`Definition.Alarm`):** Called with
   `AlarmInfo{Key, At, RetryCount, IsRetry}` after a fenced read. Because this
   runs *outside* SQLite, normal calls can update or cancel the alarm
   concurrently. Honor context cancellation and the **15-minute** deadline (Go
   cannot forcibly stop running code). On graceful shutdown, `godo` cancels and
   joins in-flight callbacks before releasing ownership.
2. **Commit phase (returned `AlarmTurn`):** A short SQLite turn that runs under
   the normal pending deadline *only if* the actor's epoch and alarm schedule
   still match. The runtime clears the alarm just before calling `AlarmTurn`;
   calling `Turn.SetAlarm` inside `AlarmTurn` schedules the next wakeup
   atomically with your SQL writes and stream events.

**Starting the scanner:**

- **`godo.App`:** Set `Config.Alarms.Enabled = true` (or `ALARMS_ENABLED=1` via
  `godo.ConfigFromEnv()`). In cluster mode, `godo` spreads the shards
  over the nodes and delivers each alarm to the owner of its actor.
- **Direct `durable.Open` + `actor.NewManager`:** Run
  `go pub.RunAlarms(ctx, manager, registry)` and cancel/join it before
  closing the manager.

## Rollout and failure behavior

- **Rollout order:** `ALARMS_ENABLED` defaults to off (`0`). On an existing
  cluster, deploy the alarm handler and `ALARMS_ENABLED=1` to **all** pods
  before routing alarm-scheduling requests. Disabling `ALARMS_ENABLED` pauses
  delivery without losing pending schedules.
- **At-least-once delivery:** Duplicate triggers are dropped while an attempt is
  active on the owner, but a crash or lost publication reply can repeat external
  work. Always use durable business IDs, an outbox, and recipient deduplication.
  Deadlines are due times, not exact start-time guarantees, and cancellation
  cannot undo already-sent external effects.
- **Retries & exhaustion:** Handler failures retry up to **6 times** after
  `2, 4, 8, 16, 32, 64` seconds (7 total attempts), then clear the schedule and
  emit `godo_alarm_events_total{event="exhausted"}`. Each failure and the final
  drop are [logged](../operations/operations.md#application-failures). Dispatch
  and publication failures, and memory pressure from other actors, leave
  unconfirmed work for rediscovery rather than burning retries.
- **Rollback & deletion:** After a confirmed `AlarmTurn` rollback (deadline,
  `Turn.Abort()`, or panic), the runtime records retry state in a fresh
  transaction under the same epoch and hint; an abort/panic also evicts the
  incarnation. A turn that cannot be saved, such as one that breaks a deferred
  foreign key at commit, writes too much or finds the disk full, also uses up a
  retry: the runtime discards the working copy and records the retry in a fresh
  activation, under the same hint. `Publisher.DeleteAll` fences the whole
  generation, including its pending alarm.

## Discovery, repair and cost

Because cold actors are not in memory, `godo` indexes pending alarms in object
storage so scanners can wake them on time:

- **Storage & wake hints:** SQLite `_do_meta` stores the due timestamp, retry
  count, and a unique hint. Before manifest CAS, writes stage a wake-hint key at
  `meta/alarms/{00..0f}/{ascending-ms}/{namespace-hash}/{encoded-id}/{generation}-{nonce}`.
  The nonce suffix prevents delayed deletes from removing a newer schedule.
  Replaced hints are queued for background cleanup.
- **Shard scanning:** Active pods split the shards via rendezvous hashing and
  scan every **5 seconds** (up to 4 concurrent deliveries per shard). The shard
  owner routes `TriggerAlarm` to the actor's owner over peer mTLS, which
  verifies epoch, generation, exact hint, and SQLite due time before running. A
  standalone node scans all shards.
- **Reducing idle `LIST` cost (`ALARM_SHARDS`):** Default is `16` active shards
  (16 first-page `LIST`s every 5 s across the fleet). For low alarm volume, set
  `ALARM_SHARDS=1` across all pods. Unused ("legacy") shards are still checked
  with exponential backoff—starting at 15 s up to every 15 minutes while empty
  (resetting to 5 s if a hint is found or a scan fails)—so rolling `ALARM_SHARDS`
  changes do not drop alarms. If alarms are unused, leave `ALARMS_ENABLED=0` for
  zero alarm `LIST` traffic.
- **Periodic repair (`ALARM_REPAIR_INTERVAL_S`):** The shard-0 owner walks
  `meta/do/` at startup and every 24 hours (default) to recreate any missing
  hints (for example, if a bucket lifecycle rule accidentally deleted one). Each
  repair pass costs `LIST` + one `GET` per manifest and per scheduled hint;
  budget this linear cost before enabling alarms at very high actor
  cardinality. A failed pass is retried, and a new owner of shard 0 starts its
  own pass, within an hour. An actor whose manifest cannot be read fails the whole
  pass, so repair stays hourly until that is fixed.
- **Removing a namespace or its alarm handler:** Its alarms are kept, not
  delivered, and cannot delay others. While another namespace handles alarms, each
  repair pass deletes the outdated hints and logs a warning with the number of
  alarms still due. They run if a release with the handler returns. To drop them,
  cancel them or delete the actors first.

For alerting and incident steps on alarms, see
[Operations](../operations/operations.md#observe-and-recover). For all alarm
environment variables, see
[Configuration](../reference/configuration.md#6-alarms-configruntimealarms).
