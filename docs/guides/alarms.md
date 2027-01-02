# Durable alarms

An **alarm** is a durable timer attached to a single actor. It lets an actor
wake itself up at a future UTC timestamp, even if the actor has been evicted from
memory or its pod restarted, without running a separate cron service or job
queue.

Each durable actor holds **at most one scheduled alarm** at a time. To track
multiple future tasks, store them in a SQLite table inside the actor and
schedule the alarm for the earliest due time, as in the
[seat booking example](../../examples/booking/README.md). Alarms require durable storage;
the `-local` mode of the bundled server and `actor.NewVolatile` reject them.
For one-time and cron jobs, see the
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
`Turn.DeleteAlarm`. All three participate in the same SQLite transaction as your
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

**Starting the delivery:**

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

## Delivery and cost

Example: at 9:00, one actor sets an alarm for 9:02, and another actor sets one for the
next day.

- **9:02:** The node that runs the actor knows the alarm and sets a timer in memory. The
  alarm runs on time.
- **The next day:** The node may have forgotten the actor by then. But each alarm also
  has a small object in the bucket, its *hint*. Hints are in 16 lists, sorted by time.
  Every list belongs to one node, which adapts its scan interval (`15 s` under heavy
  bursts up to `59.5 min` when sparse, clamped to `5 min` during rolling upgrades with
  older nodes) and sets timers for what is due soon. A single-node deployment parks at
  `0` steady idle `LIST`s and wakes before the next known alarm.

If a node stops or crashes, the others take over its lists and read them when they
notice the node is gone, so its alarms are not lost. Pure scale-ups (joins) scan only
newly acquired shards. After a crash, an alarm can be late by the time that a takeover
needs: usually under 30 seconds with the default `LEASE_TTL_S`.

| | |
| --- | --- |
| Name of a hint | `meta/alarms/{00..0f}/{asc(ms)}/{namespace-hash}/{encoded-id}/{generation}-{nonce}`. `asc(ms)` is length-prefixed hex milliseconds, so string order is time order. |
| Requests without due alarms | `~384` `LIST` a day for a multi-node cluster (`0` steady-state `LIST`s on a single node after boot), however many actors exist. None with `ALARMS_ENABLED=0`. |
| Limits of each node | Single-timer EDF heap bounded by `100,000` timers or `32 MiB`. Urgent alarms preempt later-due timers when full; shed alarms notify the shard owner via a coalesced `NotifyAlarmShard` RPC (with local-scan self-fallback if partitioned). Adaptive delivery concurrency (`4..256`) with a 75% per-namespace bulkhead so slow handlers cannot starve fast namespaces. |
| Failed delivery | Jittered exponential backoff (`1 s` to `30 s`; `200–500 ms` on clock-early rejection). |
| Multi-page bursts | Resumes via S3/R2 `StartAfter` (`CursorWalker`) when supported, falling back to prefix `Walk` on Azure Blob. |

- **Never delete hints yourself,** and exclude the prefix from lifecycle rules of the
  bucket. `godo` writes a hint before the save that needs it, but nothing writes a
  missing one again. Its alarm then only runs if it is due soon when a node takes over
  the actor.
- **Replaced alarms:** `godo` deletes their hints in the background, or at the latest
  when they fall due. If their namespace has no alarm handler by then, they stay.
- **Removing a namespace or its alarm handler:** Its alarms are kept, not delivered, and
  cannot delay others. When due hints exist, each list read logs a warning with
  their number, which can include those of replaced alarms. They run if a release
  with the handler returns. To drop them, cancel them or delete the actors first.

For alerting and incident steps on alarms, see
[Operations](../operations/operations.md#observe-and-recover). For all alarm
environment variables, see
[Configuration](../reference/configuration.md#6-alarms-configruntimealarms).
