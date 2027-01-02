# Scheduler: one-time and cron jobs

Run work at a given time, or again and again. Each job is one actor, and its
[alarm](../../docs/guides/alarms.md) starts the runs. There is no queue and no cron
server: a bucket and this program are enough.

| File | |
| --- | --- |
| [`actor.go`](internal/actors/job/actor.go) | The `schedule`, `cancel` and `get` methods, and the alarm |
| [`actor_test.go`](internal/actors/job/actor_test.go) | Tests with a fake clock, so they do not wait |
| [`main.go`](main.go) | The server, and the webhook that receives the runs |

## Try it

Requires Go 1.27 or newer and a C compiler. From the repository root:

```sh
CGO_ENABLED=1 go run ./examples/scheduler -local
```

In another terminal, create a job named `hello` that runs every 10 seconds:

```sh
curl -X POST -H 'Idempotency-Key: 1' -d '{"cron":"@every 10s","payload":{"text":"hi"}}' \
  http://127.0.0.1:8080/v1/actors/job/hello/schedule
```

The server logs each run. Look at the job, then stop it:

```sh
curl -X POST http://127.0.0.1:8080/v1/actors/job/hello/get
curl -X POST -H 'Idempotency-Key: 2' http://127.0.0.1:8080/v1/actors/job/hello/cancel
```

`-local` runs an in-memory bucket inside the process, because alarms need object storage,
and loses all state on exit. For durable state, drop the flag and set
[object storage](../../docs/guides/storage.md).

## Schedules

| Kind | Input |
| --- | --- |
| Once | `{"at":"2030-01-31T09:00:00+07:00"}` |
| Cron | `{"cron":"0 9 * * 1-5","time_zone":"Asia/Ho_Chi_Minh"}` |
| Cron, short form | `{"cron":"@daily"}` or `{"cron":"@every 10m"}` |

The time zone is UTC unless you set one. `payload` is optional JSON that each run receives.
Calling `schedule` again replaces the job.

## Receive the runs

Start the server with `-webhook https://app.example.com/runs`. Each run is a POST:

```json
{"id":"hello/1","due":"2030-01-31T02:00:00Z","payload":{"text":"hi"}}
```

Any 2xx answer within a minute means success. Redirects are not followed and count as
failed. To run Go code instead, pass your own
function to `job.Definition`.

## How it works

1. `schedule` saves the job and sets the actor's alarm in one transaction.
2. When the alarm rings, `godo` loads the actor on one of your servers. The run is sent
   outside the database, so a slow receiver does not block `get` or `cancel`.
3. A second transaction saves the result and sets the alarm for the next run.

**A failed run is tried again** up to 6 times, after 2, 4, 8, 16, 32 and 64 seconds. Then
the job saves the error and plans its next run. The alarm must not return that last error:
the runtime would drop the alarm, and the cron job would stop forever.

**A run can arrive twice,** for example after a crash between steps 2 and 3. Both have the
same `id`, so the receiver must ignore an `id` that it has already handled. IDs of one job
always go up, but can skip a number.

**A job never overlaps itself.** The next run is planned when the current one ends. Runs
that were missed meanwhile, or during an outage, are skipped.

## Before you use it for real

- **Protect the API.** Anyone who can reach the port can schedule jobs: see
  [authorization](../../docs/guides/transports-and-auth.md).
- **Runs can start late.** Normally they start on time. After a server crash, they can be
  up to about 30 seconds late.
- **Clock changes.** In a time zone with summer time, a cron time that the clock skips does
  not run that day, and one that happens twice runs twice. UTC avoids both.
- **Spread the load.** Each server handles 64 alarms at a time. If many jobs are due at
  midnight, the rest wait. Give them different minutes.
- **Start long work, do not wait for it.** A run that takes more than a minute counts as
  failed.
- **There is no list of all jobs.** An actor knows only itself. Keep the names in your
  application, or in one more actor for each customer.
