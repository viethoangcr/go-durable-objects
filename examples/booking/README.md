# Booking: hold a seat while the customer pays

A seat map for one show. Click a seat and it is yours for two minutes. If you do not
pay in time, an [alarm](../../docs/guides/alarms.md) frees it for someone else.

| File | |
| --- | --- |
| [`actor.go`](internal/actors/booking/actor.go) | The `hold`, `release`, `buy` and `get` methods, and the alarm |
| [`actor_test.go`](internal/actors/booking/actor_test.go) | Tests with a fake clock, so they do not wait |
| [`main.go`](main.go) | The server |
| [`web/`](web) | The page, without a framework or a build step |

## Try it

Requires Go 1.27 or newer and a C compiler. From the repository root:

```sh
CGO_ENABLED=1 go run ./examples/booking -local -hold 20s
```

Open <http://127.0.0.1:8080> in two tabs. Each tab is another customer.

1. Hold a seat in the first tab. It changes color in the second one.
2. Hold another one. The time starts again for both seats.
3. Wait 20 seconds. The seats are free again in both tabs.
4. Hold one again and pay. Now it stays sold.

`?show=saturday` opens another show. `-local` runs an in-memory bucket inside the
process, because alarms need object storage, and loses all state on exit. For durable
state, drop the flag and set [object storage](../../docs/guides/storage.md).

## How it works

Each show is one actor. An actor handles one change at a time, so two customers can never
get the same seat.

**One alarm, many holds.** An actor has only one alarm. The table stores when each hold
ends, and the alarm is set to the earliest one:

| Time | What happens | Alarm |
| --- | --- | --- |
| 12:00 | Ann holds A1 until 12:02 | 12:02 |
| 12:01 | Bob holds A2 until 12:03 | 12:02, unchanged |
| 12:02 | The alarm frees A1 | 12:03 |
| 12:03 | The alarm frees A2 | None |

All seats of one customer share a deadline: each new seat restarts it. If that customer was
first in line, the alarm moves too.

**The alarm can be late,** for example after a crash, so no rule depends on it. `hold` and
`buy` compare the time in the table with the clock. The alarm only removes what is over and
tells the browsers to read the seats again.

**The seat and the alarm are saved together.** There is never a held seat without an alarm.

**A retry is safe.** The page sends a retry with the same `Idempotency-Key`, so a lost reply
never books twice.

## Before you use it for real

- **Log your customers in.** This page makes up a customer ID for each tab, and the server
  believes it. Take the ID from a login instead: see
  [authorization](../../docs/guides/transports-and-auth.md).
- **Take the payment outside the actor.** `buy` only marks the seats as sold. Charge the
  customer in your application, and decide what happens if the hold ends meanwhile, such as
  a refund.
- **One actor is one queue.** A very popular show can get more requests than one actor can
  handle. Use one actor per section of the hall.
