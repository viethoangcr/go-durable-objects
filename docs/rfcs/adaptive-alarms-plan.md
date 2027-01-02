# Plan: Adaptive Alarms at Scale — Audit, Exploration, Spikes, and Evaluation

> **Status:** Active research & spike plan · 2027-01-02
> **Branch:** `adaptive_alarms_algorithm_scale`
> **Vision alignment:** Checked against [`VISION.md`](../../VISION.md) (Principles 1–8)
> **Spike package:** [`internal/alarmspike/`](../../internal/alarmspike/)
> **Final report:** [`adaptive-alarms-report.md`](adaptive-alarms-report.md)

---

## 1. Audit of Attached Explainer Document vs Current Codebase

We audited every algorithm, constant, failure timing, and cost equation in the attached explainer (*"Alarms in godo: set a timer instead of searching every 5 seconds"*) against `main` (`8262db3`).

### 1.1 Confirmed Accurate

| Claim in explainer | Codebase verification |
| --- | --- |
| Hint written before manifest CAS (`leader.json`), holding `m.Transition.String()` | `durable/journal_publish.go:180-198` (`stageBatch` writes hint in parallel with external `.ltx`, before `commitBatch`) |
| 16 fixed shards (`00..0f`), key `meta/alarms/{shard}/{asc(ms)}/{nsHash}/{encodedID}/{gen}-{nonce}` | `internal/store/keys.go:17,102,168,220-234` (`AlarmShards = 16`, FNV-32a mod 16) |
| Scan every `5 min`, horizon `5.5 min`, failed/non-owner wait `5 s` | `durable/scanner.go:16-21` (`alarmScanInterval`, `alarmHorizon`, `shardRetryDelay`) |
| Max `100,000` timers/node, `64` concurrent deliveries/node, `5 s` delivery retry | `durable/alarm_timers.go:11-13` |
| Ambiguous save (`ErrOutcomeUnknown`) starts timer anyway if within horizon | `durable/journal_publish.go:55` |
| Actor takeover (`Acquire`/`claim`) sets timer if `head.Alarm != hint` | `durable/publisher.go:402-404` |
| Unsettled hint retries every `5 s` up to `5 min` overdue, then defers to list reads | `durable/alarm.go:84-105` (`settleHint`) |
| Handler timeout `15 min`, 6 retries at `2, 4, 8, 16, 32, 64 s`, then dropped | `actor/alarm.go:183-204,269` (RPC dispatch timeout `16 min` in `durable/alarm.go:61`) |
| Heartbeat `TTL = 20 s`, renewed/discovered every `TTL/6` (`3.33 s`), observation starts at `TTL/4` (`5 s`) | `durable/lease.go:73-89,436-462`; `internal/cluster/router.go:109` |
| Crash timing: lists move `~17–23 s`, actor takeover `~22–28 s` | `durable/lease.go:87-89` (`TTL/4 + TTL/6 + TTL = 28.3 s` upper bound; list expiry `TTL ± TTL/6`) |
| Rendezvous shard ownership prefers peers with full namespace union during rolling upgrades | `internal/cluster/alarm.go:22-52` (`preferredAlarmSystem`) |
| `MembersChanged()` wakes all 16 shard loops on all nodes | `durable/scanner.go:97-115`; `internal/cluster/router.go:169-227` |
| Cleanup: hourly per shard (`384 LIST/day`), 32 workers, next UTC midnight reminder, `+2` daily `retain()` LISTs (`archiveHeartbeats` + `sweepProbes`) | `durable/cleanup.go:18-20,35,84`; `durable/compact.go:165-173` |
| `PITR_WINDOW_DAYS` defaults to `0`; `ALARM_SHARDS` and `ALARM_REPAIR_INTERVAL_S` ignored | `internal/config/storage.go:45`; `docs/guides/upgrading.md:105-106` |

### 1.2 Subtle Discrepancies, Gaps, and Latent Scale Bugs Found in Current Code

1. **Timer-cap priority inversion & 5-second LIST storm (`durable/alarm_timers.go:58`, `durable/scanner.go:135`):**
   - `alarmTimers.set()` rejects new timers whenever `len(a.timers) >= 100_000`, **regardless of due time**. A burst of 100k alarms due in 5 minutes blocks an alarm due in 1 second for up to 5 minutes.
   - Worse, when saturated, `scanAlarms` hits `errTooManyAlarms` and retries every `shardRetryDelay` (`5 s`), re-walking the entire prefix from key 0 across all owned shards (`100+` LIST pages every 5 s = up to **1.9M LISTs/day** during sustained overload!).
2. **Unbounded `a.due` slice backing-array leak (`durable/alarm_timers.go:92-93`):**
   - `deliverDue()` pops with `a.due = a.due[1:]` without zeroing the popped string or resetting/using a ring buffer. Under sustained delivery backlog where `len(a.due)` never reaches 0, the backing array grows unboundedly (violates `VISION.md` Principle 3).
   - Also, `drop(old)` calls `t.Stop()`, which returns `false` if the timer already fired into `a.due`, leaving cancelled hints in the delivery queue until popped and rejected by `settleHint`.
3. **100,000 individual Go `time.AfterFunc` timers (`durable/alarm_timers.go:61`):**
   - Each pending alarm allocates a `*time.Timer`, closure, and pointer-bearing map entry (`~300–400 B`/timer = `30–40 MiB` at 100k, plus GC scan and runtime timer-heap contention).
4. **No scan cursor / burst re-listing amplification (`durable/scanner.go:127`):**
   - The explainer's `4,608 LISTs/day` figure assumes `<= 1,000` hints per shard inside `alarmHorizon` (1 LIST page). Under bursts (e.g., 50k hints in 5.5 min), every scan re-walks from `meta/alarms/{shard}/` and pays `50` LISTs re-reading hints already in memory.
5. **Global broadcast rescan on node join (`durable/scanner.go:98-115`):**
   - On a pure node **join** (scale-up), no node lost timers, yet `MembersChanged()` wakes all 16 shards across all nodes, causing an `O(16)` immediate rescan instead of only scanning the `16/N` moved shards on the joining node.
6. **Hardcoded idle polling floor (`4,608 LISTs/day`):**
   - Even on a 1-node cluster (where no other writer exists!) or an idle cluster with 0 alarms (or next alarm 7 days away), 16 shards are LISTed every 5 minutes forever.
7. **Static `maxAlarmDeliveries = 64` + FIFO `a.due` + no tenant isolation (`durable/alarm_timers.go:12,77-105`):**
   - 64 slow handlers (up to 15 min external I/O) completely stall all fast alarms for every other namespace.
   - Fixed 64 ignores pod resource pressure (can trigger `ErrOverloaded` / restore thrashing when RAM is tight) and caps throughput on large nodes running fast local alarms.
8. **Fixed `5 s` delivery retry without jitter/backoff (`durable/alarm_timers.go:13,100`):**
   - Transient peer or storage outage causes lockstep 5-second retry storms across all due alarms.
9. **Single-goroutine `retiredHints` with 256-item drop buffer (`durable/publisher.go:221`, `durable/alarm.go:19-45`):**
   - Sliding-window / debounce workloads (repeated `SetAlarm(now + 30m)`) overflow the 256-slot buffer; dropped deletes accumulate as stale hints that later get LISTed, timed, `GET leader.json` + `GET hint`, and deleted.

---

## 2. Non-Negotiable Correctness Invariants

Every candidate approach MUST satisfy all 7 invariants without exception (`VISION.md` Principles 1–3):

- **I1 (Hint-before-CAS durability):** Alarm hint is durably stored before the manifest CAS that activates it.
- **I2 (Manifest authority):** `leader.json` is the sole authority; cancelled, superseded, or uncommitted hints never invoke user alarm code.
- **I3 (Zero-loss liveness under faults):** Every committed alarm is eventually delivered across node crashes, drains, joins, timer-memory saturation, asymmetric network partitions, transient storage errors/throttling, clock skew (up to `1 s`), and rolling upgrades.
- **I4 (Unsettled-hint fencing):** Unconfirmed hints whose guard matches `m.Transition` are never deleted prematurely, and never poll indefinitely after `alarmScanInterval` overdue.
- **I5 (Strict resource bounds):** Memory bytes, goroutines, delivery concurrency, and cleanup queues are strictly bounded with zero slice/timer leaks.
- **I6 (Object storage only):** No external coordinator/cache/DB. Any peer RPC optimization must gracefully degrade to object storage when peers are unreachable, partitioned, or running older code.
- **I7 (Horizon–Interval Safety Coupling Law):**
  > If every live writer caches alarms due within horizon $H_W$ (or maintains an active overflow sentinel for any shed alarm with due time $T_{\text{shed}} < t + H_W$), and shard owner $S$ scans every interval $I_S \le H_W - \Delta_{\text{margin}}$ (plus immediate rescan on node crash/drain or shard acquisition), then **no alarm is ever late in steady state** and **no alarm is ever lost on any failure**.

---

## 3. Candidate Approaches to Explore & Spike

All spikes live in `internal/alarmspike/` behind a common cluster/store/clock simulation harness (`harness.go`) so every algorithm runs identical workloads, fault injections, and cost/latency accounting.

| ID | Approach Name | Core Mechanism | Key-Format Compatible? | Cloud Requirements |
| --- | --- | --- | --- | --- |
| **A0** | `baseline` | Current `main` exact algorithm: 16 shards, 5m scan / 5.5m horizon, 100k `map[*time.Timer]`, 64 static FIFO workers, 5s fixed retry, broadcast rescan, 256-buf 1-worker cleanup | Yes | `Walk` |
| **A1** | `edf_adaptive_horizon` | **Single-timer Min-Max Heap** (memory-byte budgeted, EDF eviction of latest-due) + **Adaptive Horizon & Scan Interval** (scales up to `H_max = 1h–4h` when sparse, shrinks dynamically on eviction watermark) + **Distributed Overflow Sentinel** (gRPC notify with ACK + asymmetric-partition self-fallback) + **Single-node exact next-due sleep** + **Join-delta rescan** | Yes | `Walk` |
| **A2** | `push_first_owner` | **Write-Through RPC Push** from writer to shard owner for near-term alarms (local fallback if RPC fails) + Min-Max Heap + Long fallback sweep (`1h`) + crash-local rescan (evaluates RPC-push vs writer-local trade-off) | Yes | `Walk` + peer RPC |
| **A3** | `cursor_aimd_scan` | **AIMD Density-Driven Adaptive Horizon** (additive increase when scan <= 1 page & low heap util; multiplicative decrease when > 1 page or high util) + **Optional `StartAfter` Cursor Resumption** (`WalkFrom` on S3/R2, automatic prefix fallback on Azure) + Min-Max Heap | Yes | `Walk` (optional `WalkFrom`) |
| **A4** | `time_first_hybrid` | **Time-Bucketed Key Layout** (`meta/alarms/{hour}/{shard}/{asc(ms)}/...`) with **Sparse Root-Prefix Fast Path** (1 LIST across all shards when <1 page due) switching automatically to parallel per-shard fan-out when dense + Min-Max Heap | **No** (migration needed) | `Walk` |
| **A5** | `adaptive_delivery` | **Execution & Isolation Engine**: Vegas/Gradient AIMD adaptive concurrency (`4..512`, coupled to RTT, error rate, and pod memory pressure) + **Namespace-Fair EDF Delivery Queue** (DRR across namespaces, EDF within namespace, ring-buffer zero-leak) + **Jittered Exponential Retry Backoff** + **Auto-Scaled Retired-Hint Cleanup Pool** (1..16 workers, deduped bounded queue) | Yes | `Walk` |
| **A6** | `unified_adaptive` | **Full Synthesis**: A1 (Min-Max Heap + Adaptive Horizon + Overflow Sentinel + Join-Delta + Single-Node Zero-Idle) + A3 (AIMD page-aware horizon + optional `StartAfter` cursor, tested both ON and OFF) + A5 (Adaptive Concurrency + Namespace-Fair EDF + Jittered Backoff + Auto-Scaled Hint Cleanup). Zero new required config knobs. | Yes | `Walk` (optional `WalkFrom`) |

---

## 4. Correctness & Distributed Failure Test Matrix (12 Scenarios)

Every approach **A0–A6** must pass (or explicitly document why A0 fails!) these fault-injection tests:

1. **F1 — Crash mid-timer (actor owner ≠ shard owner):** Writer sets alarm due in 20s, crashes at 5s. Must be delivered by survivor after lease takeover.
2. **F2 — Crash mid-delivery (at-least-once):** Delivery starts, owner crashes mid-handler; alarm must re-deliver on survivor and commit cleanly.
3. **F3 — Crash between hint PUT and manifest CAS (cut-off save):** Orphan hint with matching `m.Transition` must NOT fire, must NOT be deleted while transition unchanged, and must stop polling at 5s once >5m overdue.
4. **F4 — Ambiguous commit (`ErrOutcomeUnknown`):** Lost CAS reply that actually succeeded MUST still deliver on time; lost CAS reply that failed MUST NOT deliver.
5. **F5 — Timer-budget saturation + urgent alarm arrival:** Fill node timer budget with alarms due in 4m; inject urgent alarms due in 2s. Verify zero starvation & bounded lag!
6. **F6 — Asymmetric network partition (both nodes alive in S3, gRPC blocked between writer & shard owner):** Writer overflows timer budget while partitioned from shard owner. Verify alarm STILL fires on time (no silent drop)!
7. **F7 — Rolling upgrade mixed cluster (new node + legacy A0 node):** New node with adaptive long horizon paired with legacy node using 5.5m writer horizon. Verify safety under mixed versions!
8. **F8 — Storage LIST failures & 503 throttling bursts:** Transient 503s on LIST/GET/PUT during scan & delivery; verify recovery with bounded retries and no thundering herd.
9. **F9 — Node join & drain churn (scale-up / scale-down):** Rapid 3 -> 8 -> 3 scaling while alarms are scheduled and firing; verify zero lost alarms, minimal duplicate deliveries, and join LIST efficiency.
10. **F10 — Concurrent cancel/replace (debounce storm):** Actor replaces its alarm 500 times rapidly; only the final alarm fires, zero stale triggers, bounded retired-hint backlog.
11. **F11 — Clock skew (`±1 s`) between scanner and actor owner:** Early trigger rejected by actor owner (`ErrUnavailable`) must retry cleanly and fire at true due time, never dropped.
12. **F12 — Unhandled namespace due hints + handler re-enable:** Unhandled hints must not block/starve handled namespaces or break scan cursor advancement.

---

## 5. Workload Simulation & Benchmark Matrix

### 5.1 Simulated Cluster Workloads (Deterministic Virtual Clock, Multi-Node + Single-Node)

Measured metrics per workload: `LIST` ops, `PUT` ops, `GET` ops, `DELETE` ops, **R2 monthly USD** (`$4.50/M` Class A, `$0.36/M` Class B), **S3 monthly USD** (`$5.00/M` LIST/PUT, `$0.40/M` GET), **p50 / p95 / p99 / max delivery lag**, **duplicate deliveries**, **peak timer memory (bytes)**, **max goroutines**, **peer RPCs**, and **tenant fairness ratio**.

| ID | Workload | Cluster | Description |
| --- | --- | --- | --- |
| **W1** | `idle_single` | 1 node, 24h | Alarms enabled, 0 alarms scheduled |
| **W2** | `idle_cluster` | 4 nodes, 24h | Alarms enabled, 0 alarms scheduled |
| **W3** | `sparse_long_horizon` | 4 nodes, 24h | 1,000 actors, 1 alarm/day each spread uniformly across 24h |
| **W4** | `steady_moderate` | 4 nodes, 1h | 100 alarms/sec steady stream, due 10s–10m ahead |
| **W5** | `thundering_herd_burst` | 4 nodes, 30m | 250,000 alarms scheduled for top-of-hour burst (exceeds per-node timer cap) + 500 urgent 2s alarms arriving mid-burst |
| **W6** | `debounce_sliding_window` | 4 nodes, 30m | 5,000 active actors each resetting `SetAlarm(now + 10m)` 20 times (100k updates, 95% superseded) |
| **W7** | `noisy_neighbor_isolation` | 4 nodes, 10m | Namespace A: 200 alarms with 120s slow handlers; Namespace B: 2,000 fast 5ms alarms arriving continuously |
| **W8** | `pod_pressure_overload` | 4 nodes, 10m | High pod RAM/restore pressure (`ErrOverloaded` above concurrency ~24) + burst of 5,000 alarms |
| **W9** | `churn_crash_scale` | 3→8→4 nodes, 1h | 20 alarms/sec + 5 scale-ups + 2 abrupt crashes + 1 rolling drain |
| **W10** | `large_cluster_high_scale` | 32 nodes, 30m | 2,000 alarms/sec across 32 nodes (tests >16 nodes scaling & fan-out) |

### 5.2 Go Microbenchmarks (`go test -bench=. -benchmem`)

1. `BenchmarkTimerStoreInsertPop`: `map[string]*time.Timer` (`time.AfterFunc`) vs compact Min-Max Heap (1 timer) at 1k, 10k, 100k entries — measuring ns/op, B/op, allocs/op, and live heap bytes (`runtime.MemStats`).
2. `BenchmarkTimerStoreSaturatedEvict`: Sustained inserts at capacity cap (100k) comparing reject vs EDF max-eviction.
3. `BenchmarkDeliveryQueue`: `a.due[1:]` slice leak vs ring-buffer vs Namespace-Fair DRR+EDF heap under 100k enqueue/dequeue cycles.

---

## 6. Execution Plan

1. **Step 1 (Done):** Codebase audit & plan document (`docs/rfcs/adaptive-alarms-plan.md`).
2. **Step 2:** Build deterministic virtual-clock simulation harness & exact `A0` baseline in `internal/alarmspike/`.
3. **Step 3:** Implement spikes `A1` through `A6` cleanly in `internal/alarmspike/`.
4. **Step 4:** Run full correctness & failure-injection matrix (`F1`–`F12`) across `A0`–`A6` with `-race`.
5. **Step 5:** Run full 10-workload simulation matrix (`W1`–`W10`) + Go microbenchmarks (`-benchmem`).
6. **Step 6:** Analyze all numbers, answer all 7 `VISION.md` design questions, and write `docs/rfcs/adaptive-alarms-report.md`.
