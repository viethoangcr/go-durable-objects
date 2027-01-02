# RFC: Pressure-Aware Smart Idle-Actor Eviction

> [!IMPORTANT]
> **Since v0.1.0** only `adaptive` (called `cost_wtinylfu` here) and `static` exist. The other policies were removed; this document keeps their evaluation as history.

> **Status:** Implemented (`internal/eviction`, selectable via `EVICTION_POLICY`, default `adaptive`; `static` is the opt-in legacy baseline) · 2026-12-20
> **Grounded in:** [reference/evolution-v1-to-v3.md](../reference/evolution-v1-to-v3.md#56-suite-4--2-pod-2-cpu--4-gib-1000-rps-stress-progression--pprof) (`2 CPU / 4 GiB` pod profile)
> **Related:** [eviction-policies-comparison.md](eviction-policies-comparison.md) · [architecture.md](../architecture.md) · [guides/testing.md](../guides/testing.md)

> [!NOTE]
> **Historical Design RFC vs. Shipped Implementation:** Sections 1–4 below preserve the original proposal as written before simulation testing. The **shipped implementation** in `internal/eviction/` refined this design in three key ways:
> 1. **Dimension-routed reclamation** — `SweepPlan` uses raw percentage thresholds (routing FD / `MaxOpenDBs` / reserved-disk pressure exclusively to Tier-1 `Hot → WarmDormant` at 0 PUTs and write-behind **early-flush**, never Tier-2 cold eviction); the smoothed EWMA band is telemetry/hysteresis state, and cold admission sheds `429` only on instantaneous container RAM `>= 92%`.
> 2. **Separate `actualDisk` tracking** and bounded `MaxConcurrentRestores`.
> 3. **Pluggable policies:** 8 policies were evaluated. Since v0.1.0 only `adaptive` (which was `cost_wtinylfu`, the overall winner across all 8 scenarios) and `static` remain.
>
> For the exact shipped behavior and policy selection, see [eviction-policies-comparison.md](eviction-policies-comparison.md), [reference/state-machines.md](../reference/state-machines.md#27-eviction-pressure-hysteresis--policy-queues), and [reference/configuration.md](../reference/configuration.md#4-eviction-policy--pressure-configruntimeeviction).

## 1. Motivation & Profiling Evidence (Historical Context)

`godo` originally managed actor lifetime with **static timers and static worst-case reservations**:

- `IDLE_DB_CLOSE_DELAY_S` and `IdleEvict = 2 * IdleDBClose` evict actors on the same fixed schedule whether a pod is at **5% memory/FD utilization** or **95% saturation**.
- `actor/cache.go` (`claimSlot` / `withImage`) reserves up to **`2 GiB` per concurrent cold restore** (`ltxlog.MaxPages * PageSize` doubled by `withImage()`), which caps a default `7 GiB` `DiskHigh` pod at **`3` concurrent restores**.
- `internal/eviction/static.go` (the legacy `static` policy) uses pure **FIFO/LRU** across all idle actors — a single scan over long-tail Zipf actors evicts hotter, more expensive-to-restore actors equally with one-shot cold actors.

Real profiling on **2 CPU / 4 GiB** pods ([reference/evolution-v1-to-v3.md](../reference/evolution-v1-to-v3.md#56-suite-4--2-pod-2-cpu--4-gib-1000-rps-stress-progression--pprof)) shows why this is backwards:

- **Under abundance** (`stress_warm_reads`: `256` warm actors at `999.45 RPS`), Go heap is only **`8.14 MB` (`0.2%` of 4 GiB)** and CPU is **`~9%` of 2 cores**. Keeping actors warm indefinitely gives **`0.072` GETs/read (`$0.25/M` R2)** and **`10.6ms` p50** — evicting them wastes S3/R2 `claim` + `restore` + `release` ops for zero benefit.
- **Under scarcity** (`stress`: `1,106` unique Zipf actors on 2 pods), each open SQLite actor holds **`~5.4` FDs** (`5,957` FDs total across 2 pods) and **`~2.4` goroutines** (`2,651` total), while a **Warm Dormant** actor (SQLite closed, ownership & local file kept) costs **`0` FDs**, **`0` `sql.DB` opener goroutines**, and **`0` store PUTs** to demote!

## 2. Goal: Multi-Tier Resident Lifecycle

Decouple **closing expensive OS/SQLite resources** from **releasing durable ownership**:

```mermaid
stateDiagram-v2
    [*] --> Restoring: cold Invoke
    Restoring --> Hot: claim + restore OK
    Hot --> WarmDormant: demote DB (0 PUTs, 0 FDs)
    WarmDormant --> Hot: local reopen (~2-5 ms, 0 GETs)
    WarmDormant --> ColdReleasing: scarcity or long idle
    ColdReleasing --> Evicted: PublishAndRelease (1 PUT)
    Hot --> ColdReleasing: critical pressure / shutdown
    Evicted --> [*]
```

| Tier | SQLite DB Open | Local File Kept | Lease Ownership Kept | FDs / Actor | Resume Cost | Demotion Store Cost |
| --- | :---: | :---: | :---: | ---: | --- | ---: |
| **Hot** | Yes | Yes | Yes | ~5.4 | `<1 ms` | — |
| **Warm Dormant** | **No** | Yes | Yes | **0** | `2–5 ms` (0 GETs) | **0 PUTs** |
| **Cold Evicted** | No | No | No | 0 | `25–200 ms` (GET + claim) | `1` `PublishAndRelease` |

## 3. Composite Resource-Pressure Controller (`P ∈ [0, 1]`)

Every tick (`1s`) and on admission pressure, compute a normalized composite pressure score:

$$P = \max\Big(p_{\text{mem}},\; p_{\text{disk}},\; p_{\text{fd}},\; p_{\text{actors}},\; p_{\text{dirty}}\Big)$$

where each dimension maps current usage linearly between its `low` and `high` watermarks:

$$p_k = \text{clamp}\left(\frac{u_k - \text{low}_k}{\text{high}_k - \text{low}_k},\; 0,\; 1\right)$$

- **`p_mem`**: process RSS (cgroup v2 `memory.current` / `GOMEMLIMIT`) relative to pod memory limit (`low = 55%`, `high = 85%`)
- **`p_disk`**: actual + reserved `emptyDir` bytes (`low = 60%`, `high = 85%`)
- **`p_fd`**: open FDs vs `RLIMIT_NOFILE` / `MaxOpenDBs` (`low = 50%`, `high = 85%`)
- **`p_actors`**: resident actor table entries vs `MaxActors` (`low = 60%`, `high = 90%`)
- **`p_dirty`**: dirty write-behind actors vs `MaxDirtyActors` (`low = 50%`, `high = 90%`)

```mermaid
flowchart LR
    S["Sample cgroup mem, disk, FDs, actors, dirty"] --> P["Composite P = max(p_k) + EWMA smoothing"]
    P --> B0["Abundant (P < 0.50): Keep warm (DB 10m, Evict 1h)"]
    P --> B1["Elevated (0.50-0.75): Demote Hot -> WarmDormant (DB 60s)"]
    P --> B2["Scarce (0.75-0.90): Sampled GDSF demotion + cold evict"]
    P --> B3["Critical (P >= 0.90): Immediate reclaim + 429 admission shed"]
```

### Operating Bands & Hysteresis

| Band | Pressure `P` | Exit Threshold (Hysteresis) | Hot → WarmDormant | WarmDormant → Evict | Admission Behavior |
| --- | --- | --- | --- | --- | --- |
| **Abundant** | `< 0.50` | — | `10m` (or never if below low) | `60m` | Admit all |
| **Elevated** | `0.50 – 0.75` | `< 0.42` | `60s` (lowest score first) | `15m` | Admit all |
| **Scarce** | `0.75 – 0.90` | `< 0.67` | Immediate batch demotion | `2m` (coldest GDSF) | Throttle cold restores first |
| **Critical** | `>= 0.90` | `< 0.82` | Immediate (all idle) | Immediate (lowest score) | Return `429 ErrOverloaded` |

Smooth `P` with an EWMA ($\alpha = 0.3$) and require 3 consecutive samples below the exit threshold before relaxing a band, preventing oscillation.

## 4. Smart Victim Scoring (Scan-Resistant Cost-Aware GDSF)

Instead of pure `a.last` (LRU), score each evictable candidate using a lightweight **Greedy-Dual-Size-Frequency** formula:

$$\text{KeepScore}(a) = \frac{\text{EWMA\_Rate}(a) \times \text{RestoreCost}(a)}{\max(\text{Footprint}(a),\; 1\text{ MiB})} \times \exp\big(-\lambda(P) \cdot \text{idle\_age}(a)\big)$$

- **`EWMA_Rate(a)`**: per-actor request rate updated on every turn in `O(1)` (1 float + 1 timestamp, decaying exponentially with half-life `60s`).
- **`RestoreCost(a)`**: estimated cold-restore penalty in ms (e.g., `1.0` for WarmDormant reopen, `10 + log2(size_mb) * 5` + recent RTT for cold S3/R2 restore + `.seg` replay).
- **`Footprint(a)`**: bytes (or FDs when `p_fd` is the dominant pressure dimension) freed by demoting/evicting `a`.
- **`λ(P)`**: decay aggressiveness scaled by pressure `P` (gentle when Abundant, steep when Scarce/Critical).

### Defeating Zipf Tail Scan Pollution (S3-FIFO Admission Hint)
One-hit cold actors in a `5,000`-actor Zipf tail should **never** displace a warm hot actor:
- Track a 2-bit `hits` counter (`0..3`) on each actor.
- Candidates with `hits == 0` (touched only once) get a **`0.25×` score penalty**, ensuring one-shot cold scans are demoted to WarmDormant / evicted first.

### O(1) Sampled Victim Selection
Avoid sorting thousands of actors under `Manager.mu`:
- Maintain a compact slice of active actor pointers (or sample `k = 8` random candidates, Redis-style, from `m.actors`).
- Compute `KeepScore(a)` for each eligible idle candidate and pick the lowest-scoring victim in **`O(k)` time** without global lock contention.

### Two-Stage Dynamic Restore Reservation
Replace the static `2 GiB` reservation in `claimSlot()` with:
1. **Stage 1 (pre-restore):** reserve `max(16 MiB, last_known_size[key])` (configurable via `ACTOR_RESTORE_RESERVE_MIB`).
2. **Stage 2 (post-restore / growth):** adjust reservation to the actual restored DB size + `ACTOR_GROWTH_RESERVE_MIB` step (`2..32 MiB`).

## 5. Safety Invariants & Edge Cases

1. **Pinned actors are never evicted:** Active streams (`!a.hub.empty()`), in-flight turns (`a.callers > 0`), and **in-flight** alarm executions (`m.alarms[key]`) stay excluded from victim selection (actors waiting for a future scheduled alarm can still be evicted and woken later via `meta/alarms/`).
2. **Dirty write-behind safety:** Never drop a close request while leaving `a.closing = true`. When selecting a dirty write-behind actor under `Scarce`/`Critical` pressure, trigger an async durable flush first; demote only after `a.dirty` clears.
3. **Lease & fencing invariants preserved:** Moving `Hot -> WarmDormant` keeps the local ownership lease intact and performs **0** object-storage mutations; moving `WarmDormant -> Evicted` always goes through `PublishAndRelease` (`s.released = true` so `session.Close` still removes `p.active`).
4. **Warm-read cost preserved:** Keeping frequently hit actors in `Hot` or `WarmDormant` ensures `0` object-storage GETs on warm reads while `p_mem` and `p_fd` stay below `high`.
5. **Graceful shutdown unaffected:** `SIGTERM` drain still releases all actors regardless of pressure band.

## 6. Configuration, Telemetry & Validation Plan

### Env Vars (All Optional, Backward-Compatible)
- `EVICTION_POLICY=static|adaptive` (default `adaptive`; `adaptive` aliases the former `cost_wtinylfu`). The other six policies (`sieve`, `s3fifo`, `wtinylfu`, `hyperbolic`, `gdsf`, `cost_s3fifo`) were removed in v0.1.0.
- `EVICTION_MEM_LOW_PCT=55` / `EVICTION_MEM_HIGH_PCT=85`
- `EVICTION_FD_LOW_PCT=50` / `EVICTION_FD_HIGH_PCT=85`
- `EVICTION_DISK_LOW_PCT=60` / `EVICTION_DISK_HIGH_PCT=85`
- `EVICTION_SAMPLE_K=8`
- `EVICTION_MAX_CONCURRENT_RESTORES` (leave unset for auto `max(16, MaxOpenDBs/4)` in non-static modes; range `1..1024`, passing `0` fails validation)
- `EVICTION_ABUNDANT_EVICT_AGE_S` (leave unset for `3600s` / `60m` abundant idle floor; range `30..86400`)

### New Prometheus Metrics
- `godo_pressure_score{dimension="mem|disk|fd|actors|dirty|composite"}` (gauge `0..1`)
- `godo_eviction_band` (gauge `0=abundant, 1=elevated, 2=scarce, 3=critical`)
- `godo_actor_demotions_total{tier="hot_to_warm|warm_to_evicted"}` (counter)
- `godo_actor_reopens_total{tier="from_warm|from_cold"}` (counter)

### Validation Against Existing Suite
1. **Abundance test (`stress_warm_reads`, `256` actors, `2C/4G`):** verify `godo_eviction_band == 0`, `hot_to_warm == 0`, `>=995 RPS`, `0` `429`s.
2. **Zipf tail scan test (`stress`, `5,000` actors, `s=1.15`, `2C/4G`):** compare `adaptive` vs `static` on `429` rate, `p95` latency, `put_match:release`, and `get:route` count via `./scripts/run-validation.sh --suite bench --replicas 2 --pod-cpu-limit 2 --pod-mem-limit 4Gi --net-profile s3_same_region`.
3. **Scarcity pressure test (`--pod-mem-limit 512Mi` or tight `DiskHigh`):** verify `P` ramps through Elevated to Scarce to Critical cleanly without OOMKill, FD exhaustion, or lost or duplicate writes.

Current `scripts/bench/config.json` modes set `EVICTION_POLICY=static`. Use `--config` with a copy that changes the mode env to compare `adaptive`.
