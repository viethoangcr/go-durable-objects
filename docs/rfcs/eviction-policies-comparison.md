# RFC: Idle-Actor Eviction Policies — Comparative Evaluation & Selection Guide

> [!IMPORTANT]
> **Historical evaluation.** Since v0.1.0, `EVICTION_POLICY` accepts only `adaptive` (the default, called `cost_wtinylfu` here) and `static`. The other six policies were removed from the code. Sections 4 to 7 keep their evaluation as history.

> **Status:** Implemented (`internal/eviction`, selectable via `EVICTION_POLICY`, default `adaptive`; `static` is the opt-in legacy baseline) · 2026-12-20
> **Related:** [adaptive-eviction.md](adaptive-eviction.md) · [architecture.md](../architecture.md) · [reference/evolution-v1-to-v3.md](../reference/evolution-v1-to-v3.md)
> **Reproducible Suite:** `EVICTION_SIM_FULL=1 CGO_ENABLED=1 go test -race -v ./internal/eviction -run TestEvictionSimulationMatrix`

## 1. Executive Summary

Choosing an eviction policy for `godo` is **not** the same problem as evicting key-value entries in Memcached or Redis. A `godo` pod manages **two distinct residency tiers** with very different resource costs and very different object-storage bills:

- **Tier 1 (`Hot → WarmDormant`)** closes an idle actor's SQLite handle while keeping its local database file and ownership lease intact. It frees file descriptors (`~5.4` FDs/actor), SQLite page cache RAM, and transient disk growth reserves (`ACTOR_GROWTH_RESERVE_MIB`) at **zero S3/R2 PUTs**, and reopens locally in **`2–5 ms` (`0` GETs)**.
- **Tier 2 (`WarmDormant → Evicted`)** releases the actor's lease (`1` `PublishAndRelease` PUT) and deletes its local copy. Returning later pays a **cold restore** (`25–300+ ms`, `1` claim PUT + `2–12+` GETs).

At evaluation time, we implemented and evaluated **8 candidate eviction policies** (`static`, `sieve`, `s3fifo`, `wtinylfu`, `hyperbolic`, `gdsf`, `cost_s3fifo`, `cost_wtinylfu`) plus a post-mortem of our initial prototype (`pr32_gdsf`) across **8 distinct workload distributions (`299,094` requests per policy)** using the exact production `internal/eviction` code.

### Key Findings

1. **Architecture beats formulas:** Routing FD / open-DB / transient growth-reserve pressure **exclusively to Tier 1 (`0` PUTs)** and container RAM / actual on-disk bytes to **Tier 2 (`1` PUT)**—plus **early-flushing dirty write-behind actors** before open-DB handles starve—is responsible for the largest cost and reliability gains. It cuts average R2/S3 cost by **37%–64%** and reduces admission rejections (`429`) to **`0.00%` across all 8 scenarios**.
2. **`cost_wtinylfu` (`EVICTION_POLICY=adaptive`) is the best general-purpose policy:** **`74.75%`** average warm+hot hit rate, **`$4.03/M` R2** (**−38.0%** vs `static`'s `$6.50/M`), **`0.00%` `429`s**, and **#1 or tied-#1** on scans, memory spikes, cyclic loops, and one-shot webhook storms.
3. **`cost_s3fifo` is the best simplicity-first alternative:** **`73.42%`** warm+hot hit rate, **`$4.16/M` R2** (**−36.0%** vs `static`), zero Count-Min Sketch, and faster adaptation on abrupt working-set phase shifts (`94.71%` vs `93.35%`).
4. **No single algorithm wins every niche:** `gdsf` (fixed FaasCache v2) wins extreme size/restore-cost heterogeneity (`75.24%` W+H, `$3.45/M` R2) and write-heavy bursts (`82.54%`); `sieve` wins abrupt full cohort swaps (`95.02%`, `15.0 ms` p95) but collapses to `0%` on cyclic loops; `hyperbolic` fails badly under 75% one-shot webhook storms (`11.15%`, worse than `static`).

---

## 2. ELI5: How `godo` Caching Works (The Desk, the Bookshelf, and the Offsite Warehouse)

Imagine you run a busy office where every customer has their own **ring binder** (a SQLite database). You have three places a binder can live:

```mermaid
flowchart LR
    D["Desk - Hot Actor (Open binder: fast <1ms, uses FDs + RAM + growth reserve)"]
    B["Bookshelf - WarmDormant (Closed binder: 0 FDs, 0 PUTs to shelve, 2-5ms to reopen)"]
    W["Offsite Warehouse - Cold S3/R2 (Shipped away: 1 PUT to ship, 25-300ms + GETs to retrieve)"]

    D -- "Tier 1 Demote (0 PUTs)" --> B
    B -- "Local Reopen (0 GETs, ~3ms)" --> D
    B -- "Tier 2 Evict (1 PUT)" --> W
    W -- "Cold Restore (1 PUT + N GETs)" --> D
```

| Office Analogy | `godo` State | What It Uses | Cost to Move Here | Time to Serve Next Request |
| --- | --- | --- | --- | --- |
| **Open on your Desk** | **Hot** | Open SQLite DB (`~5.4` FDs), page-cache RAM, `2–32 MiB` growth reserve | — | **`< 1 ms`** (`0` GETs) |
| **Closed on the Bookshelf** | **WarmDormant** | Tiny local `.sqlite` file + ownership lease (**`0` FDs**, **`0`** growth reserve) | **`0` PUTs** (free!) | **`2–5 ms`** (`0` GETs) |
| **Shipped to Offsite Warehouse** | **Evicted (Cold)** | Nothing on the pod | **`1` PUT** (`PublishAndRelease`) | **`25–300+ ms`** (`1` claim PUT + `2–12` GETs) |

**The Golden Rule of `godo` Eviction:**
> If your **desk** is crowded (too many open SQLite handles, FDs, or temporary growth reserves), **close binders and put them on the bookshelf (Tier 1, free)**—do **not** box them up and pay courier fees to ship them to the offsite warehouse (Tier 2)! Only ship binders to the warehouse when the **bookshelf itself** runs out of real space (container RAM, actual on-disk bytes, or `MaxActors` cap).

And one more critical rule—**Wet Ink (Dirty Write-Behind Actors):**
> If a binder has **wet ink** (unpublished write-behind mutations), you can never toss it onto the bookshelf or into a shipping box until the ink dries (flushes durably to S3/R2). If every spot on your desk is covered in wet-ink binders, **blow-dry the oldest ones early** (early-flush) instead of slamming the door (`429 ErrOverloaded`) on new customers!

---

## 3. Dimension-Routed Architecture & Lessons Learned (Bugs Fixed from Initial Prototype)

An early prototype (`pr32_gdsf`) combined all five resource pressures (`mem`, `disk`, `fd`, `actors`, `dirty`) into a single scalar score and used `a.disk` (which includes transient `GrowthReserveBytes`) in GDSF scoring. Testing exposed **6 concrete bugs** that caused a **`21.77%` average `429` error rate** in the prototype—all fixed in the production `internal/eviction` + `actor` integration:

| ID | Bug in Initial Prototype | Symptom | Fix in Production (`internal/eviction` + `actor`) |
| --- | --- | --- | --- |
| **B1** | `p_fd` and `p_actors` fed into `bandCritical`, which hard-rejected all cold admissions with `429` for 3 hysteresis ticks (~3 seconds). | Sustained `21.77%` `429`s even with 3.5 GiB free RAM. | **Dimension-routed controller:** FD / OpenDB / Reserved-Disk route **only to Tier 1** (`0` PUTs). Hard `429` admission shedding triggers **only** on instantaneous container RAM `>= 92%` (`IsMemSaturated`) and recovers immediately when RAM drops `< 92%`. |
| **B2** | GDSF divided by `a.disk` (which includes `2–32 MiB` `GrowthReserveBytes` while Hot, but shrinks to actual file size when WarmDormant). | **16×–720× score inversion:** active Hot actors looked larger and less valuable than identical WarmDormant actors and got cold-evicted first! | Track `a.actualDisk` (checkpointed DB + LTX image bytes) separately from `a.disk`; GDSF, hyperbolic, and cost policies weight open Hot actors in favor of WarmDormant, while SIEVE-based policies use queue ordering and `!Open` preference in Tier 2. |
| **B3** | `actor/cache.go` `resize()` jumped straight to Tier-2 cold eviction when `DiskHigh` was hit by transient growth reserves. | Unnecessary `PublishAndRelease` PUTs whenever Hot actors accumulated growth reserves. | Two-tier `resize()`: in non-static policies, first demote idle `Hot → WarmDormant` (`0` PUTs) to release `v.disk - v.actualDisk`; cold-evict only if still over `DiskLow`. |
| **B4** | Double exponential decay in GDSF (`rate` decayed once at `touch` and again by `exp(-λ·age)`) plus integer truncation of sub-ms `restoreMS`. | Erratic recency collapse and `0 ms` restore cost on fast local/warm restores. | Single EWMA decay + logical GDSF clock; floating-point `float64(time.Since(acquireStart)) / float64(time.Millisecond)`. |
| **B5** | Zero memory of evicted actors (`ghost` state). | Periodic or looping actors returning after eviction were treated as brand-new one-hit wonders every time. | Stable per-manager `maphash` `Entry.ID` + Ghost FIFO (`s3fifo`, `cost_s3fifo`, `gdsf`) and Count-Min Sketch (`wtinylfu`, `cost_wtinylfu`) retain frequency history across evictions. |
| **B6** | Unbounded concurrent Stage-1 `16 MiB` optimistic restores. | A burst of concurrent restores of unknown large DBs could overcommit disk before Stage-2 resizing. | `MaxConcurrentRestores` semaphore (`EVICTION_MAX_CONCURRENT_RESTORES`, default `max(16, MaxOpenDBs/4)` in non-static mode), released as soon as `ReserveGrowthStep` reserves the true DB size. The server publisher's restore channel also defaults to `32` and caps explicit values at `256`. |
| **S8** | Dirty write-behind actors pinned all `MaxOpenDBs` handles for their full `WriteBehindWindow` (e.g., 10s). | `16.25%` `429` starvation in write-heavy workloads even under non-static policies. | **Early-flush hint (`flushWB` channel):** when `openPct >= 80%`, `dirtyPct >= 75%`, `memPct >= 85%`, or `reclaimSlot(true)` finds no clean open DB, signal the oldest dirty actors to flush durably ahead of schedule—cutting S8 `429`s from **`16.25% → 0.00%`** with zero lost writes. |

---

## 4. Every eviction algorithm explained (ELI5 + technical + pros and cons)

Only `adaptive` (`cost_wtinylfu`) and `static` ship in v0.1.0. The descriptions
below preserve all 8 policies from the evaluation.

All non-static policies share the **dimension-routed pressure controller** (`internal/eviction/pressure.go`) and **SIEVE** (or policy-native scoring) on Tier 1 (`Hot -> WarmDormant`). They differ primarily in how they choose **Tier-2 (`WarmDormant -> Evicted`)** victims when `MaxActors`, container RAM, or actual disk bytes become tight.

### 4.1 `static` — Fixed Kitchen Timers + Oldest-First (Legacy Baseline)

- **ELI5:** Every binder gets two egg timers: after 15 seconds untouched it goes on the bookshelf; after 30 seconds untouched it is boxed up and shipped to the warehouse—**even if the office is completely empty!** If you run out of space early, you kick out whichever binder sat untouched the longest (LRU).
- **How it works:** Fixed `IdleDBClose` / `IdleEvict` sweep timers in `actor/cache.go`, pure LRU (`oldest()`) on overflow, conservative `1–2 GiB` worst-case restore reservations.
- **Pros:**
  - Simple, completely deterministic, zero extra data structures.
  - Preserves exact legacy behavior for existing deployments and tests.
- **Cons:**
  - **Timer cliff:** Periodic workloads (e.g., an actor invoked every 45s) hit **`0%` hit rate** and pay a cold restore on every single call (`$13.99/M` R2 in S4).
  - **No scan resistance:** One-shot Zipf tail traffic or batch scans flush out hot actors.
  - **Size-blind and cost-blind:** Evicts a `250 ms` large actor just as readily as a `25 ms` tiny actor.
  - **No write-behind early-flush:** Dirty actors starve `MaxOpenDBs` (`16.25%` `429`s in S8).

---

### 4.2 `sieve` — SIEVE (Zhang et al., NSDI '24)

- **ELI5 — "The Sticky-Note Book-Return Cart":** Line all binders up in a single row in the order they arrived. Whenever someone uses a binder, stick a yellow Post-it note on it (`visited = true`). A librarian walks along the row with a pointer ("the hand") looking for a binder to ship out: if a binder has a Post-it note, **peel off the note and keep walking** (second chance); the first binder **without** a note gets evicted! New binders always enter at the front of the line, while older popular binders stay in place instead of jumping to the front.
- **How it works:** Single doubly-linked FIFO queue with a moving eviction hand and 1 visited bit per entry (`internal/eviction/queues.go`, `sieve.go`). `OnHit` only flips a single bit—no list relinking, no lock contention on hot hits.
- **Pros:**
  - **#1 on abrupt cohort phase shifts** (`S2: 95.02%` W+H, `15.0 ms` p95—only policy with `15 ms` p95 on S2!). Because old popular items are not moved to the head of the queue, when an old cohort goes cold, the eviction hand sweeps them out cleanly in one pass.
  - Ultra-simple (~60 LOC), `O(1)` amortized, minimal memory overhead.
  - Naturally filters one-shot scans better than LRU (unvisited newcomers get swept quickly).
- **Cons:**
  - **Zero loop resistance:** On cyclic working sets slightly larger than cache (`S6`: 320 actors looped over 250 slots), every actor is evicted just before its next visit (**`0.00%`** hit rate, same as `static`!).
  - **Size- and restore-cost-blind:** Performs poorly when actor DB sizes and cold-restore costs vary widely (`S3: 60.54%` W+H, `$4.87/M` R2).
  - No ghost memory of previously evicted actors.

---

### 4.3 `s3fifo` — S3-FIFO (Yang et al., SOSP '23)

- **ELI5 — "The Small Waiting Room, Main Room, and Guestbook":** New binders don't get into the VIP Main Room right away—they start in a tiny **Waiting Room** (`S`, 10% of capacity). If a binder gets used again before leaving the Waiting Room, it graduates into the **Main Room** (`M`, 90% of capacity). If it leaves the Waiting Room untouched (a one-hit wonder!), it is shipped away and its name is written in a tiny **Guestbook** (`G`, ghost keys only—no data!). If that binder ever comes back while its name is still in the Guestbook, it skips the Waiting Room and goes straight to the Main Room. Inside the Main Room, each binder has a `0..3` popularity counter; each time the exit reaches a binder with count `> 0`, it decrements the counter and loops to the back.
- **How it works:** Three FIFO queues (`S = 10%`, `M = 90%`, key-only ghost `G = 100%`) plus a 2-bit saturating frequency counter per entry (`internal/eviction/s3fifo.go`). Only evictions from `S` enter `G`.
- **Pros:**
  - **Strong scan and one-shot resistance:** One-hit wonders die inside the 10% Waiting Room without ever polluting the 90% Main Room (`S7: 23.53%` W+H).
  - **Good cyclic loop resistance:** Ghost queue remembers returning actors (`S6: 57.47%` W+H vs `0%` for `sieve`/`static`).
  - **Fast phase-shift adaptation:** Nearly matches `sieve` on full cohort swaps (`S2: 94.71%` W+H).
  - Simple FIFO mechanics—no Count-Min Sketch, no floating-point math, zero tuning knobs.
- **Cons:**
  - **Size- and restore-cost-blind:** Treats a `50 MiB` / `280 ms` actor identically to a `128 KiB` / `25 ms` actor (`S3: 57.80%` W+H, `$5.15/M` R2).
  - Slightly lower cyclic-loop hit rate than W-TinyLFU (`57.47%` vs `67.95%` on S6) because 2-bit per-resident counters carry less long-range history than a sketch.

---

### 4.4 `wtinylfu` — W-TinyLFU / Caffeine (Einziger et al., ACM TOS '17)

- **ELI5 — "The Bouncer with a Pocket Tally Counter":** Imagine a popular club with a tiny **Entry Foyer** (Window LRU, 10%) and a big **Main Lounge** split into Probation (20%) and Protected VIP (80%). At the door stands a bouncer holding a tiny **pocket tally sheet** (a 4-bit Count-Min Sketch that remembers rough visit counts for *every* guest who recently visited, even ones who already left—and halves all counts periodically so old fame fades). Whenever the club is full, the bouncer compares the oldest guest leaving the Entry Foyer against the oldest guest in Probation: **whoever has the higher tally stays; the lower tally gets evicted!**
- **How it works:** 4-row, 4-bit saturating Count-Min Sketch with periodic halving (`resetAt = 10 × capacity`), `10%` Window LRU, and `90%` Segmented LRU (`20%` Probation / `80%` Protected) (`internal/eviction/wtinylfu.go`).
- **Pros:**
  - **Best pure frequency + recency balance:** **#1 on scans (`S1: 82.29%`), memory spike recovery (`S5: 85.96%`), cyclic over-capacity loops (`S6: 67.95%`!), and one-shot webhook storms (`S7: 23.68%`)**, plus lowest overall mean latency (`16.67 ms`) among all policies.
  - Sketch remembers evicted actors with tiny fixed memory (~`4–16 KiB`), automatically aging out stale counts via periodic halving.
- **Cons:**
  - **Size- and restore-cost-blind:** Like `s3fifo`, struggles when actor sizes and restore costs span orders of magnitude (`S3: 59.97%` W+H, `$4.93/M` R2).
  - Slightly slower to flush an entire obsolete cohort during an instant phase shift (`S2: 93.35%` vs `sieve`'s `95.02%`) until the Count-Min Sketch halves.
  - Slightly more code and pointer maintenance (3 LRU lists + 4-row sketch) than `sieve`/`s3fifo`.

---

### 4.5 `hyperbolic` — Hyperbolic / LHD Caching (Blankstein et al., USENIX ATC '17)

- **ELI5 — "Popularity per Day on the Shelf":** Instead of tracking queues or sketches, pick 16 random binders from the bookshelf and compute a simple batting average for each: `(how many times it was opened × how expensive it is to ship back) ÷ (how long it's been on the shelf × how heavy it is)`. Kick out whoever has the lowest score!
- **How it works:** Parameter-free `O(k)` randomized sampling over a dense `entryRing` (`internal/eviction/gdsf.go`). Score: `(hits × restoreCost) / (age × actualDiskMB)`, with `2×` retention preference for open Hot actors.
- **Pros:**
  - **Zero magic decay constants or tuning knobs.**
  - **Strong on heterogeneous size & restore cost** (`S3: 73.06%` W+H, `$3.66/M` R2—nearly matching `gdsf`!).
  - Very simple implementation (`~45` LOC).
- **Cons:**
  - **Catastrophic failure on one-shot webhook storms (`S7: 11.15%` W+H, `$10.84/M`—worse than `static`'s `15.25%`!):** Why? A brand-new one-shot actor has `age = 1s`, giving `1 / 1s = 1.0`, whereas a real hot actor that has lived in the cache for 200 seconds with 100 hits has `100 / 200s = 0.5`! So `hyperbolic` **evicts proven hot actors to keep brand-new one-shot webhooks**!
  - **Near-zero cyclic loop resistance (`S6: 1.01%`).**
  - No ghost memory of evicted actors.

---

### 4.6 `gdsf` — Fixed FaasCache GDSF v2 (Fuerst & Sharma, ASPLOS '21)

- **ELI5 — "The Price-per-Inch Shipping Calculator":** Every binder has a running **popularity speed** (recent hits per minute, smoothly fading over time) and a **shipping-cost sticker** (how many milliseconds and S3 GETs it took to fetch from the warehouse). When space runs short, sample `k` binders and compute `value per inch of shelf space = (popularity speed × shipping cost) ÷ actual thickness`. One-hit wonders get a `0.25×` discount so drive-by scans leave first. A small guestbook (`ghostFIFO`) remembers recently evicted binders and gives them a `2×` boost if they come back.
- **How it works:** `O(k)` randomized sampling over `entryRing` (`internal/eviction/gdsf.go`) with single EWMA rate (`90s` half-life), logical clock `clockT2`, `ActualDiskBytes` (never `GrowthReserveBytes`), one-hit `0.25×` penalty, `2×` Hot preference, and `ghostFIFO` boost.
- **Pros:**
  - **#1 on extreme size & restore-cost heterogeneity** (`S3: 75.24%` W+H, **`$3.45/M` R2**, **`31.98 ms` mean latency**—saving **50.0%** cost vs `static`!).
  - **#1 on write-heavy dirty+pinned workloads** (`S8: 82.54%` W+H, `$2.42/M` R2).
  - Strong on scans and webhook storms (`S1: 81.82%`, `S7: 23.58%`).
- **Cons:**
  - **Slowest on abrupt full phase shifts (`S2: 88.28%` W+H, `$2.24/M`):** The `90s` EWMA rate decay clings to the dead morning cohort for too long after the traffic shifts instantly to the afternoon cohort.
  - **Mediocre on cyclic loops (`S6: 23.67%` vs `67.95%` for `cost_wtinylfu`)** because uniform loop hits decay evenly and lose to logical-clock drift.
  - Sensitive to rate half-life tuning.

---

### 4.7 `cost_s3fifo` — Hybrid S3-FIFO + Disk-Pressure Cost-Density

- **ELI5 — "Waiting Room + Guestbook, plus Heavy-Box Weigh-In When the Shelf Gets Full":** Normally, act just like `s3fifo` (simple Waiting Room + Main Room + Guestbook—great for scans, phase shifts, and loops!). **The moment actual shelf space (real on-disk bytes) gets tight (`>= 65%` of `DiskHigh`), switch on the scale:** sample `k` binders and evict the one with the lowest `(S3-FIFO popularity × shipping cost) ÷ actual thickness` so bulky, cheap-to-restore binders make room for small or expensive ones.
- **How it works:** Embeds `s3fifoPolicy` (`internal/eviction/s3fifo.go`) plus a dense `entryRing`. When `diskPressure == false`, delegates directly to `s3fifo`; when `diskPressure == true` (`ActualDiskBytes >= 65%` of `DiskHigh` or disk `resize()`), uses `O(k)` sampled cost-density weighted by S3-FIFO's `freqS3` and `inMainS3`.
- **Pros:**
  - **#2 overall across all 8 scenarios** (`73.42%` avg W+H, `$4.16/M` R2, `0.00%` 429s).
  - Combines S3-FIFO's simplicity, scan resistance, and fast phase-shift adaptation (`S2: 94.71%`) with near-GDSF performance under tight disk heterogeneity (`S3: 72.30%` vs `s3fifo`'s `57.80%` — a **+14.5 percentage-point jump**!).
  - No Count-Min Sketch, no time-decay constants.
- **Cons:**
  - Slightly trails `cost_wtinylfu` on cyclic over-capacity loops (`S6: 57.47%` vs `67.95%`).
  - Slightly higher mean latency on S3 (`39.92 ms` vs `gdsf`'s `31.98 ms`) because it samples `k` candidates without continuous EWMA rates (`k = 16` in the simulation matrix below; production default `EVICTION_SAMPLE_K=8`).

---

### 4.8 `cost_wtinylfu` (`adaptive` Default) — Hybrid W-TinyLFU + Disk-Pressure Cost-Density

- **ELI5 — "The Bouncer + Pocket Tally Counter, plus Heavy-Box Weigh-In When the Shelf Gets Full":** Normally, act like `wtinylfu` (Window + Probation/Protected SLRU + 4-bit Count-Min Sketch—the strongest overall hit rate on scans, spikes, loops, and webhook storms). **When actual on-disk bytes get tight (`>= 65%` of `DiskHigh`), weigh candidates by `(CMS tally × shipping cost) ÷ actual thickness`** via `O(k)` sampling so massive low-value DBs never crowd out dozens of hot small DBs or expensive-to-restore actors.
- **How it works:** Embeds `wTinyLFUPolicy` (`internal/eviction/wtinylfu.go`) plus `entryRing`. When `diskPressure == false`, runs standard W-TinyLFU; when `diskPressure == true`, scores sampled candidates by `((1 + cms.est(ID)) × restoreCost) / actualDiskMB`, with `2×` retention preference for open Hot actors.
- **Pros:**
  - **#1 overall winner across all 8 scenarios:** **`74.75%`** avg warm+hot hit rate, **`$4.03/M` R2** / **`$4.47/M` S3** (**−38.0%** cost vs `static`), **`0.00%` `429`s**, fewest total Tier-2 cold evictions (**`70,703`** vs `106,111` for `static`).
  - **Zero Achilles' heel:** Scores strongly across *every single* scenario—never drops below `72.99%` on S3, `67.95%` on S6 loops, `93.35%` on S2 phase shifts, or `81.80%` on S8 write-heavy workloads.
  - Automatically adapts to both actor-count-bound pods and disk-bound pods without operator tuning.
- **Cons:**
  - Highest internal mechanism count (SIEVE Tier 1 + 3-list SLRU + 4-row CMS + `entryRing`), though still compact (~190 LOC, zero allocations on hits, `O(1)` time).
  - Marginally slower on instant phase shifts (`S2: 93.35%`) than `sieve` (`95.02%`) or `cost_s3fifo` (`94.71%`).

---

## 5. Side-by-Side Architecture & Property Comparison

| Policy (`EVICTION_POLICY`) | Tier-2 Structure | Per-Actor Extra RAM | Time Complexity | Scan Resistant | Phase-Shift Speed | Loop Resistant (S6) | Size & Cost Aware (S3) | Ghost / History Across Evictions |
| --- | --- | --- | --- | :---: | :---: | :---: | :---: | :---: |
| `static` | Fixed timers + LRU scan | `0 B` | `O(N)` scan | No | Good | None (`0%`) | No | None |
| `sieve` | Single FIFO + hand + 1 bit | `~48 B` | `O(1)` amort. | Good | **Best** (`95.0%`) | None (`0%`) | No | None |
| `s3fifo` | 3 FIFOs (`S`/`M`/`G`) + 2-bit freq | `~64 B` + ghost | `O(1)` amort. | **Great** | **Great** (`94.7%`) | Good (`57.5%`) | No | Ghost FIFO `G` |
| `wtinylfu` | Window + SLRU + 4-bit CMS | `~64 B` + CMS | `O(1)` | **Best** | Good (`93.4%`) | **Best** (`68.0%`) | No | 4-bit CMS |
| `hyperbolic` | Dense ring + `O(k)` sample | `~16 B` | `O(k)` | **Poor** (fails S7) | Good (`93.7%`) | Poor (`1.0%`) | **Great** (`73.1%`) | None |
| `gdsf` | Dense ring + EWMA + clock + ghost | `~32 B` + ghost | `O(k)` | **Great** | Slow (`88.3%`) | Fair (`23.7%`) | **Best** (`75.2%`) | Ghost FIFO |
| `cost_s3fifo` | `s3fifo` + disk-bound `O(k)` density | `~72 B` + ghost | `O(1)` / `O(k)` | **Great** | **Great** (`94.7%`) | Good (`57.5%`) | **Great** (`72.3%`) | Ghost FIFO `G` |
| **`cost_wtinylfu` (`adaptive`)** | `wtinylfu` + disk-bound `O(k)` density | `~72 B` + CMS | `O(1)` / `O(k)` | **Best** | Good (`93.4%`) | **Best** (`68.0%`) | **Great** (`73.0%`) | 4-bit CMS |

---

## 6. Benchmark Methodology & 8 Workload Scenarios

All benchmarks execute the **exact production `internal/eviction.Policy` and `internal/eviction.Controller`** code in [`internal/eviction/sim_test.go`](../../internal/eviction/sim_test.go) and [`internal/eviction/sim_scenarios_test.go`](../../internal/eviction/sim_scenarios_test.go) (`299,094` requests per policy, deterministic PRNG seeds, run with `SampleK = 16` vs. production default `EVICTION_SAMPLE_K=8`).

Cost model uses published cloud pricing:
- **Cloudflare R2 Standard:** `$4.50/M` Class A (`PUT`/`LIST`), `$0.36/M` Class B (`GET`)
- **AWS S3 Standard:** `$5.00/M` `PUT`/`LIST`, `$0.40/M` `GET`

| ID | Scenario Name | Real-World Use Case | Traffic Distribution & Pod Constraints | Requests |
| --- | --- | --- | --- | ---: |
| **S1** | `zipf_plus_scan` | Multi-tenant SaaS + hourly analytics scan | Zipf (`s=1.15`, 2,000 actors) + sequential scan over 1,500 one-shot cold actors; `120` OpenDBs / `350` MaxActors. | 44,977 |
| **S2** | `cohort_phase_shift` | Live events / timezone follow-the-sun | Piecewise Zipf (`s=0.95`) across 3 disjoint cohorts of `260` actors, `120s` shifts with 10% previous-cohort carryover; `120` OpenDBs / `300` MaxActors. | 54,050 |
| **S3** | `heterogeneous_cost_size` | Mixed lightweight counters + heavy AI/doc actors | Bimodal: `60` heavy actors `4–24 MiB` (restore `140+8×size` ms, `4+size/4` GETs) + `1,500` tiny actors `0.064 MiB` (`25 ms`, `2` GETs), 25% heavy traffic; `90` OpenDBs / `350` MaxActors / `640 MiB` `DiskHigh`. | 44,780 |
| **S4** | `periodic_timer_cliff` | IoT sensors / cron polling every 45s | `400` actors: `200×N(45s,4s)` + `200×N(90s,6s)` (writes) under abundant pod resources (`120` OpenDBs / `500` MaxActors); tests idle retention. | 4,004 |
| **S5** | `abundance_spike_recovery` | Noisy-neighbor / burst memory pressure | Zipf workload while external container RAM spikes `600 MiB → 3,750 MiB` (`91.6%` of `4 GiB`) and recovers. | 50,911 |
| **S6** | `looping_over_capacity` | Batch reconciliation / fixed fleet polling | Sequential cyclic scan over `320` actors with `MaxActors = 250` (`1.28×` capacity — classic LRU/SIEVE thrashing trap). | 19,200 |
| **S7** | `oneshot_webhook_storm` | Payment / IoT ingress with 75% unique IDs | `75%` brand-new one-shot actors + `25%` Zipf (`s=0.90`) over `150` sticky actors; `100` OpenDBs / `260` MaxActors. | 35,987 |
| **S8** | `write_heavy_dirty_pinned` | Collaborative chat / editors (streams + write-behind) | `20` WebSocket-pinned actors + `35%` write Zipf traffic over `900` actors with `5s` `WriteBehindWindow`; `80` OpenDBs / `250` MaxActors / `60` `MaxDirtyActors`. | 45,185 |

---

## 7. Complete Production Benchmark Results

### 7.1 Aggregate Scoreboard (All 8 Scenarios, `299,094` Reqs/Policy)

| Rank | Policy | Avg Warm+Hot % | Avg Cold % | Avg 429 % | Avg Mean Latency | Avg R2 $/M | Avg S3 $/M | Total T2 Evictions | R2 Cost vs `static` |
| :---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **1** | **`cost_wtinylfu` (`adaptive`)** | **74.75%** | **25.25%** | **0.00%** | 17.46 ms | **$4.03** | **$4.47** | **70,703** | **−38.0%** |
| **2** | **`cost_s3fifo`** | **73.42%** | 26.58% | **0.00%** | 18.12 ms | **$4.16** | **$4.62** | 72,683 | **−36.0%** |
| 3 | `wtinylfu` | 73.13% | 26.87% | **0.00%** | **16.67 ms** | $4.18 | $4.64 | 76,810 | −35.7% |
| 4 | `s3fifo` | 71.61% | 28.39% | **0.00%** | 17.41 ms | $4.33 | $4.81 | 79,454 | −33.4% |
| 5 | `gdsf` (fixed FaasCache v2) | 68.85% | 31.15% | **0.00%** | 18.92 ms | $4.59 | $5.10 | 81,043 | −29.4% |
| 6 | `sieve` | 64.63% | 35.37% | **0.00%** | 19.80 ms | $5.00 | $5.56 | 89,646 | −23.1% |
| 7 | `hyperbolic` | 63.94% | 36.06% | **0.00%** | 21.19 ms | $5.07 | $5.63 | 91,334 | −22.0% |
| 8 | `static` (`main` baseline) | 47.70% | 50.27% | 2.03% | 27.09 ms | $6.50 | $7.22 | 106,111 | baseline |
| — | *`pr32_gdsf` (buggy prototype)*[^1] | *53.89%* | *24.34%* | ***21.77%*** | *18.88 ms* | *$4.78* | *$5.31* | *111,833* | *broken (429s)* |

[^1]: Measured in the initial prototype ablation before fixes B1–B3 and S8 early-flush; its R2 $/M excluded the `21.77%` rejected (`429`) requests.

### 7.2 Per-Scenario Warm+Hot Hit Rate (%)

| Policy | S1 Scan | S2 Phase Shift | S3 Size/Cost | S4 45s Timer | S5 Mem Spike | S6 Loop > Cap | S7 75% Webhooks | S8 Dirty+Pinned | **Average** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `static` | 78.34% | 94.47% | 40.86% | 0.00% | 82.71% | 0.00% | 15.25% | 69.98% *(16.25% 429)* | 47.70% |
| `sieve` | 82.15% | **95.02%** | 60.54% | **90.01%** | 85.69% | 0.00% | 22.68% | 80.96% | 64.63% |
| `s3fifo` | 81.96% | 94.71% | 57.80% | **90.01%** | 85.68% | 57.47% | 23.53% | 81.70% | 71.61% |
| `wtinylfu` | **82.29%** | 93.35% | 59.97% | **90.01%** | **85.96%** | **67.95%** | **23.68%** | 81.80% | 73.13% |
| `hyperbolic` | 79.35% | 93.72% | 73.06% | **90.01%** | 83.15% | 1.01% | 11.15% | 80.11% | 63.94% |
| `gdsf` | 81.82% | 88.28% | **75.24%** | **90.01%** | 85.66% | 23.67% | 23.58% | **82.54%** | 68.85% |
| `cost_s3fifo` | 81.96% | 94.71% | 72.30% | **90.01%** | 85.68% | 57.47% | 23.53% | 81.70% | 73.42% |
| **`cost_wtinylfu`** | **82.29%** | 93.35% | 72.99% | **90.01%** | **85.96%** | **67.95%** | **23.68%** | 81.80% | **74.75%** |

### 7.3 Per-Scenario Cloudflare R2 Cost ($/M Requests)

| Policy | S1 Scan | S2 Phase Shift | S3 Size/Cost | S4 45s Timer | S5 Mem Spike | S6 Loop > Cap | S7 75% Webhooks | S8 Dirty+Pinned | **Average** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `static` | $2.98 | $1.64 | $6.90 | $13.99 | $2.79 | $11.16 | $10.44 | $2.12 *(16.25% 429)* | $6.50 |
| `sieve` | $2.60 | **$1.59** | $4.87 | **$5.02** | $2.50 | $11.16 | $9.72 | $2.57 | $5.00 |
| `s3fifo` | $2.62 | $1.62 | $5.15 | **$5.02** | $2.50 | $5.57 | $9.63 | $2.50 | $4.33 |
| `wtinylfu` | **$2.59** | $1.75 | $4.93 | **$5.02** | **$2.47** | **$4.56** | **$9.62** | $2.49 | $4.18 |
| `hyperbolic` | $2.88 | $1.71 | $3.66 | **$5.02** | $2.74 | $11.06 | $10.84 | $2.65 | $5.07 |
| `gdsf` | $2.64 | $2.24 | **$3.45** | **$5.02** | $2.50 | $8.86 | $9.63 | **$2.42** | $4.59 |
| `cost_s3fifo` | $2.62 | $1.62 | $3.78 | **$5.02** | $2.50 | $5.57 | $9.63 | $2.50 | $4.16 |
| **`cost_wtinylfu`** | **$2.59** | $1.75 | $3.71 | **$5.02** | **$2.47** | **$4.56** | **$9.62** | $2.49 | **$4.03** |

### 7.4 Ablation: Impact of Write-Behind Early-Flush on S8 (`write_heavy_dirty_pinned`)

| Mode | S8 Warm+Hot % | S8 Cold % | S8 429 Sheds | Early Flushes | Outcome |
| --- | ---: | ---: | ---: | ---: | --- |
| `static` (no early-flush) | 69.98% | 13.77% | **16.25% (7,344 reqs)** | 0 | Open DB handles starved by dirty actors |
| Non-static **without** early-flush | 69.98% | 13.77% | **16.25% (7,344 reqs)** | 0 | Identical starvation—eviction cannot touch dirty actors |
| Non-static **with** early-flush (`cost_wtinylfu`) | **81.80%** | 18.20% | **0.00% (0 reqs)** | 7,469 | Oldest dirty actors flush durably ahead of `WriteBehindWindow`; zero data loss, zero 429s |

---

## 8. Decision guide

Only `adaptive` and `static` are valid in v0.1.0. Use `adaptive` unless you need
the legacy fixed timers and worst-case restore reservations of `static`.

```mermaid
flowchart TD
    Q0["Do you need exact legacy fixed timers and 1-2 GiB restore reservations?"]
    Q0 -- "Yes" --> PStatic["EVICTION_POLICY=static (opt-in legacy)"]
    Q0 -- "No" --> PAdaptive["EVICTION_POLICY=adaptive (default)"]
```

| Workload | Choice | Why |
| --- | --- | --- |
| General production or mixed multi-tenant SaaS | `adaptive` | Best overall in the historical evaluation (`74.75%` W+H, `$4.03/M` R2). It resists scans, loops, webhook storms, and disk-bound size skew. |
| Conservative rollout or exact legacy behavior | `static` | Preserves fixed timers and worst-case `1-2 GiB` restore reservations. |

### Historical scenario matrix (removed policies)

The rows below record the earlier 8-policy evaluation. Policies other than
`adaptive` and `static` are no longer accepted by `EVICTION_POLICY`.

| Workload Profile | Best historical `EVICTION_POLICY` | Why |
| --- | --- | --- |
| **General production / mixed multi-tenant SaaS** | **`adaptive`** (`cost_wtinylfu`) | #1 overall (`74.75%` W+H, `$4.03/M` R2), immune to scans, loops, webhook storms, and disk-bound size skew. |
| **Simple operations / rapid timezone or live-event phase shifts** | **`cost_s3fifo`** | #2 overall (`73.42%` W+H, `$4.16/M` R2), zero sketch/decay math, rapid cohort turnover (`94.71%` on S2). |
| **Extreme DB size/cost skew (e.g., tiny counters + 50 MiB AI agents on tight emptyDir)** | **`gdsf`** | #1 on S3 (`75.24%` W+H, `$3.45/M` R2, `31.98 ms` mean) and S8 (`82.54%`). |
| **Pure follow-the-sun full cohort rotation (uniform small DBs, no cyclic loops)** | **`sieve`** | #1 on abrupt cohort swaps (`95.02%` W+H, `15.0 ms` p95), minimal memory overhead. |
| **Batch polling / reconciliation loops over fixed fleets larger than RAM** | **`wtinylfu`** or **`adaptive`** | Highest loop hit rate (`67.95%` vs `0%` for `static`/`sieve`). |
| **One-shot webhook / payment ingestion floods** | **`adaptive`** or **`cost_s3fifo`** | Filters 75% one-hit wonders out of main cache (`23.68%` / `23.53%`); **avoid `hyperbolic`** (`11.15%`). |
| **Conservative rollout / baseline benchmarking** | **`static`** | Legacy baseline; preserves fixed timers and worst-case `1-2 GiB` restore reservations. |

### Enabling in production

```sh
# Recommended general-purpose adaptive eviction (the default):
EVICTION_POLICY=adaptive

# Opt in to the legacy fixed-timer policy instead:
# EVICTION_POLICY=static

# Optional tuning (shown with defaults):
EVICTION_MEM_LOW_PCT=55
EVICTION_MEM_HIGH_PCT=85
EVICTION_FD_LOW_PCT=50
EVICTION_FD_HIGH_PCT=85
EVICTION_DISK_LOW_PCT=60
EVICTION_DISK_HIGH_PCT=85
EVICTION_SAMPLE_K=8
# Leave unset for auto (passing 0 fails startup validation):
# EVICTION_MAX_CONCURRENT_RESTORES=16   # auto: max(16, MaxOpenDBs/4) in non-static modes
# EVICTION_ABUNDANT_EVICT_AGE_S=3600    # auto: 3600s (60m) idle floor when abundant
```

All `EVICTION_*` variables are durable-only and are rejected when starting `godo -local`.
