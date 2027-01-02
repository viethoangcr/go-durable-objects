# The algorithms behind the history window, and why they are safe

> **Status:** Built, in pull requests [212](https://github.com/viethoangcr/go-durable-objects/pull/212) to [219](https://github.com/viethoangcr/go-durable-objects/pull/219) · 2027-01-01
>
> **Belongs to:** [Choose how much history to keep, and keep none by default](pitr-window.md)

## 1. In short

The [design document](pitr-window.md) explains *what* we built and why. This document specifies *how* each algorithm works and *why* no deletion can lose data.

It has three parts:

1. **State diagrams and pseudocode** for the **six** algorithms: actor ownership, the retention window, snapshots, cleanup, alarms, and restore/PITR.
2. **A hand proof.** We state six safety invariants (F1–F6) and show that every step preserves them.
3. **A computer check** of the core file and window invariants (**F1–F4**) using a TLA+ specification (`spec/`), plus why we chose TLA+. (Reminder invariants **F5–F6** are proved by hand in [§4.5](#45-nothing-is-forgotten-f5-f6) and checked by the fault-injection tests.)

**What the proof covers.** It proves that the *design* is sound whenever the bucket satisfies the five assumptions in [section 2](#2-what-we-rely-on). It does not prove that the Go code matches the design—that is what the fault-injection tests check ([design, section 5](pitr-window.md#5-how-we-make-sure-no-data-is-lost)).

**Mental model of stored files.** Before reading the algorithms, keep these links in mind:

- `leader.json` (**pointer**) holds the current `owner`, an incrementing `epoch` counter, the `current snapshot`, the `latest` save, and the actor's 4-number `history` window.
- A **save** appends a small **change** file (and updates the pointer). **Save 1** is a full copy of the initial database and acts as the starting snapshot before any compacted snapshot exists.
- Each compacted **snapshot** has a tiny companion **note** (`.idx`) storing two pointers: the **previous snapshot** and the **history base** (the kept snapshot from which saves before this snapshot can be restored). When an intermediate snapshot body (`.ltx`) is deleted, **its `.idx` note stays** so restores and cleanup can still walk the chain.
- **Reminders** are tiny files in 16 time-sorted **shards** (`meta/alarms/` and `meta/cleanup/`).

## 2. What we rely on

If any of these assumptions fails, the proof does not hold—which is why layer 5 tests them against real S3, R2, and Azure buckets.

| # | Assumption | Provided by |
|---|---|---|
| **A1** | If two nodes try to replace the same version of `leader.json`, only one succeeds. | Bucket (conditional `PUT` / compare-and-swap) |
| **A2** | After a write or delete succeeds, every subsequent read sees it. | Bucket (strong read-after-write consistency) |
| **A3** | A stored file does not silently mutate. Snapshots are verified after upload and again before cleanup deletes older files. | Bucket + `godo` checksums |
| **A4** | Immutable data files never reuse names (128-bit random IDs). Only two file types are rewritten/reused: `leader.json` (fenced by A1) and per-day cleanup reminders (same key per actor per UTC day, [§4.5](#45-nothing-is-forgotten-f5-f6)). | `godo` |
| **A5** | Node clocks stay within a known maximum error of **1 second** (`r2ClockError = 1 s`). | Operator (NTP / time sync) |

We do **not** assume requests are fast, arrive in order, or that a node notices it lost its lease. A delete request may arrive a week late, or never.

## 3. The algorithms

### 3.1 Actor ownership

```mermaid
stateDiagram-v2
    [*] --> Owned: first use
    Free --> Owned: node claims actor
    Owned --> Owned: save
    Owned --> Free: owner releases actor
    Owned --> Free: owner dead; cleanup clears owner
    Owned --> Owned: owner dead; another node takes over
    Free --> Free: cleanup bumps pointer version
```

Every transition is **one** conditional write (compare-and-swap) of `leader.json`. By A1, pointer writes form a single linear sequence, so there is always one newest pointer. Any node holding an older version sees its next pointer write rejected.

Every claim or takeover increments the pointer's **`epoch`** counter by 1, and every file an owner uploads embeds that `epoch` in its key—so cleanup can immediately tell which uploads came from an ended epoch.

```text
claim_or_take_over(actor):                                     # works for both Free actors and dead owners
    p = read pointer                                           # 1. read pointer FIRST...
    stop if p.owner is alive
    now = read clock                                           # 2. ...then read clock (opposite of clean())
    p.owner = me
    p.epoch = p.epoch + 1
    t = max(now, time of p.latest save)                        # guard against a slow local clock
    p.history = change_setting(p.history, my_setting, t)       # section 3.2
    write p, only if pointer version is unchanged              # one CAS for owner, epoch, and window

save(change):
    if change does not fit inline: upload it under a new name (with p.epoch)
    p = my copy of pointer + change (stamped with start time)
    if a verified snapshot is ready: p.snapshot = new_snapshot # section 3.3
    write p, only if pointer version is unchanged
        success  -> tell caller "saved"; run after_snapshot_replaced if p.snapshot changed
        refused  -> I am no longer the owner: stop
        no reply -> read pointer to settle outcome.
                    Until settled: do not tell caller "saved", and delete nothing.
```

### 3.2 The retention window of one actor

Each actor stores its retention promise in four fields inside `leader.json` (`history`):

| Field | Type | Meaning |
|---|---|---|
| `keep` | Duration | Window for new saves (the last owner's `PITR_WINDOW_DAYS`). |
| `from` | Timestamp | Earliest point history is guaranteed from; older saves may already be gone. |
| `old` | Duration | Longer previous window still honoring older saves (`0` / `none` when inactive). |
| `until` | Timestamp | Time when the last promise under `old` expires (`0` / `none` when inactive). |

For readability, the pseudocode and examples below use whole days (`none` = `0`, so `t <= none` is false and `max(none, x) = x`). The Go code stores all four fields in **Unix seconds**.

```mermaid
stateDiagram-v2
    One: one window (keep)
    Two: two windows (keep, and old until a time)
    [*] --> One
    One --> One: longer setting (counts at once)
    One --> Two: shorter setting
    Two --> Two: another setting
    Two --> One: until has passed, or new setting >= old
```

```text
window(h, t):                                                  # active window duration at time t
    if t <= h.until: return max(h.keep, h.old)
    return h.keep

begins(h, t):                                                  # earliest retained boundary when window(h, t) > 0
    return max(h.from, t - window(h, t))                       # (if window(h, t) == 0, no history is kept)

change_setting(h, new, now):
    w = window(h, now)
    if now > h.until:  h.old = 0; h.until = 0                  # previous old window expired
    if new > w:        h.from  = max(h.from, now - w)          # anything older than now - w may be gone
    if new < h.keep:   h.old   = max(h.old, h.keep)            # older saves keep their promise
                       h.until = max(h.until, now + h.keep)
    h.keep = new
    if h.old <= new:   h.old = 0; h.until = 0                  # old no longer needed
    return h
```

**Why update only on claim/takeover?** Each node reads `PITR_WINDOW_DAYS` once at startup and must claim an actor before writing to it, so claiming is the only point where an actor's effective setting can change—and costs zero extra requests.

**Worked example (`cart`, 1 save/day; window changes on day 20 right after save 20):**

Before the change on day 20, `h = (keep=7, from=0, old=0, until=0)`.

- **7 → 10 days on day 20:** `w = 7`, `new > w` sets `from = max(0, 20 − 7) = 13`, `keep = 10` → **`(keep=10, from=13, old=0, until=0)`**.
- **7 → 3 days on day 20:** `w = 7`, `new < keep` sets `old = 7`, `until = 20 + 7 = 27`, `keep = 3` → **`(keep=3, from=0, old=7, until=27)`**.

| Day `t` | 7 → 10 days: `begins(h, t)` | 7 → 3 days: `window(h, t)` & `begins(h, t)` |
|---:|---|---|
| 19 | `19 − 7 = 12` (back to day 12) | `w=7`, back to day 12 |
| 20 | `max(13, 20 − 10) = 13` (change happens) | `w=7`, back to day 13 (change happens) |
| 21 | `max(13, 11) = 13` (nothing deleted yet) | `t <= 27 ⇒ w=7`, back to day 14 |
| 23 | `max(13, 13) = 13` (**full 10 days active**) | `t <= 27 ⇒ w=7`, back to day 16 |
| 27 | `27 − 10 = 17` | `27 <= 27 ⇒ w=7`, back to day 20 (last day of old window) |
| 28 | `28 − 10 = 18` | `28 > 27 ⇒ w=3`, back to day 25 (**3 days from now on**) |

**If the window shrinks twice:** `old` and `until` both take the `max` of the two shrinking transitions. A few saves stay slightly longer than promised, none expire early, and the pointer stays fixed at four numbers rather than a growing list.

### 3.3 The life of a snapshot

Each compacted snapshot stores a **history base** (`base`) in its `.idx` note: the kept snapshot from which saves *before* this snapshot can be restored. `base` is either the snapshot it directly replaced (`c`), or `c`'s own `base`. (Before any compacted snapshot exists, **Save 1** is the initial full-copy snapshot.)

```mermaid
stateDiagram-v2
    Up: uploading
    Ready: ready
    Use: current (named by pointer)
    Hist: history base
    Gone: deleted
    [*] --> Up: write cleanup reminder first
    Up --> Ready: read back and verified
    Ready --> Use: pointer CAS succeeds
    Use --> Hist: replaced, and kept as a history base
    Use --> Gone: replaced, and not needed
    Hist --> Gone: older than window
    Up --> Gone: upload failed or owner lost actor
    Ready --> Gone: owner lost actor
```

No arrow leads back to *current*. Once replaced, a snapshot can never become the current snapshot again.

```text
make_snapshot():
    c = p.snapshot                                             # current snapshot (Save 1 initially)
    base = choose_base(p.history, c, now)
    write cleanup reminder for this actor's due day (if not already written today)
    upload snapshot body (.ltx) and note (.idx: previous=c, base=base)
    read both back and verify checksums + SQLite integrity     # entire upload+verify capped at 30 min
    mark ready: installed by next save, release, or immediately if at hard change limit

choose_base(h, c, now):                                        # where should history before the new snapshot start?
    if window(h, now) == 0 or c is Save 1:  return c
    if time(c) <= begins(h, now):           return c           # c is already at/before the cutoff
    b = base recorded in note(c)
    if changes since b meet the keep rule (Design §4.2):       # >= 2x size AND (>= 16 MiB or >= 1 day), or replay cap
        return c                                               # keep c as a history base
    return b                                                   # c's body can be deleted once replaced

after_snapshot_replaced(p, c, new_snapshot, base, cas_outcome):
    if cas_outcome is refused or no reply:                     # Rule 2: if unsure, delete nothing
        return
    t_check = time(p.latest) - max_clock_error                 # timestamp from BEFORE the CAS, never time.Now()
    if window(p.history, t_check) == 0:
        delete remembered files up to new_snapshot (including c and its note)
    else if base != c:
        delete snapshot body c (.ltx)                          # IMPORTANT: note(c) (.idx) STAYS
    # Owner only deletes keys it remembers in memory; cleanup catches anything missed (crash, full queue, errors).
```

### 3.4 Cleanup

```mermaid
stateDiagram-v2
    Wait: waiting
    Due: due
    Gone: deleted
    [*] --> Wait: owner about to upload snapshot
    Wait --> Due: due time reached
    Due --> Due: cleanup node lost its lease (another node tries)
    Due --> Gone: transient error (write next-day reminder first)
    Due --> Gone: files remain for later (write next reminder first)
    Due --> Gone: nothing left to clean
```

Below, **`has_history(p)`** means `p.history.keep > 0 or p.history.old > 0` (true even after `old_until` has passed, until a new claim clears `old`), and **`eff_window(h, t)`** is `max(window(h, t), cleaner_setting)`.

```text
clean(actor):                                                  # triggered when actor's reminder is due
    t = read_clock() - max_clock_error                         # 1. read clock FIRST...
    p = read pointer                                           # 2. ...then read pointer (opposite of claim)
    fenced = false
    if p.owner != nobody and p.owner is dead:
        clear p.owner via CAS (fences dead owner & racing claims)
        fenced = true

    files = list all data files of actor
    if files contain any collectable candidate:
        if p.owner == nobody and not fenced and has_history(p):
            write p via CAS unchanged                          # Rule 5: bump pointer version so racing claims fail
            fenced = true
        limit = first_needed(p, t)
        if limit is a compacted snapshot:
            download and verify snapshot body at limit (checksum + SQLite integrity)
            if verification fails: abort with error

        for each file f in files:
            if f is strictly before limit:
                delete f
            else if f is a snapshot body (.ltx) after limit, and the next snapshot's note names an older base that exists:
                delete f                                       # its .idx note STAYS
            else if f was never referenced by p, and (f.epoch < p.epoch or (f.epoch == p.epoch and p.owner == nobody)):
                delete f                                       # unused upload from an ended epoch
            else if f is another copy of p.snapshot (same save number, different key):
                delete f                                       # leftover from a failed upload

    if any non-current files remain (e.g., still inside window or pending upload):
        write next reminder
    delete this reminder

    on any error at any step:
        if this node lost its lease (may not write):
            stop and leave this reminder untouched for a healthy node
        write a reminder for tomorrow, then delete this one

first_needed(p, t):
    c = p.snapshot
    if eff_window(p.history, t) == 0 and not has_history(p):
        return c                                               # PITR off and no old promise on record
    s = newest snapshot in the .idx chain whose time <= begins(p.history, t)   # Go code conservatively ignores `from` here
    if no such s exists, or any .idx note along the walk is missing:
        return the very beginning (delete nothing by age)
    if s != c:
        return base recorded in note(snapshot immediately after s)
    if p.owner != nobody and snapshot body of base(c) exists:
        return base(c)                                         # Rule 4: live owner may be building on base(c)
    return c
```

*(Note: as documented in `spec/README.md`, `durable/retention.go` is slightly more conservative than `Files.tla`—it uses `cutoff = t − eff_window` without clamping to `from`, keeping some pre-`from` files slightly longer without weakening any guarantee.)*

### 3.5 Alarms

```mermaid
stateDiagram-v2
    Set: reminder written
    Saved: saved in pointer
    Timer: in-memory timer set
    Ring: ringing
    [*] --> Set: actor schedules alarm
    Set --> Saved: pointer CAS names reminder
    Saved --> Timer: due within ~5 min
    Timer --> Ring: due time reached
    Ring --> [*]: delivered; pointer no longer names it
    Ring --> Timer: delivery failed (retry in 5 s)
    Timer --> Saved: node died (surviving node scans shard)
```

```text
set_alarm(due_time):
    write alarm reminder containing current pointer version (transition ID)
    save pointer naming this reminder

when an alarm reminder is due:
    if I own the actor and my in-memory pointer names this reminder:
        ring
    else:
        p = read pointer
        if p names this reminder:                   ring
        else if p.version == version in reminder:   save may still be in flight: check again later
        else:                                       pointer moved on without this alarm: delete reminder
```

Two simultaneous rings are harmless because the actor checks its own SQLite metadata table to apply an alarm once. After a crash, an alarm handler may run again, so external side effects must be safe to repeat.

### 3.6 Opening and going back in time

```text
open_newest():
    load p.snapshot and apply all changes after it

restore_save(n):
    r = p.snapshot
    start = r
    while n < save_number(r):
        note = read .idx note of r
        start = note.base
        r = note.previous
    load snapshot body `start` and apply all changes after `start` up to save n
```

**Worked trace (`cart` on day 25, restoring day 18):**

In `cart` on day 25 (Design §4.2), snapshot 24 is current, snapshot 12 is kept, and snapshot bodies 16 and 20 were deleted—while `24.idx`, `20.idx`, and `16.idx` stayed.

1. Start with `r = snapshot 24`, `start = snapshot 24`. Since `18 < 24`, read `24.idx` (`base = 12, previous = 20`) → `start = 12`, `r = 20`.
2. Since `18 < 20`, read `20.idx` (`base = 12, previous = 16`) → `start = 12`, `r = 16`.
3. `18 < 16` is false → exit loop with `start = snapshot 12`.
4. Load `snapshot 12` and replay changes `13, 14, 15, 16, 17, 18`.

Walking `note.previous` one `.idx` at a time (without touching deleted `.ltx` bodies) lets `doctl export` locate the exact change boundary and verify every confirmation timestamp along the way.

## 4. Why it is safe

### 4.1 Six safety invariants

Here **"promised"** means a save is covered by some retention window that has not expired yet.

| # | Invariant | Scope / exceptions |
|---|---|---|
| **F1** | The current snapshot and all changes after it exist. | Unconditional (newest version & confirmed saves). |
| **F2** | For every promised save, its starting snapshot (`base`), the `.idx` notes leading to it, and all changes from there up to the save exist. | Unconditional under A1–A5. |
| **F3** | Every in-flight delete only names files that F1 and F2 will never need, now or later. | Unconditional under A1–A5. |
| **F4** | Every promised save is inside the active window (`>= from` and `> now − window(h, now)`). | Unconditional under A1–A5. |
| **F5** | Whenever `leader.json` names an alarm, its reminder exists. | Unconditional under A1–A5 (assuming no external deletion). |
| **F6** | While a snapshot is uploading or any file it replaced remains, a cleanup reminder exists. | Two space-only exceptions ([§4.5](#45-nothing-is-forgotten-f5-f6)); F1–F5 do not depend on F6. |

F1 guarantees no confirmed save is lost (a caller hears "saved" only after `leader.json` names the save). F2 guarantees point-in-time recovery.

The proof method is induction: every invariant holds for a new actor, and **every single step preserves them**. Therefore they hold across any interleaving of nodes and any crash at any moment (a crash simply stops future steps from running).

### 4.2 The window keeps its promises (F4)

- **Time passes:** a save made at time $s$ under window $k$ is promised until $s + k$, and until then `window` remains at least $k$.
- **Setting changes at time $T$** from `keep` to `new`. Consider any save still promised at $T$:
  - *Longer setting:* `window` does not shrink. `from` moves to at most $T - w$ (where $w$ was the active window just before $T$). By F4 at $T$, the save is already at or after $T - w$. Because it is still retained and `keep` is now longer, it automatically inherits the longer window.
  - *Shorter setting:* the save was promised by either `keep` (ending before $T + \text{keep}$, during which `old >= keep`) or an existing `old` (neither `old` nor `until` shrinks).
- **A new save** happens after the claim that set `keep`, so it is at or after `from` and covered by `keep`. *(Implementation detail: `durable/window.go` rounds `from_s` up to the next whole second, consuming up to 1 s. Because `confirmedBy` adds `+1 s` to the save's observation time and `export`/`cutoff` subtracts `−1 s`, the total 2 s margin covers both ceiling rounding and up to 1 s of clock skew.)* ∎

**Lemma F4b (`begins` never moves backward):** As time advances, $t - \text{window}$ never decreases. Raising the window clamps `from` to hold the old boundary; lowering it keeps the old window active via `old`/`until`. Provided the effective timestamps observed across successive pointer writes never go backward (guaranteed by A5 and Rule 5 below), **what was once past the cutoff stays past the cutoff**. ∎

### 4.3 The history base never moves backward

A new snapshot chooses either the current snapshot `c` or `base(c)` as its base—both are at least as new as `base(c)`. Therefore, across an actor's lifetime, `base` only moves forward. ∎

**Consequence:** any snapshot `c` deleted because its successor recorded an older base (`base != c`) is **nobody's base**. Earlier snapshots have bases at or before `c`'s base; later snapshots pick from the successor, its base, or something newer—never `c`. ∎

### 4.4 No delete hits a needed file (F1, F2, F3)

By A4, data file names are never reused, and no replaced snapshot becomes current again. It is therefore enough to show that each file is unneeded *when its delete is scheduled* and can never become needed *later*—regardless of when the delete request arrives.

**1. Owner (or cleanup) deletes an intermediate snapshot body `c` (PITR on).** The pointer CAS succeeded, so `c` is not current (F1). By [§4.3](#43-the-history-base-never-moves-backward), `c` is nobody's base (F2). Its `.idx` note and all changes stay. ∎

**2. Owner deletes everything before the new snapshot (window = 0).** Before deleting, the owner checks `window(p.history, time(p.latest) − max_clock_error) == 0`. Why subtract `max_clock_error` from `time(p.latest)`? Because `h.until` may have been written by an earlier owner whose clock was up to `max_clock_error` behind this owner's clock; subtracting `max_clock_error` ensures `until` has truly passed on every node's clock, so no save except the newest is promised (F4). Any subsequent owner reads the pointer *after* this write and computes `t = max(now, time(p.latest))`—strictly after `time(p.latest) − max_clock_error`—so if it turns PITR back on, `from` is set at or after `time(p.latest)` and `choose_base` starts from the current snapshot. F4b holds between the two owners. ∎

**3. Cleanup deletes everything before `limit = first_needed(p, t_clean)`.** Let `s` be the newest snapshot with `time(s) <= begins(p.history, t_clean)`. By F4, every promised save is after `s`, and by F4b this remains true:

- *`s` is not current:* any promised save after `s` restores via a snapshot note after `s`. The first such note has `base = limit`, and all later snapshots have bases at or after `limit` ([§4.3](#43-the-history-base-never-moves-backward)), so nothing before `limit` is needed.
- *`s` is current, and the actor has an owner:* the owner may upload a snapshot whose base is `s` or `base(s)`. Rule 4 keeps both.
- *`s` is current, and the actor is free:* who can upload the next snapshot? Not the previous owner (no longer named in `leader.json`, so its CAS fails by A1). Not a node that started claiming before cleanup (Rule 5 bumped `leader.json`, so its CAS fails by A1). Only a node **B** that reads `leader.json` *after* cleanup's CAS:

```text
Cleanup node:  reads now_clean  -->  reads pointer  -->  writes pointer (CAS)  -->  deletes before s
Node B:                                                     (must read pointer AFTER this CAS)
                                                            -->  reads pointer  -->  reads now_B
```

Because Node B reads `now_B` strictly *after* cleanup read `now_clean`, assumption A5 guarantees:

$$\text{now}_B > \text{now}_{\text{clean}} - \text{max\_clock\_error} = t_{\text{clean}}$$

Thus B's `begins` is never earlier than cleanup's (F4b), so B sees `time(s) <= begins` and chooses `s` itself—never `base(s)`. Nothing before `s` is needed. *(Our first hand proof missed the already-claiming node; TLA+ caught it.)* ∎

**4. Cleanup deletes unused uploads.** Cleanup deletes unreferenced uploads only when `f.epoch < p.epoch` (an earlier owner) or `f.epoch == p.epoch` and `p.owner == nobody` (the last owner released or was cleared). Any pointer write trying to reference those files uses a stale pointer version and fails by A1. ∎

**5. Cleanup deletes duplicate copies of the current snapshot.** A new snapshot must cover a strictly newer save than `p.snapshot` to replace it, so another upload with the same save number (from a failed attempt or lost owner) can never become current. ∎

**If a pointer reply is lost:** the owner deletes nothing, preserving F1–F3 trivially. ∎

### 4.5 Nothing is forgotten (F5, F6)

- **Alarms (F5):** The reminder is written before the pointer names it, storing the pre-save pointer version. Cleanup deletes an alarm reminder only if `leader.json` neither names it nor still has that pre-save version—meaning the save that wanted it can never land (A1). ∎
- **Cleanup (F6):** Before starting a snapshot upload, the owner writes a cleanup reminder for the target UTC midnight (at least 1 hour later). Because uploads time out after 30 minutes, the uploaded files are visible in `LIST` before the reminder runs. If files remain, the next reminder is written before deleting the current one. Because reminders target a time at least 1 hour ahead, an owner never depends on a reminder currently being processed. *(Deterministic per-day keys mean at most one reminder per actor per UTC day; duplicates are skipped.)* ∎
- **Two space-only exceptions to F6:** (1) A cancelled upload stalled in the network can still land hours later after its reminder already ran. (2) A change uploaded just before a node crash (before updating `leader.json`) never had a snapshot reminder. Both files stay until the actor's next snapshot and only cost space; F1–F5 do not depend on F6.

### 4.6 Each rule is needed

We removed each rule one at a time and verified that either TLA+ or `TestEveryFailure` finds a counterexample:

| Removed rule | Failure produced | Caught by |
|---|---|---|
| `old` and `until` | Shorter window deletes already-promised saves | Model & code |
| `until = now + old` (using `old − new` instead) | Saves deleted up to `new` days early | Code |
| Window in pointer (using local node setting) | One misconfigured node wipes history | Code |
| `from` | History starts from a snapshot with an in-flight delete | Model & code |
| `time(c) <= begins ⇒ return c` in `choose_base` | Same | Model & code |
| Rule 4 (keep `base(c)` while owned) | Owner and cleanup delete both starting snapshots | Model & code |
| Cleanup reads clock before pointer | Cleanup and new owner disagree on cutoff | Model |
| New owner reads pointer before clock | Same, racing an owner that just deleted old files | Model (+ unit test) |
| Rule 5 (cleanup writes pointer before delete) | Same, racing a node already mid-claim | Model (+ unit test) |
| Owner checks clock before pointer write | PITR-off owner deletes after new owner enables PITR | Model (+ unit test) |
| Rule 2 (delete nothing on lost reply) | Newest version lost | Model & code |
| Reminder before upload + 30-min upload cap | Uncleaned orphan file | Code |

"Model" = TLA+ specification (`spec/mistakes/`). "Code" = `TestEveryFailure`. Three of the four Model-only timing rules also have dedicated Go unit tests; only cleanup's clock-before-pointer order relies solely on the TLA+ spec.

## 5. What the computer has checked

We encoded sections 3.1–3.4 and 3.6 (without reminders) in **TLA+** (`spec/Files.tla`, `spec/WindowRule.tla`; see [`spec/README.md`](../../spec/README.md)):

| Tool | Scope | Result |
|---|---|---|
| **TLC** | Exhaustive interleavings of short stories: 2 nodes, 1 cleaner, 4 saves, 2 snapshots, 2 owner changes (or 1 node, 3 changes), arbitrary delayed/dropped deletes | 6.0M distinct states (+48M in `large`), 0 violations |
| **Apalache (window)** | Inductive proof of F4 & F4b for arbitrary times, settings, and change counts | Proved |
| **Apalache (files)** | Inductive proof of F1–F4 for arbitrary step counts, times, and settings (2 nodes, 1 cleaner, up to 3 saves / 2 snapshots / 2 owner changes; 4/3/3 in `large`) | Proved |
| **Planted mistakes** | 11 rules removed one by one (`spec/mistakes/*.cfg`) | **11 of 11** caught |
| **Go window tests** | `TestHistoryRule` (all sequences up to 3 changes) & `TestHistoryRuleInduction` (single steps from all valid states) | 4,190,165 comparisons + 287,058 steps, 0 errors |

TLA+ caught two real bugs in our finished code after all Go tests were green: missing Rule 5 (cleanup deleting before bumping `leader.json`) and checking the clock after the owner's pointer write. An earlier Go state-space explorer checked 57.8M states and missed both because it combined "read pointer, read clock, write pointer" into one atomic step—splitting them into separate steps in TLA+ was the crucial difference.

## 6. Why TLA+

Our primary hazard is **interleaving steps** across independent nodes sharing only object storage—exactly what TLA+ was built to model.

- **The model checker (TLC) needs no hand proofs** and prints the shortest counterexample trace whenever an invariant breaks.
- **Apalache** checks the same TLA+ files inductively for arbitrary step counts on small actor bounds.
- It is battle-tested for cloud storage protocols (for example, [at AWS](https://cacm.acm.org/practice/systems-correctness-practices-at-amazon-web-services)).

| Alternative | Strength | Why not chosen here |
|---|---|---|
| **Lean 4** | Machine-checked proofs of anything | Requires writing and maintaining manual proofs on every design change |
| Lean 4 + [Veil](https://lean-lang.org/use-cases/veil/) | Combines testing and proofs | Younger ecosystem; needs expert intervention when automation stalls |
| **P** | Message-passing protocols | Our nodes do not talk to each other; they coordinate only via a bucket |
| **Dafny** / verified code | Proves the implementation itself | Requires rewriting the runtime ([IronFleet](https://www.andrew.cmu.edu/user/bparno/papers/ironfleet.pdf) took ~3.7 person-years) |
| **Quint / FizzBee** | TLA+-like, friendlier syntax | Smaller community and fewer examples |
| Custom Go model | No new language | Missed two real bugs by conflating steps (§5) |

**Trade-off:** TLA+ is a second description of the rules that can drift from the Go code. `spec/README.md` maintains a step-to-function mapping table, and our rule is: **update the TLA+ spec first, then the code**.

## 7. What this does not prove

- **Real bucket compliance with A1–A3.** Only live S3, R2, and Azure tests (layer 5) can verify that.
- **Owner-to-owner clock skew in TLA+.** `Files.tla` gives owners a shared clock (only the cleaner may lag); bounded owner clock skew under A5 is argued by hand in §4.4, not checked by TLC.
- **Code-to-spec equivalence.** Supported by `TestEveryFailure`, not formally proved.
- **Reminder invariants F5–F6.** Reminders are omitted from TLA+, proved by hand in §4.5, and checked by `TestEveryFailure`.
- **Actor delete/recreate and multi-change `.seg` files.** Covered by Go tests, omitted from TLA+.
- **Liveness / timeliness.** We prove safety (no bad delete), not when cleanup or alarms finish; tests measure timing.
- **Clock skew exceeding 1 second.** A cleaning node faster than A5 allows can delete history early, as before (F1 does not depend on clocks, so the newest version stays safe).

## 8. Run it yourself

```sh
# TLA+ specification, 11 planted mistakes, and inductive proofs (~10 min, requires Docker)
./scripts/spec.sh

# Larger TLC state space and larger Apalache proof (~1.5 h)
./scripts/spec.sh large

# Clean stories + exhaustive Go window-rule checks
CGO_ENABLED=1 go test ./durable -run 'TestEveryFailure|TestHistoryRule'

# One of 16 slices of all fault-injection stories
EVERY_FAILURE=0/16 CGO_ENABLED=1 go test ./durable -run TestEveryFailure -timeout 2h
```

On GitHub, trigger the **Spec** workflow manually from Actions.

**Code map:** `keep`, `from`, `old`, `until` are `keep_s`, `from_s`, `old_keep_s`, `old_until_s` inside `history` in `leader.json` (in seconds). `r2ClockError` is 1 second.

| Section | Files in `durable/` |
|---|---|
| 3.1 | `publisher.go`, `journal_publish.go` |
| 3.2 | `window.go` |
| 3.3 | `compact.go`, `sparse.go`, `replaced.go` |
| 3.4 | `retention.go`, `cleanup.go` |
| 3.5 | `alarm.go`, `alarm_timers.go`, `scanner.go` |
| 3.6 | `restore.go`, `export.go` |
