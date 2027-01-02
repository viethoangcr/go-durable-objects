# RFC: Choose how much history to keep, and keep none by default

> **Status:** Built, in pull requests [212](https://github.com/viethoangcr/go-durable-objects/pull/212) to [219](https://github.com/viethoangcr/go-durable-objects/pull/219) · 2027-01-01
>
> "Before" means the code before these pull requests.
>
> **Algorithms and proof:** [`pitr-window-algorithms.md`](pitr-window-algorithms.md)

## 1. In short

`godo` is a Go runtime that runs many small stateful programs, called **actors**. Each actor has its own SQLite database, which `godo` stores as files in an object-storage bucket (Amazon S3, Cloudflare R2, or Azure Blob). Before these changes, `godo` also kept every older version of every actor for 7 days so an operator could recover past state. Restoring an actor's database to an earlier point is called **point-in-time recovery**, or **PITR**. Everyone paid the storage and request cost for it, even though most workloads do not use it.

Four things are new (bundled together because cleaning up history and checking alarms shared the same "scan every actor" scaling bottleneck, and parallel file reads pair with keeping fewer snapshots):

1. **A setting (`PITR_WINDOW_DAYS`).** Choose how many days of history to keep (`0` to `30`). The default is **`0`**: keep only the newest version. Each actor records its own retention window in its pointer file, so lowering the setting never deletes saves that an earlier setting already promised to keep.
2. **Cheaper history.** With PITR on, keep every small change in the window, but only a few of the large full-database snapshots.
3. **Faster start.** When an actor moves to another node, read its files in parallel instead of one after another.
4. **Work only when something is due.** Both history cleanup and alarms now use time-sorted reminders. Before, one node scanned **every actor ever created**, once a day.

What this brings, measured with a simulated bucket:

- With PITR off, a 4.9 MiB actor that saves once a second needs **3.3 MiB after a day instead of 8.8 GiB**.
- With PITR on, 7 days of history typically needs about **half** the space (22% to 100% of before; best case saved 78%, a tiny actor nothing).
- Starting an actor on another node is typically **2.7 times faster** on S3 (1.6 to 3.5 times).
- An idle actor costs **no requests at all**, only its storage. With 300 million actors where 10,000 make a snapshot in a day, one daily cleanup pass cost about **$110** on R2 before. With reminders, it costs about **$0.10 a day** with PITR off (or **$0.15 to $0.30** with PITR on).
- Alarms of open actors ring **on time**, instead of typically 2.2 s late (closed actors add only the time to open them), with **60 times fewer** bucket `LIST` requests.

The central question is whether we can delete files and **never lose data**. [Section 5](#5-how-we-make-sure-no-data-is-lost) answers it. Those checks found real bugs in our own design, which are now fixed, though they have **not yet run on a real cloud bucket**. A [second document](pitr-window-algorithms.md) gives the state diagrams, pseudocode, hand proof, and TLA+ model check.

**Upgrading (pre-v0.1):** stop all nodes before starting the new version. Existing actors keep their newest version, but pre-upgrade history cannot be restored ([section 8](#8-upgrading)).

**Quick reference for operators**

| Task | How |
|---|---|
| Set the window | Server env `PITR_WINDOW_DAYS=0..30` (default `0`), or Go `durable.RetentionConfig{PITRDays: 0..30}`. Read once when a node starts. |
| Restore an earlier state | Run `doctl export` (writes a standalone SQLite file without touching the live actor). |
| Lower or turn off the window | Safe to roll out: saves already made keep their previous promise; new saves use the shorter window. |
| Bucket lifecycle rules | Never put expiry rules on `meta/alarms/` or `meta/cleanup/` (or on actor data). |

**Key design decisions**

| Decision | Our choice |
|---|---|
| Default window | `0` days (newest version only) |
| Window shrinks from 7 to 3 days. When does 3 days take full effect? | After 7 days (starting day 28), so every existing promise is kept. After 4 days is a one-line alternative ([section 4.5](#45-the-setting)). |
| How do we check concurrency orderings, not just code? | A TLA+ specification in `spec/` ([second document, section 6](pitr-window-algorithms.md#6-why-tla)) |
| When is a release safe enough? | When it passes the gates in [section 5.7](#57-what-a-release-must-pass) |

## 2. Words used here

| Word | Meaning |
|---|---|
| **Actor** | A small program with its own SQLite database, such as one shopping cart. |
| **Node** | A server running `godo`. If it dies, another node takes over its actors. |
| **Owner** | The single node currently allowed to save writes for an actor. |
| **Lease** | A node's periodic sign of life in the bucket. When it expires, other nodes treat that node as dead. |
| **Bucket** | The object-storage service (S3, R2, Azure Blob). Only the bucket must survive crashes; node memory and disk are throwaway caches. |
| **Save** | One committed write to an actor (called a *commit* or *batch* in the code). |
| **Change** | The small delta produced by one save. |
| **Snapshot** | A full copy of the actor's database at one save. Much larger than a change. |
| **Current snapshot** | The snapshot named by the pointer, used to open the newest version. |
| **Snapshot note** | A tiny companion file (`.idx`) next to each snapshot. It records both the **previous snapshot** and the **history base**. Notes stay even if a snapshot body is deleted. |
| **History base** *(base)* | The kept snapshot from which saves before a later snapshot can be restored. |
| **Pointer** | The small file `leader.json`. It names the owner, the **epoch** (ownership counter), the current snapshot, the newest save, and the actor's retention window. |
| **Window** | How many days back an operator can restore saves. |
| **Promised** | A save covered by a retention window that has not expired yet. |
| **Alarm** | A scheduled wake-up time requested by an actor. |
| **Reminder** | A tiny file in the bucket meaning "look at this actor at this time". Its name starts with the timestamp, so bucket listings return due reminders first. |
| **Reminder shard** | One of 16 time-sorted prefixes in the bucket (`meta/alarms/` or `meta/cleanup/`). Each shard is assigned to one node. |
| **Cleanup node** | The node assigned to an actor's cleanup shard. It can be a **different node** from the actor's owner. |

**Owned vs. free actors.** An actor is *owned* (open) while a node holds it in memory to serve requests, and *free* (closed) after the owner releases it (normally after an hour of idle time). To open a free actor, a node **claims** it by writing its name into the pointer. To recover from a crashed owner whose lease has expired, another node **takes over** by writing its own name into the pointer.

Every pointer update uses a **compare-and-swap** (conditional write): the bucket accepts the new pointer only if nobody changed it since the node read it. Each claim or takeover also adds 1 to the pointer's **epoch** number, and every file an owner uploads includes that epoch in its name. If a crashed owner wakes up late, its pointer writes fail and every node can tell which files belonged to an earlier epoch.

To open an actor's newest version, a node reads the pointer, loads the current snapshot, and applies the changes made after it.

## 3. How `godo` stores an actor — and what worked differently before

### 3.1 The running example

We use one actor throughout this document: a shopping cart called `cart`. To keep the arithmetic easy:

- It is saved **once a day**, so save 6 happens on day 6.
- **Save 1** is a special case: it holds the entire initial database and acts as the starting snapshot until snapshot 4 exists.
- A new **snapshot** is made after every **4 saves**: at saves 4, 8, 12, and so on.
- Each **change** is **2 MiB** and each **snapshot** is **10 MiB**.

Real actors differ in a few small ways (details in [Appendix A](#appendix-a-details-for-implementers)), without changing the logic:

- Real actors save much more often, and snapshots trigger on file count or total change size rather than every 4 saves.
- Small changes are stored inline inside `leader.json` first and then bundled into segment files (`.seg`).
- Helper files (`.idx` notes and `.ack` timestamp files) are omitted from the simple file counts below.
- In our `cart` example, the owner keeps `cart` open continuously; normally an idle actor is released after an hour, which installs any ready snapshot immediately.

### 3.2 Saving *(unchanged)*

This core write path is the same before and after our changes:

| Day | What the owner does | Current snapshot in pointer |
|---|---|---|
| 1 | Save 1 (contains the entire initial database) | Save 1 |
| 2, 3 | Saves 2 and 3: upload the change, then update the pointer | Save 1 |
| 4 | Save 4. Afterwards, upload **snapshot 4** in the background. | Save 1 |
| 5 | Save 5. The same pointer update makes **snapshot 4** current. | Snapshot 4 |
| 8 | Save 8. Afterwards, upload **snapshot 8**. | Snapshot 4 |
| 9 | Save 9. The same pointer update makes **snapshot 8** current. | Snapshot 8 |
| 10 | Save 10 | Snapshot 8 |

Notice why snapshot 4 waits until day 5 to become current: piggybacking it onto the next save's pointer update saves an extra bucket `PUT`. (If the actor goes idle and is released, or hits a hard limit of changes, the owner writes the pointer immediately.)

Two rules protect every save:

- **A save counts only when the pointer update succeeds.** The caller receives "saved" after that, never before.
- **Only one node can win.** Compare-and-swap guarantees that once another node takes over, the old owner can no longer update the pointer.

### 3.3 What was in the bucket on day 10 *(before)*

```mermaid
flowchart LR
    subgraph H [Kept only for history: 9 files]
        C1[save 1 + changes 2 to 4] --- S4[snapshot 4] --- C2[changes 5 to 8]
    end
    subgraph N [The newest version: 4 files]
        P[pointer] --> S8[snapshot 8] --- C3[changes 9 and 10]
    end
    H ~~~ N
```

To open the newest version, a node needs only 4 files: the pointer, snapshot 8, and changes 9 and 10. The other 9 files exist only for history.

### 3.4 Going back in time *(before)*

An operator wants `cart` as it was on **day 6**, and runs the offline CLI tool `doctl export`. It writes a standalone SQLite database file to disk without touching the live actor (to roll back a live actor, the operator restores from that exported file).

1. The pointer names snapshot 8, which is newer than day 6.
2. The note (`.idx`) next to snapshot 8 names the snapshot before it: snapshot 4.
3. `doctl export` loads snapshot 4 and applies changes 5 and 6.

### 3.5 Daily cleanup *(before)*

Once a day, one node deleted files older than 7 days. On **day 12**, you could go back to day 5 at most. Snapshot 4 was the newest snapshot at or before day 5, so cleanup kept snapshot 4 and everything after it, and deleted save 1 and changes 2 to 4.

To find what was old, that single node read the pointer of **every actor ever created**, including actors untouched for years.

### 3.6 Alarms *(before)*

`cart` can ask to be woken on day 14 at 9:00. The owner first writes an alarm reminder to the bucket, then saves the alarm in the pointer. The reminders live in 16 shards, each owned by one node. That node read the front of its shard **every 5 seconds** and woke due actors.

There was also a daily repair pass: at startup and once a day, one node read **every** actor that could have alarms and rewrote any missing reminders. Alarms are off by default (`ALARMS_ENABLED=0`), in which case no node reads alarm shards.

### 3.7 What was wrong with it

| Problem | Measured (simulated bucket) or calculated |
|---|---|
| Everyone paid for 7-day history, even if unused | A 4.5 MiB actor saving every 30 s filled 728 MiB after 8 days |
| Most of that space was full copies | About 440 of the 728 MiB were snapshots |
| Moving an actor to another node was slow | 0.45 s on S3 and 2.4 s on R2 for a 4.6 MiB actor (files read one by one) |
| Extra writes only for history | Up to half of all writes (a small `.ack` timestamp file after idle saves) |
| The 7-day window was fixed | Hard-coded in `godo` |
| Daily cleanup read every actor ever created | For 300 million actors: ~$110 per pass on R2, taking 295 days sequentially (never finishing in a day) |
| Idle alarm polling wasted `LIST` requests | 276,480 `LIST` requests/day (~$37/month on R2), even with zero alarms due |

## 4. The new design

### 4.1 PITR off: keep only the newest version

This is the default (`PITR_WINDOW_DAYS=0`). The owner deletes old files in the background as soon as a new snapshot becomes current.

On **day 9**, save 9's pointer update makes snapshot 8 current. Nobody needs snapshot 4 or changes 5 to 8 any more, so the owner deletes those 5 files right away. (Save 1 and changes 2 to 4 were deleted on day 5 in the same way.)

```mermaid
flowchart LR
    subgraph D [Deleted by the owner]
        C1[save 1 + changes 2 to 4] --- S4[snapshot 4] --- C2[changes 5 to 8]
    end
    subgraph N [All that is left on day 10: 4 files]
        P[pointer] --> S8[snapshot 8] --- C3[changes 9 and 10]
    end
    D ~~~ N
```

**How the owner knows what to delete.** It uploaded those files itself, or read them when opening the actor. It tracks their names in a short in-memory list, so deleting them costs no `LIST` request.

**What we give up.** Before, if snapshot 8 were silently corrupted in the bucket later, someone could rebuild the database by hand from snapshot 4 and changes 5 to 8. With PITR off, that older copy is gone. That is why the owner **downloads and verifies every new snapshot** before making it current. It always did this, and it now matters more.

**If the owner crashes before deleting,** those old files wait for the actor's cleanup reminder—typically up to a day, or up to two days if a snapshot was uploaded but never made current ([section 4.4](#44-reminders-work-only-when-something-is-due)).

### 4.2 PITR on: all changes, few snapshots

Changes are small and snapshots are large. With all the changes and *one* older snapshot, you can rebuild any later save. So with PITR on, we keep **every change** in the window, but only **a few snapshots**.

Snapshots are still created every 4 saves so opening the actor stays fast. The difference is what happens when a newer snapshot replaces an older one: most replaced snapshot bodies (`.ltx`) are deleted, while their tiny **notes (`.idx`) stay**.

Here is how the stored files link together:

- `pointer` → `current snapshot` → changes after it
- each snapshot's `note` (`.idx`) → `previous snapshot` **and** `history base` (the kept snapshot that restores saves before it)

```mermaid
flowchart LR
    S1[save 1<br/>full copy] --- C1[changes 2 to 12] --- S12[snapshot 12<br/>kept] --- C2[changes 13 to 24] --- S24[snapshot 24<br/>current] --- C3[change 25]
    X[snapshots 4, 8, 16, 20<br/>bodies deleted; notes stay]
```

This is `cart` on day 25 with a 30-day window. To restore **day 18**, `doctl export` walks the `.idx` notes backward (`24 → 20 → 16`, skipping the deleted snapshot bodies), reads the history base (`snapshot 12`) from snapshot 20's note, loads snapshot 12, and applies changes 13 to 18. Before, it started from snapshot 16 and applied 2 changes. Going back in time is slower now, which is a trade we accept because restores are rare.

**Which snapshots are kept?** The owner keeps a snapshot as a history base when both are true:

- since the previous history base, the changes add up to at least **2 times** the snapshot's size;
- those changes are at least **16 MiB**, or at least **1 day** has passed.

In our `cart` example: changes 2 to 8 total 14 MiB, less than twice a snapshot (20 MiB), so snapshot 8 is not kept. Changes 2 to 12 total 22 MiB (≥ 20 MiB, ≥ 16 MiB, and ≥ 1 day), so **snapshot 12 is kept**. An actor with few changes keeps few snapshots. The owner also keeps a snapshot before accumulated changes exceed the replay cap ([Appendix A](#appendix-a-details-for-implementers)). Testing other thresholds barely changed total space ([Appendix B](#appendix-b-more-measurements)), so these constants do not need a setting.

### 4.3 Faster start on another node

On day 11, the owner dies and another node takes over `cart`. It needs the pointer, snapshot 8, and changes 9, 10, and 11.

- **Before:** every file name contains a random 128-bit ID (so names are never reused), meaning a node cannot guess them. Each change file only named the one before it, so the node had to read 11 to learn 10's name, and 10 to learn 9's name.
- **Now:** sealed change segments (`.seg`, which bundle small changes) list all earlier segments since the current snapshot. The node starts reading snapshot 8 and the newest segment *while* claiming the pointer, then fetches all earlier segments in parallel.

At the end, it reads the pointer one more time to verify that no other node took over while it was rebuilding the database.

```mermaid
flowchart LR
    subgraph T [Before: seven waits]
        A1[pointer] --> A2[take over] --> A3[change 11] --> A4[change 10] --> A5[change 9] --> A6[snapshot 8] --> A7[pointer again]
    end
    subgraph W [Now: four waits]
        B1[pointer] --> B2[take over, and read<br/>snapshot 8 and change 11] --> B3[changes 9 and 10<br/>together] --> B4[pointer again]
    end
```

After a crash, there are up to two short reads before takeover (both before and now): the last save's `.ack` confirmation timestamp (if present) and the dead owner's lease. If the takeover fails, the node discards what it prefetched. This works with PITR on and off.

### 4.4 Reminders: work only when something is due

Over time, an application creates hundreds of millions of actors, while only a small fraction are active in any week. No background job may scan all actors. Instead, **whoever creates future work writes a reminder first**. Alarms already used reminders; now history cleanup uses them too.

Importantly, **the node that owns an actor and the cleanup node assigned to its reminder shard can be different nodes**, working concurrently on the same bucket.

```mermaid
flowchart LR
    O[owner of cart] -->|before uploading snapshot 8| L["cleanup shard 5 of 16, sorted by time<br/>day 9: clean cart<br/>day 12: clean order-7<br/>day 40: clean user-3"]
    L -->|reads only what is due| N[cleanup node for shard 5] --> C[cleans cart,<br/>and nothing else]
```

There are 16 reminder shards for alarms and 16 for cleanup, each assigned to one node. If that node dies, another node inherits its shards. Because keys start with the due timestamp, a node reads only the front of its shard and stops at the first reminder that is not due yet. Work scales with active actors, not total actors ever created.

**Cleanup walkthrough (`cart`, PITR off):**

1. **Day 8.** Before uploading snapshot 8, the owner writes a reminder: "clean `cart` on day 9".
2. **Day 9, early.** The reminder is due. Snapshot 8 is not current yet, so cleanup writes a reminder for day 10 and deletes the day 9 one.
3. **Day 9, later.** Save 9 makes snapshot 8 current. The owner deletes snapshot 4 and changes 5 to 8 ([section 4.1](#41-pitr-off-keep-only-the-newest-version)).
4. **Day 10.** Only the newest version remains, so the cleanup node deletes the reminder. (Had the owner crashed on day 9 before deleting, cleanup would delete those files now.)

If nobody touches `cart` again, **no node ever inspects it again**. With a 7-day window, the steps are identical, except the reminder is due 7 to 8 days after the upload (once the old files leave the window), and the final reminder goes away once the owner has released the actor and all old saves have aged out ([section 4.6](#46-five-rules-for-deleting), rule 4).

Three rules make reminders reliable:

- **Write the reminder first, then upload the files.** Every snapshot upload gets a reminder due at least **1 hour** later, and every upload must finish within **30 minutes**—so when the reminder runs, the files are already visible. (See [section 9](#9-what-is-still-open) for the two rare crash/network exceptions that can leave a stray file until the next snapshot.)
- **Delete a reminder only when nothing is left to clean.** Otherwise, write the next reminder before deleting the current one. If cleanup hits an error, it reschedules for the next day—unless the cleanup node has lost its lease, in which case it leaves the reminder untouched for a healthy node.
- **Remove a dead owner first.** If the actor's owner is dead, the cleanup node clears the owner from the pointer before deleting anything, fencing any delayed writes from the dead node.

**Alarms:**

- When an actor saves an alarm due within the next ~5 minutes (5 min 30 s), the owner sets an in-memory timer so it rings on time.
- Each alarm shard owner reads the front of its shard **every 5 minutes** instead of every 5 seconds, setting timers for alarms scheduled earlier.
- When a node stops or dies, surviving nodes immediately read its shards, so crash delay stays at lease-expiry detection time (usually 20 to 30 seconds, as before).
- If two nodes fire timers for the same alarm, the actor checks its own SQLite state and applies the alarm once. (External side effects after a crash may still retry and must be idempotent.)

**The daily alarm repair pass is gone.** Because a node always writes the alarm reminder *before* saving the pointer, no crash in `godo` loses one ([section 5.4](#54-results)). The daily scan only recovered from external deletions such as a misconfigured bucket expiry rule—so never put lifecycle expiry rules on `meta/alarms/` or `meta/cleanup/`.

| | Before | Now |
|---|---|---|
| Actors read for cleanup each day | All ever created | Only those with a due reminder |
| Daily R2 cleanup cost (300M total, 10,000 active/day) | ~$110 per pass | ~$0.10 (PITR off), ~$0.15–$0.30 (PITR on) |
| Alarm `LIST` requests on a quiet day | 276,480 | 4,608 |
| Alarm delay (typical / worst) | 2.2 s / 5 s | On time for open actors (closed adds open time; >100k queued timers fall back to 5-min scan) |
| Actors read by daily alarm check | All in alarm namespaces | None |
| Alarm settings | On/off, shard count, repair interval | On/off (`ALARMS_ENABLED`) |

### 4.5 The setting

| `PITR_WINDOW_DAYS` (or `RetentionConfig.PITRDays`) | Behavior |
|---|---|
| `0` (default) | Newest version only. No point-in-time recovery. |
| `1` to `30` | Restore any save from the last 1 to 30 days. |

Each node reads its setting **once at startup**. When a node claims or takes over an actor, it writes its setting into `leader.json` as part of that existing compare-and-swap (zero extra requests). If the new setting differs from the actor's previous setting, one rule governs the transition:

> **Changing the setting never shortens the retention already promised to a save. Raising the window extends any saves still in history.**

For example, suppose `cart`'s window changes on **day 20** (right after save 20):

| Change on day 20 | What happens | When the new window takes full effect |
|---|---|---|
| **7 → 10 days** | Nothing more is deleted until 10 full days accumulate. | Day 23 (after 3 days) |
| **7 → 3 days** | New saves get 3 days. Older saves keep their 7 days—save 20 stays through day 27. | After day 27 (starting day 28, 7 days later) |
| **0 → 7 days** | History starts now. Older saves are already gone. | Day 27 |
| **7 → 0 days** | Same as 7 → 3: save 20 stays through day 27; then only the newest version stays. | After day 27 (starting day 28) |

**Why wait 7 days instead of 4?** A naive rule for 7 → 3 days would notice that after `7 − 3 = 4` days (on day 24), `day 24 − 3 = day 21` has already passed day 20—and switch to 3 days early. That would delete saves 18 to 20 even though they were promised through days 25 to 27. Waiting 7 days keeps every promise at the cost of holding 3 extra days of space during a shrink.

Consequences of storing the window in each actor's pointer:

- **One misconfigured node cannot wipe history.** A node accidentally started with `PITR_WINDOW_DAYS=0` only gives *its own new saves* a 0-day window; earlier saves keep their existing promise.
- **The cleanup node is defensive.** It uses whichever window is longer: the actor's recorded window or the cleanup node's own setting, so raising the fleet setting protects history immediately.
- **Idle actors keep their window** until claimed again.
- **Accidentally turning PITR off is reversible** until the old saves expire: simply raise the setting again.

The exact four-number state machine and proof are in the [second document, section 3.2](pitr-window-algorithms.md#32-the-retention-window-of-one-actor).

### 4.6 Five rules for deleting

Object storage has no undo, so every deletion follows five rules:

| Rule | Why |
|---|---|
| **1. Replace first, delete later.** Delete old files only after the pointer update that replaced them succeeds. | A crash in between leaves extra files, never missing ones. |
| **2. If unsure, delete nothing.** If the reply to a pointer update is lost (timeout/network error), delete nothing. | The old snapshot may still be current. |
| **3. Never reuse a file name,** and never make a replaced snapshot current again. Of an actor's files, only `leader.json` is rewritten. | A delete request delayed by an hour can only hit a file nobody needs. |
| **4. With PITR on, while an actor has an owner, cleanup keeps one more base.** Cleanup keeps the **history base** named in the current snapshot's note (and all changes after it), even if older than the window. | The live owner may be uploading a new snapshot that builds on that base. Once the actor is free, nobody can. |
| **5. Without an owner, cleanup writes the pointer first.** Before deleting expired history of a free actor, cleanup writes `leader.json` once (unchanged, just to bump its compare-and-swap version). | A node mid-claim may have read an earlier clock and still expect that history. Bumping the version forces its claim to fail and retry with a fresh read. |

Rules 4 and 5 are new; they close the concurrency bugs described in [section 5.5](#55-mistakes-these-checks-caught).

## 5. How we make sure no data is lost

### 5.1 Guarantees, evidence, and exceptions

We verify seven system **guarantees** (distinct from a save's retention *promise*):

| # | Guarantee | Checked by | Known exceptions |
|---|---|---|---|
| **1** | A confirmed save is never lost. | Fact F1, TLA+, `TestEveryFailure` | None in simulated tests; real cloud buckets not soaked yet (layer 5). |
| **2** | The newest version can always be opened. | Fact F1, TLA+, `TestEveryFailure` | Same as #1, plus silent post-upload bucket corruption ([§5.8](#58-what-these-checks-cannot-promise)). |
| **3** | Every promised save can be restored bit-for-bit. | Facts F2–F4, TLA+, `TestEveryFailure`, `TestHistoryRule` | A cleaning node whose clock is fast by more than 1 s can delete history early, as before. |
| **4** | Restoring returns exact data or an error—never wrong data. | `TestDamagedObjects` + checksums/hashes | None observed (0 wrong-data cases across 39,382 restore attempts). |
| **5** | A retried request with the same key applies once. | `TestEveryFailure` + idempotency tests | None observed. |
| **6** | Every saved alarm has its reminder. | Fact F5 (hand proof), `TestEveryFailure`, `TestDistributedSimulation` | External deletion (e.g., wrong bucket lifecycle rule on `meta/alarms/`). |
| **7** | Every file replaced by a snapshot has a cleanup reminder. | Fact F6 (hand proof), `TestEveryFailure` | Two space-only leaks until the next snapshot: an upload arriving >1 h late after its reminder ran, or a change uploaded just before a crash with no pointer write. |

On the **final code**, across all runs of `TestEveryFailure`, **0 confirmed saves and 0 alarms were lost**. (The first full run *before* fixes caught two failure-handling bugs described in [§5.5](#55-mistakes-these-checks-caught).) All runs so far used a **simulated** bucket; nothing has run on a real cloud bucket yet. See [§5.8](#58-what-these-checks-cannot-promise) for full limits.

### 5.2 The main idea: check the bucket after every step

Because node memory and disk are throwaway, a crash at any moment leaves **only the bucket as it existed at that exact step**.

We therefore do not have to guess which crashes are dangerous: if the bucket satisfies every guarantee after **every single request** in a story, a crash at **any** moment in that story is safe.

```mermaid
flowchart LR
    A[store change 9] --> OK1{good?} --> B[update pointer] --> OK2{good?} --> C[delete snapshot 4] --> OK3{good?} --> D[delete change 5]
```

A **story** is a deterministic sequence of 36 saves during which the actor is evicted, moved across nodes, cleaned up, and (in some stories) has its window changed or is deleted and recreated. After every bucket mutation, the test pauses and restores the newest version. After every delete or new current snapshot, it also restores **every promised save in the window** and compares the full SQLite database checksum against what was originally saved. Ambiguous requests are retried to confirm once-only application, and every step checks for missing alarm or cleanup reminders. At the end, the actor goes idle and cleanup runs until only the newest version remains—zero replaced files and zero reminders.

The test replays each story repeatedly, injecting **one failure at a different step each time** until every failure type in [section 5.4](#54-results) hits every eligible step. The real Go code runs against an in-memory bucket and virtual clock, so simulated days pass in milliseconds.

### 5.3 Five layers of checks

No single method catches everything, so we combine five layers with complementary blind spots:

| Layer | Question it answers | Artifact / status |
|---|---|---|
| **1. TLA+ specification & proof** | Is the *algorithm* sound in every interleaving? | `spec/` (TLC + Apalache) |
| **2. Every failure at every step** | Does the *code* stay safe under every single fault? | `TestEveryFailure` |
| **3. Damaged files** | Can corruption ever return wrong data silently? | `TestDamagedObjects` |
| **4. Planted bugs** | Would our tests and model actually catch regressions? | 23 code bugs + 11 TLA+ mutations ([§5.6](#56-do-the-tests-notice-mistakes)) |
| **5. Real cloud services** | Do S3, R2, and Azure match our storage assumptions? | **Not done yet** |

**About layer 1.** Two owners, background deletes, and a cleanup node all act concurrently. Code tests explore only a handful of interleavings. Writing the rules in TLA+ lets TLC explore **every** interleaving of short stories (arbitrary snapshot timing, takeovers, window toggles, and delayed or dropped deletes), and lets Apalache check unbounded step counts. See the [second document](pitr-window-algorithms.md).

### 5.4 Results

| Check | Story runs | Bucket states checked | Confirmed saves or alarms lost |
|---|---:|---:|---:|
| Final code: 1 failure at every step, 10 actor/setting stories | 30,389 | 11,038,139 | **0** |
| Earlier prototype (not in repo): same + 2 failures/story, slow uploads, wrong cleanup clock¹ | 70,274 | 19,174,314 | **0** |

¹ In the wrong-clock prototype runs (1 day slow to 60 days fast), 0 confirmed saves or alarms were lost; a fast cleaning clock can still delete *history* early, as before.

In 708 additional prototype stories where 1 in 5 writes received no reply, 0 saves or alarms were lost. The first complete run on the final code was *not* clean—it caught the two failure-handling bugs in [§5.5](#55-mistakes-these-checks-caught). The table above reflects the run after fixing them.

- **Window rule (`TestHistoryRule` / `TestHistoryRuleInduction`):** Compared the 4-number rule against an explicit per-save promise list across every sequence of up to 3 setting changes: **4,190,165 comparisons** and **287,058 induction steps**, 0 early expirations (after multiple changes, some saves stay slightly longer than promised).
- **Damaged files:** In the prototype, we corrupted, truncated, or removed every stored object in 2,716 ways and restored multiple points: **31,107** exact restores, **8,275** clean errors, **0** wrong-data returns. `TestDamagedObjects` repeats a subset on the production code.

**Failures injected in `TestEveryFailure`**

| Failure | How it was played |
|---|---|
| Node crash | Before and after every bucket write or delete |
| Storage error | Every read, write, delete, and file listing for the actor and its reminders |
| Lost request or reply | Every mutating request |
| Delayed request | Delivered immediately, 5 saves later, and 15 saves later (usually after another node took over) |
| Brief storage outage | 9 s outage from every step (owner keeps its lease) |
| Pointer-only block | 40 s refusal of `leader.json` writes (node keeps its lease, cannot save until unblocked) |
| All deletes refused | From every step until the end of the story |
| Corrupted upload | Bucket acknowledges a damaged snapshot, `.idx` note, or `.seg` segment |
| Slow snapshot upload | Saves, node moves, and cleanups happen while the upload is in flight |
| Wrong cleanup clock | Prototype only: 1 day slow to 60 days fast (newest version stays safe; history can expire early) |
| Window changes | Toggled on/off or resized at every node move, combined with every failure above |
| Actor delete & recreate | One story deletes and recreates the actor, combined with every failure above |

**Not covered by `TestEveryFailure`:** out-of-memory kills, wrong clocks on owners, failing reminder shard listings, restoring by timestamp (`.ack` files)—other tests cover timestamp restore and `.ack` handling.

### 5.5 Mistakes these checks caught

Our very first design passed **500 long runs with random failures** and was still broken. Consider `cart` with a **4-day window** on **day 20**:

```mermaid
flowchart TB
    A["Day 20 (just before cutoff), owner: starts uploading snapshot 20.<br/>Snapshot 16 is still inside the window, so snapshot 20's note sets history base = snapshot 12."]
    A --> B["Day 20 (moments later, past cutoff), cleanup: snapshot 16 is now old enough.<br/>It deletes everything before snapshot 16, including snapshot 12."]
    B --> C["Day 21, owner: makes snapshot 20 current and deletes snapshot 16,<br/>relying on snapshot 20's note that snapshot 12 is the history base."]
    C --> D["Snapshots 12 and 16 are both gone:<br/>days 17, 18, and 19 cannot be restored."]
```

Each node followed its own rule: the owner chose `base = snapshot 12` just before snapshot 16 crossed the 4-day cutoff, and cleanup deleted snapshot 12 just after. Together they erased both starting snapshots for days 17–19 (the newest version was never at risk). Random runs missed this because the timing window is narrow and the first harness mistook the hole for "older than the window".

**Fix:** Rule 4 ([§4.6](#46-five-rules-for-deleting))—while the actor has an owner, cleanup also keeps the history base named by the current snapshot's note (snapshot 12). Checking "does snapshot 12 still exist?" on the owner before deleting snapshot 16 does *not* work, because cleanup can delete snapshot 12 a millisecond after the owner checks.

**Two bugs in the finished code caught by TLA+** (after all Go tests passed):

- **Cleanup racing a takeover.** Node B reads the pointer and its clock at time $t_1$. Before B's claim writes, cleanup reads a later clock $t_2$, sees no owner, and deletes history older than $t_2$. B's claim then lands with a window anchored at $t_1$ that still expects that deleted history. **Fix:** Rule 5—cleanup bumps `leader.json` first so B's claim fails and retries.
- **Owner checking the clock too late.** An owner with `PITR_WINDOW_DAYS=0` waiting for an older promise to expire checked `now` *after* its pointer write succeeded. In between, a new owner could have claimed the actor and extended history, yet the old owner saw the old window as expired and deleted files. **Fix:** decide using the last save's timestamp (from *before* the write), never a post-write clock read.

**Two failure-handling bugs caught by `TestEveryFailure`:**

- **Treating an error as "missing".** Before keeping the current snapshot's history base (Rule 4), cleanup checked if that base existed. When the bucket returned a transient error, cleanup treated it as "not found" and deleted anyway—re-introducing the first bug above. **Fix:** any storage error aborts cleanup for that actor until the next day.
- **A lease-less node rescheduling reminders.** A cleanup node that had lost its lease kept processing reminders; every write failed, so its error handler moved each reminder to the next day before a healthy node could process it. **Fix:** a node without a live lease stops and leaves the reminder untouched.

**Three bugs caught while building reminders:**

- **Very slow upload.** A cleanup reminder ran while snapshot 8 was still uploading, saw nothing to clean, and deleted itself—leaving snapshot 8 without a reminder once it finished. **Fix:** cap uploads at 30 minutes and schedule reminders at least 1 hour ahead.
- **Stale local alarm cache.** A node that lost an actor without noticing compared a new alarm against its stale local state and deleted the reminder as outdated. **Fix:** local state may only prove an alarm *is* wanted; proving it is *not* wanted requires reading `leader.json`.
- **Re-enabling PITR while a delete is in flight.** With PITR off, an owner sent `DELETE snapshot 4`, which stalled in the network. PITR was turned back on; the new owner saw snapshot 4 still present, set it as history base, and deleted snapshot 8. When the delayed delete arrived, both were gone (seen in only 2 of >2,500 stories). **Fix:** `leader.json` records `from` (when history started), and `choose_base` never picks a snapshot at or before `from`.

### 5.6 Do the tests notice mistakes?

A test that cannot fail proves nothing. We injected **23 deliberate bugs** into the Go code one at a time. `TestEveryFailure` caught **21** of them:

- **Deleting too much (6):** delete before a snapshot is current, delete the history base, delete new changes, delete after a lost reply, clean without checking bases, treat read error as "missing".
- **Window rule (4):** use node's local setting instead of pointer's, apply shorter setting immediately or too early, drop `from`, choose a base older than `from`.
- **Ownership (3):** cleanup skips Rule 4, cleanup keeps Rule 4 forever even when free, cleanup fails to remove a dead owner.
- **Reminders (4):** skip writing cleanup reminder, skip rescheduling when work remains, drop 30-minute upload cap, skip alarm reminder.
- **Saving (3):** allow two writers to win, acknowledge an ambiguous write, skip reading back a new snapshot.
- *(Plus one additional base-check variant.)*

The remaining **2** rare-timing bugs (cleanup skips Rule 5's pointer bump; owner reads clock after write) plus a **3rd** timing rule added with the TLA+ spec (new owner reads clock before reading pointer) each have dedicated deterministic unit tests (`TestNewOwnerReadsClockAfterPointer` and the two Rule 5 / clock-order tests in `durable/`), and all 11 core rules are also mutation-tested in `spec/mistakes/` ([second document, §4.6](pitr-window-algorithms.md#46-each-rule-is-needed)).

For comparison, 120 random-failure runs in the prototype caught only 5 of 8 planted bugs—missing both "delete after lost reply" and the day-20 concurrency bug above.

**Warning: tests can go blind.** Twice during development, unrelated timing changes (adding reminders; speeding up test eviction) caused `TestEveryFailure` to stop hitting two planted bugs—caught only because we re-ran the mutation checks. Re-plant bugs after **every** design change.

### 5.7 What a release must pass

**One broken guarantee blocks the release.** Never simply re-run a failed check until it turns green.

| When | What runs | Time |
|---|---|---|
| Every code PR | 10 clean stories of `TestEveryFailure`; `TestDamagedObjects`; `TestHistoryRule` & `TestHistoryRuleInduction` | < 1 min |
| Every night (CI) | 1 of 16 slices of all `TestEveryFailure` fault stories | Minutes |
| Manually, after any rule change | All fault stories (`EVERY_FAILURE=0/1`, meaning part 0 of 1 = all), TLA+ spec (GitHub workflow **Spec** or Docker), and planted-bug checks | ~30 min on 16 cores |
| Before a release (manual) | Real S3, R2, and Azure buckets: 24 h of writes while killing nodes, then open **every** actor and verify against caller acknowledgments | ~2 days |
| In production (operator) | Daily `doctl export` check on ≥100 random actors, alerting on persistent corruption or missing files | Continuous |

`doctl export` can transiently fail if a very busy actor deletes a replaced snapshot mid-export ([Appendix B](#appendix-b-more-measurements)). That is not data loss; the production checker should retry and alert only on persistent errors.

**Extra safety net for the first release:** enable bucket versioning (S3) or soft delete (Azure) for the first weeks so any accidental delete can be undone. Note that this stores every rewritten copy of `leader.json`. [Cloudflare R2](https://developers.cloudflare.com/r2/api/s3/api/) does not list bucket versioning as supported, so verify or mirror the bucket first.

### 5.8 What these checks cannot promise

- **Post-upload bucket corruption.** Snapshots are verified after upload and before cleanup deletes older files, not periodically thereafter. With PITR off, there is no older copy to rebuild from ([§4.1](#41-pitr-off-keep-only-the-newest-version)).
- **A corrupted single change.** Changes are not read back on write (doing so would double write latency), same as before.
- **Clocks off by more than 1 second.** The design assumes node clocks stay within 1 second (`r2ClockError`); a cleaning node whose clock is further ahead can delete history early, as before. (The newest version does not rely on clocks.)
- **Human error or application bugs.** Deleting the bucket deletes all data; with PITR off, an application bug that corrupts actor state cannot be rolled back.
- **Multi-fault combinations** or longer scenarios outside the tested stories.
- **Real cloud quirks** until layer 5 runs on S3, R2, and Azure.

## 6. Other options we looked at

### 6.1 Who deletes old files when PITR is off?

| Option | In our `cart` example (day 9) | Verdict |
|---|---|---|
| **A. Owner remembers names in memory** | Deletes 5 files right away; zero extra `LIST` requests. | **Chosen** |
| B. Owner lists the bucket | Same result, plus 1 `LIST` and 1 verification `GET` per snapshot. | Costs more |
| C. Daily cleanup only | Old files linger up to a day (1 save/s still keeps 8.7 GiB). | Not "newest only" |
| D. Bucket lifecycle rule ("delete > 1 day") | After a quiet day, deletes current snapshot 8. | **Loses data** |
| E. Overwrite the same file name | A delayed old node overwrites the newest snapshot with an older one. | Breaks Rule 3 |

### 6.2 How do we shrink history and speed up cold starts?

Geometric mean across 7 simulated actor workloads relative to the old design (lower is better; arithmetic mean of the chosen option is 54% space).

| Option | Start time (S3) | 7-day space | Newest-only space (PITR off) |
|---|---:|---:|---:|
| Old design | 100% | 100% | 100% |
| Make fewer snapshots | 152% | 64% | ~120% |
| Make fewer snapshots + parallel reads | 41% | 64% | ~120% |
| Merge changes into a rolling delta file alongside the snapshot | 36% | 44% | 233% |
| **Make as many snapshots, keep few, read in parallel** | **38%** | **48%** | **100%** |

A rolling merged delta file saves slightly more with PITR on, but adds a new file format with new failure modes and more than doubles storage with PITR off.

**Why not compact old changes hourly?** Merging each hour's changes into one file shrinks their bytes by 80–98%, but the extra reads and writes cost more than the storage saved (for 1,000 chat-room actors on R2: saves $0.80/month, costs $1.50/month) and loses per-save recovery granularity. Concurrent writes arriving together are already group-committed.

### 6.3 How do we find due work?

| Option | 300M actors total, 10,000 active/day | Verdict |
|---|---|---|
| Scan all actors daily (before) | $110/day; pass takes longer than a day | Does not scale |
| Scan all actors weekly | $16/day, nearly all wasted | Still grows with total actors |
| **Time-sorted reminders in 16 shards** | **$0.10–$0.30/day** | **Chosen** |
| Node local memory only | Free, but lost on crash | Used for fast alarm timers only; bucket reminder is durable |
| External scheduler / queue | Requires operating a second service | Violates goal: bucket is the only service |

### 6.4 Handling window changes and mixed node configs

| Option | One node starts with `PITR_WINDOW_DAYS=0` | Verdict |
|---|---|---|
| Shortest setting wins | Immediately wipes history | Too dangerous |
| Refuse to start with shorter window | Safe, but requires manual confirmation and a shared cluster config file | Extra setting & file |
| **Each actor stores its window in `leader.json`** | Only that node's new saves get 0 days | **Chosen** (0 extra requests) |
| Separate per-actor window file | Same safety | Extra read on every start; two files can disagree |
| Store window on every save | Same, exact after arbitrary changes | Extra bytes per save; cleanup must read every save |

### 6.5 Smaller choices

| Question | Choice | Why |
|---|---|---|
| Delete immediately or wait a few minutes? | Immediately | Waiting 15 min keeps ~1 GiB for an actor doing 10 saves/s |
| Poll alarm shards slower than every 5 min? | No | Saves <$1/month while forcing longer in-memory timer horizons |
| One window for all actors? | Yes | No need for per-namespace windows yet; can be added later |
| Ask `doctl export` for an expired timestamp? | Clear error | Reads the actor's window from `leader.json` and reports the earliest valid time |

## 7. What it saves

### Space: average over day 9 of a 9-day run (MiB)

| Workload | Before (7 d, all snapshots) | Short window only (1 d, all snapshots) | **PITR off** |
|---|---:|---:|---:|
| 4.5 MiB, saved every 30 s | 779 | 163 | **3** |
| 4.5 MiB, 60 saves/hour | 213 | 45 | **3** |
| 0.9 MiB, saved every 10 min | 6 | 2 | **1** |
| 87 MiB, saved every 5 min | 447 | 145 | **49** |

Snapshots are compressed, so stored size can be smaller than the raw SQLite file. The first workload held 728 MiB at the end of day 8 (right after cleanup) and averaged 779 MiB across day 9. With **PITR on as shipped (sparse snapshots)**, that same 30 s workload drops from **728 MiB to 357 MiB** after 8 days (19 snapshots instead of ~180); across all seven benchmark workloads in [Appendix B](#seven-kinds-of-actors), 7-day PITR drops to 22%–100% of before (e.g., Chat room `246 → 115 MiB`, AI agent `457 → 102 MiB`).

A 4.9 MiB actor saving **once per second** uses 9,022 MiB (8.8 GiB) after one day before, 8,860 MiB with daily cleanup only, and **3.3 MiB** with PITR off.

For the 30 s actor, monthly R2 cost drops from **$0.92 to $0.51**, mainly because PITR off skips writing the `.ack` timestamp file after idle saves. Save latency is unchanged (median 21 ms).

### Eliminated background work

Hourly polling of the 16 cleanup shards adds a constant **384 `LIST` requests/day** (~$0.05/month on R2, independent of actor count). Per active actor with a new snapshot:

- **PITR off:** ~2 writes/`LIST`s and 1–2 reads (~$10 per million actors on R2).
- **PITR on:** ~3 writes/`LIST`s and ~3 reads (~$15 per million; up to 2× if the actor is still open when the reminder fires, or when cleanup verifies a floor snapshot before deleting).

| Active actors/day (with a new snapshot) | Daily R2 cleanup cost (PITR off) |
|---:|---:|
| 10,000 | $0.10 |
| 100,000 | $1 |
| 1,000,000 | $10 |

Before, scanning 300 million actors cost ~$110 per pass regardless of activity, plus another ~$110 for the daily alarm repair pass if all actors supported alarms.

All figures come from simulation or calculation, not a live cloud bucket. See [Appendix B](#appendix-b-more-measurements) for full tables.

## 8. Upgrading

Before v0.1, `godo` does not provide rolling storage compatibility across versions:

- **Stop all nodes, then start the new version.** Old and new nodes must not run together: because PITR-off omits the new `history` field from `leader.json`, an old node can still parse and claim a PITR-off actor without writing cleanup reminders (it only rejects pointers that contain `history`).
- **Existing actors keep their newest version, but pre-upgrade history cannot be restored.** Pre-upgrade pointers have no `history` field (interpreted as 0 days). Even if you start the new version with `PITR_WINDOW_DAYS=7`, the first claim records `from_s = now`, so `doctl export` refuses timestamps before the upgrade even while old files remain in the bucket.
- **Actors never touched again have no cleanup reminder,** so their old files remain in the bucket and only cost storage space.

## 9. What is still open

- **No real cloud bucket run yet.** Layer 5 closes this gap.
- **TLA+ models the rules, not the Go code.** Fault-injection tests bridge the two but are not a formal code proof.
- **Large actors gain less from parallel reads.** The 58 MiB actor drops from 2.1 s to 1.3 s on S3 because transferring the single snapshot dominates.
- **Stray files after rare crashes.** If nobody ever touches an actor again, two kinds of files can remain without a reminder until the actor's next snapshot: a change uploaded right before a crash (before updating the pointer), or an upload delayed >1 hour past its reminder.
- **Synthetic workloads.** The seven benchmark actors are our own test programs; real production traffic may differ.

## Appendix A: Details for implementers

### Code and bucket vocabulary

| Term in this doc | Code / bucket name |
|---|---|
| Save | Commit, or batch |
| Pointer | `leader.json` (manifest) |
| Snapshot | `snapshot/….ltx` |
| Snapshot note | `snapshot/….idx` (`snapshotLink`) |
| History base | `base` field inside `.idx` |
| Change | Inline in `leader.json` if small; `log/….ltx` if large. Up to 32 small entries seal into `seg/….seg` when `leader.json` hits 64 KiB or 32 entries. |
| Alarm reminder | `meta/alarms/<shard>/<time>/…` (alarm hint; format unchanged) |
| Cleanup reminder | `meta/cleanup/<shard>/<time>/<namespace-hash>/<id>` |
| Reminder shard | Alarm shard (`00`..`0f`, fixed at 16) |
| Idle timestamp file | `….ack`, written 2 s after an idle save only when history is enabled |
| Compare-and-swap | Conditional `PUT` (`If-Match` / `If-None-Match`) |
| Window setting | Env `PITR_WINDOW_DAYS` / Go `durable.RetentionConfig.PITRDays` |

### Exact thresholds and bounds

- **Snapshot creation:** triggers when objects since the snapshot reach 32 (or 5 per MiB of snapshot size, if more), or changes reach 1× snapshot size (at least 1 MiB), or at 1,536 saves / 176 MiB of changes.
- **Snapshot installation:** piggybacked on the next save or actor release, or installed immediately at the hard cap of 2,048 saves / 240 MiB of changes.
- **Kept snapshots:** rule in [§4.2](#42-pitr-on-all-changes-few-snapshots), plus a hard replay cap of 240 MiB or ~32,000 saves (`maxSegment/2`) since the last history base.
- **Parallel restore bounds:** at most 64 concurrent reads per restore and 256 read-ahead files at once per node (`maxAheadReads`); read-ahead buffers files up to 4 MiB each (`maxReadAheadFile`) within read-ahead memory caps of 64 MiB per restore (`maxRestoreReadAheadBytes`) and 256 MiB per node (`maxReadAheadBytes`). Larger files stream on demand.
- **Owner delete queue:** 16,384 keys and 8 background workers per node (enough for ~400 actors saving once/s). Dropped or failed keys are cleaned up by the actor's reminder.
- **Cleanup concurrency:** up to 32 actors cleaned concurrently per node (`cleanupWorkers`), stopping a pass after 5 consecutive delete failures.
- **Alarm timer bounds:** timers set for alarms due within 5 min 30 s (`alarmHorizon`), capped at 100,000 timers and 64 concurrent deliveries per node; overflow is picked up by the 5-minute shard scan. Failed deliveries retry after 5 s.

### New fields

| File | Field | Meaning |
|---|---|---|
| `leader.json` | `history` | Window state: `keep_s`, plus optional `from_s`, `old_keep_s`, `old_until_s` (Unix seconds, 15–90 bytes). Omitted when all zero (no history). |
| `.idx` | `base` | History base snapshot for saves before this snapshot. Omitted if equal to `previous`. |
| `.idx` | `changes` | Cumulative change bytes since `base`. |
| `.seg` | `earlier` | Earlier `.seg` files since the current snapshot (enables parallel read-ahead in [§4.3](#43-faster-start-on-another-node); `prev_seg` remains the authenticated chain). |

### Deletion and reminder details

- **Owner's remember list:** populated on every upload and on restore (so replaced files from earlier owners are deleted too). Bounded by the number of objects since the current snapshot.
- **Cleanup with PITR on:** reads the clock *before* `leader.json`, keeps the current snapshot's `base` while owned (Rule 4), verifies the floor snapshot body before deleting older files, deletes intermediate snapshot `.ltx` bodies only if the next note names an older `base` that exists, and tolerates `.idx` chains that stop early after PITR was turned on later.
- **Old current snapshot:** if the current snapshot itself is already at or before `begins(now)`, the owner uses it as the next snapshot's `base`.
- **Cleanup reminder due time:** `now + window + max_clock_error (1 s) + 1 hour`, rounded up to the next UTC midnight—at most one reminder key per actor per day (duplicates share the same key and are skipped).
- **Upload timeout:** 30 minutes (including read-back verification); a max-size 1.1 GiB snapshot takes ~4 min at 10 MiB/s.
- **Reminder writers:** owner before each snapshot upload; `DeleteAll` before tombstoning an actor; cleanup when files remain.
- **Permissions:** nodes need `GET`, `LIST`, `PUT`, and `DELETE` on `meta/cleanup/`. Without `PUT` permission, snapshots fail and the actor stops accepting writes after ~2,048 saves.
- **Dead owner detection:** cleanup clears a dead owner via normal conditional `PUT` after lease expiry. A node that has not observed that owner before must look twice, which can defer cleanup by one day.
- **Outdated alarm reminders:** deleted by the owner right after the save that replaces/cancels them; missed ones are deleted when due.
- **Removed settings:** `ALARM_SHARDS` and `ALARM_REPAIR_INTERVAL_S` (plus their Go config fields).

### Vision check ([`VISION.md`](../../VISION.md))

- **Guarantees & services:** no weaker guarantee on confirmed saves; bucket remains the only required service.
- **Intentional conflict:** Principle 8 asks for zero-downtime upgrades and migration paths; omitted here because pre-v0.1 makes no upgrade promise ([§8](#8-upgrading)).
- **Cost:** replaces an $O(\text{all actors})$ daily scan with one tiny reminder write per active actor-day and one `.idx` read per snapshot with PITR on.
- **Minimalism:** +1 setting (`PITR_WINDOW_DAYS`), −2 removed alarm settings, 1 bounded delete queue, 1 tiny reminder prefix.
- **Explicitly deferred:** hourly change merging, ranged snapshot reads, per-namespace windows.

## Appendix B: More measurements

Measured once during design (partly with a prototype; test harness programs are not in the repository). All benchmark actors expire idempotency keys after 1 hour (`IdempotencyWindow`), increasing per-save bytes (see "Databases that change all the time").

### Seven kinds of actors

Recorded saves replayed with simulated S3/R2 request latencies (includes transfer and CPU). Space columns are averages over the run; `Snapshot` is the size at the end (so a growing AI agent averages 13.6 MiB with PITR off even though its final snapshot is 17.5 MiB).

| Actor | Final snapshot | Start on S3 | Start on R2 | 7-day space (before → now) | Space, PITR off |
|---|---:|---:|---:|---:|---:|
| Shopping cart, 30 saves/day | 0.05 MiB | 358 → 149 ms | 1.3 → 0.6 s | 1.5 → 1.5 MiB | 0.5 MiB |
| Chat room, 750/day | 4.6 MiB | 573 → 179 ms | 2.1 → 0.7 s | 246 → 115 MiB | 4.7 MiB |
| AI agent, 450/day | 17.5 MiB | 759 → 287 ms | 2.6 → 0.8 s | 457 → 102 MiB | 13.6 MiB |
| Document, 1,200 × 50 KB/day | 1.9 MiB | 386 → 142 ms | 1.4 → 0.6 s | 1,856 → 1,092 MiB | 2.1 MiB |
| Counter, 1/s¹ | 0.3 MiB | 485 → 159 ms | 1.8 → 0.6 s | 2,666 → 2,132 MiB | 0.8 MiB |
| Table, 1 every 30 s | 2.9 MiB | 631 → 182 ms | 2.3 → 0.7 s | 748 → 333 MiB | 3.8 MiB |
| Large, 1 every 10 min | 58 MiB | 2.1 → 1.3 s | 5.3 → 2.1 s | 642 → 184 MiB | 59 MiB |

¹ Recorded for 2 days with a 1-day window.

### Starting an actor (real code, simulated storage latency)

60 starts per row. Request latency only (median read: 25 ms on S3, 85 ms on R2).

| Database | Store | Median, before | Median, now | p95, before | p95, now |
|---|---|---:|---:|---:|---:|
| 0.9 MiB | S3 | 488 ms | 152 ms | 933 ms | 218 ms |
| 4.6 MiB | S3 | 454 ms | 144 ms | 912 ms | 231 ms |
| 18 MiB | S3 | 547 ms | 165 ms | 916 ms | 226 ms |
| 0.9 MiB | R2 | 1,556 ms | 661 ms | 3,913 ms | 1,060 ms |
| 4.6 MiB | R2 | 2,354 ms | 692 ms | 3,613 ms | 1,046 ms |
| 18 MiB | R2 | 2,369 ms | 728 ms | 3,784 ms | 1,165 ms |

### Going back in time

Actor saving every 30 s over 8 days:

| | Before | Now |
|---|---:|---:|
| Snapshots kept | ~180 | 19 |
| Total space | 728 MiB | 357 MiB |
| Files read to restore 2.5 h back | 170 (14 MiB) | 386 (23 MiB) |

Worst case observed: 912 files instead of 726 (~25 s on S3 and ~80 s on R2 sequentially; faster in the final code because most files are read in parallel).

### Writes and R2 cost

| Workload | Writes in 9 days, before | PITR off | Monthly R2, before | PITR off |
|---|---:|---:|---:|---:|
| Every 30 s | 59,479 | 33,562 | $0.92 | $0.51 |
| 60/hour in one burst | 15,173 | 14,952 | $0.234 | $0.227 |
| Every 5 min, 87 MiB | 5,960 | 3,268 | $0.097 | $0.051 |
| Every 10 min | 2,675 | 1,377 | $0.041 | $0.021 |

Deletes are free on S3, R2, and Azure.

### Sensitivity of the kept-snapshot thresholds

| Parameter | Chosen | Tested range | 7-day space (% of before) |
|---|---|---|---|
| Change-to-snapshot ratio | 2× | 1× to 4× | 48–51% |
| Minimum change bytes | 16 MiB | 4 to 64 MiB | 47–51% |
| Or minimum elapsed time | 1 day | Never, 1 day, 7 days | 48–52% |

### Alarms

Three nodes, 300 alarms due over 40 minutes, simulated clock:

| | Before | Now |
|---|---:|---:|
| Median delay | 2.2 s | 0 s |
| Worst delay | 5.0 s | 0 s |
| Worst delay on graceful node stop | 5.0 s | 0 s (up to 5 s while draining open requests) |
| Worst delay on node crash | 28.8 s | 26.8 s |
| Quiet-day `LIST` requests | 276,497 | 4,608 |
| Alarms lost or run twice | 0 | 0 |

### Databases with high churn

One save every 10 s for 9 days:

| Mutation pattern | Database | PITR off | 7 days, before | 7 days, now |
|---|---:|---:|---:|---:|
| Update same 2,000 rows | 1.1 MiB | 1.1 MiB | 2.1 GiB | 1.3 GiB |
| Append row & delete oldest | 4 MiB | 3.2 MiB | 5.9 GiB | 2.1 GiB |
| Append rows, prune nightly | 1–4 MiB | 3.1 MiB | 4.7 GiB | 1.7 GiB |

With PITR off, bucket usage tracks live database size regardless of churn.

**Why a small row update stores several KiB:** updating a 400-byte row stores ~7 KiB (~half is `godo`'s internal idempotency table that guarantees once-only delivery). With `IdempotencyWindow` enabled (as in all runs here), pruning old keys expands each save to 21–25 KiB. Unchanged from before; shrinking it is separate work.

### Exporting while the owner deletes (PITR off)

20 MiB actor, 40 exports per row, up to 3 automatic retries per export:

| Write rate | Download speed | Failed on 1st try | Failed after 3 tries |
|---|---|---:|---:|
| 1 save/s | 2–100 MiB/s | 2–12% | 0 of 40 |
| 10 saves/s | 100 MiB/s | 10% | 0 of 40 |
| 10 saves/s | 10 MiB/s | 33% | 0 of 40 |
| 10 saves/s | 2 MiB/s | 86% | **25 of 40** |

For the last case (very high write rate over a very slow link), turn PITR on before exporting.

## Appendix C: Run it yourself

Run the fault-injection suite in 16 parallel slices (`0/16` to `15/16`) and the unit checks:

```sh
EVERY_FAILURE=0/16 CGO_ENABLED=1 go test ./durable -run 'TestEveryFailure$' -v -timeout 2h
CGO_ENABLED=1 go test ./durable -run 'TestDamagedObjects|TestHistoryRule' -v
```

TLA+ specification: [second document, section 8](pitr-window-algorithms.md#8-run-it-yourself).

Pricing references: [Amazon S3](https://aws.amazon.com/s3/pricing/), [Cloudflare R2](https://developers.cloudflare.com/r2/pricing/), [Azure Blob Storage](https://azure.microsoft.com/pricing/details/storage/blobs/).
