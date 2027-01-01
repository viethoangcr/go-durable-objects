# RFC: Choose how much history to keep, and keep none by default

> **Status:** Built, in pull requests [212](https://github.com/viethoangcr/go-durable-objects/pull/212) to [219](https://github.com/viethoangcr/go-durable-objects/pull/219) · 2027-01-01
>
> "Before" means the code before these pull requests.
>
> **Algorithms and proof:** [`pitr-window-algorithms.md`](pitr-window-algorithms.md)

## 1. In short

`godo` is a server that runs many small programs, called actors. Each one has its own database, which `godo` stores as
files in a bucket (S3, R2 or Azure Blob). Before, it also kept every older version of each actor for 7 days, so that an operator could go back in time. Going back in time is called
**point-in-time recovery**, or **PITR**. Everyone paid for it, and few people use it.

Four things are new:

1. **A setting.** `PITR_WINDOW_DAYS` says how many days of history to keep. The default is **0**: keep only the
   newest version. Each actor remembers what it has promised, so a shorter setting never deletes what a longer one still covers.
2. **Cheaper history.** With PITR on, keep all the small changes but only a few of the full copies.
3. **Faster start.** When an actor moves to another node, read its files at the same time instead of one after another.
4. **Work only when something is due.** Cleaning up and waking actors use reminders, sorted by time. Before, one node
   read **every actor that was ever created**, once a day.

What it brings, measured with a simulated bucket:

- With PITR off, a 4.9 MiB actor that saves once a second needs **3.3 MiB after a day instead of 8.8 GiB**.
- With PITR on, history typically needs about **half** the space. The best case saved 78%, a very small actor nothing.
- Starting an actor on another node is typically **2.7 times faster** on S3 (1.6 to 3.5 times).
- An actor that nobody uses costs **no requests at all**, only its storage. With 300 million actors, one daily cleanup cost about $110 on
  R2. With reminders, it costs about $0.10 to $0.20 for every 10,000 actors that made a snapshot.
- Alarms of open actors ring **on time**, instead of typically 2.2 s late, with **60 times fewer** requests.

The most important question is whether we can delete files and **never lose data**. [Section 5](#5-how-we-make-sure-no-data-is-lost)
answers it. The tests described there found real mistakes in our own design, which are now fixed. They have
**not run on a real bucket yet**. A [second document](pitr-window-algorithms.md) shows each algorithm as a picture and a short program, and proves that it is safe.

**This is for v0.1, and it is not compatible with files of earlier versions.** Actors keep their newest version, but not the history made so far ([section 8](#8-upgrading)).

**Decisions**

| Decision | Our choice |
|---|---|
| The window gets shorter, from 7 to 3 days. When does it count? | After 7 days, so that every promise is kept. After 4 days is possible too ([section 4.5](#45-the-setting)). |
| How do we check the idea, and not only the code? | With a specification in TLA+ ([second document, section 6](pitr-window-algorithms.md#6-why-tla)) |
| When is a release safe enough? | When it passes the checks in [section 5.7](#57-what-a-release-must-pass) |

0 days means only the newest version, and 0 is the default.

## 2. Words used here

| Word | Meaning |
|---|---|
| **Actor** | A small program with its own database, for example one shopping cart |
| **Node** | A server that runs actors. If it dies, another node takes over its actors. |
| **Owner** | The one node that may save an actor at the moment |
| **Bucket** | The storage service. It is the only place where data must survive; a node's memory and disk are throwaway. |
| **Save** | One successful write to an actor. The code calls it a *commit*. |
| **Change** | What one save changed. It is small. |
| **Snapshot** | A full copy of the actor's database at one save. It is much larger than a change. |
| **Pointer** | The small file `leader.json`. It names the owner, the snapshot in use and the newest save. |
| **Window** | How many days back you can go |
| **Alarm** | An actor can ask to be woken at a certain time |
| **Reminder** | A tiny file in the bucket: "look at this actor at this time". Its name starts with the time, so a list of reminders is sorted by time. |

To open an actor, a node reads the pointer, takes the snapshot in use, and applies the changes made after it.

**How a node takes over an actor.** Every node writes a sign of life to the bucket every few seconds. If the signs of the owner stop
for long enough, another node writes its own name into the pointer. From then on it is the owner. The old
node, if it is still alive, can no longer change the pointer, so it can no longer save.

## 3. How it worked before

### 3.1 The example

We use one actor in the whole document: a shopping cart called `cart`. To keep the numbers easy:

- It is saved **once a day**, so save 6 happens on day 6.
- A snapshot is made **after every 4 saves**: at save 4, 8, 12 and so on.
- A change is **2 MiB** and a snapshot is **10 MiB**.

This is simplified. Real actors save far more often, snapshots follow a slightly different rule, and small changes are first kept
inside the pointer. We also do not count the small helper files ([appendix A](#appendix-a-details-for-implementers)). And the owner keeps `cart` open all the time. Normally it lets go of an actor
after an hour without use, and then puts the new snapshot in use at once. The steps are the same.

### 3.2 Saving

| Day | What the owner does | Which snapshot the pointer uses |
|---|---|---|
| 1 | Save 1. It contains the whole new database. | None yet. Start from save 1. |
| 2, 3 | Saves 2 and 3: store the change, then update the pointer | None yet |
| 4 | Save 4. Afterwards, upload **snapshot 4** in the background. | None yet |
| 5 | Save 5. The same pointer update puts **snapshot 4 in use**. | Snapshot 4 |
| 8 | Save 8. Afterwards, upload snapshot 8. | Snapshot 4 |
| 9 | Save 9. The pointer update puts snapshot 8 in use. | Snapshot 8 |
| 10 | Save 10 | Snapshot 8 |

Two things matter for safety:

- **A save counts only when the pointer is updated.** The caller gets "saved" after that, never before.
- **Only one node can win.** The bucket accepts a new pointer only if nobody else changed it in the meantime. If a new
  node took over, the old one can no longer save.

### 3.3 What is in the bucket on day 10

```mermaid
flowchart LR
    subgraph H [Kept only for history: 9 files]
        C1[changes 1 to 4] --- S4[snapshot 4] --- C2[changes 5 to 8]
    end
    subgraph N [The newest version: 4 files]
        P[pointer] --> S8[snapshot 8] --- C3[changes 9 and 10]
    end
    H ~~~ N
```

To open the newest version, a node needs only 4 files: the pointer, snapshot 8, and changes 9 and 10. The other 9 files
are there for history only.

### 3.4 Going back in time

An operator wants the cart as it was on **day 6**, and runs `doctl export`. It writes that version to a new file. The running actor does not change.

1. The pointer says: snapshot 8. That is too new.
2. Next to each snapshot is a small note. The note of snapshot 8 names the snapshot before it: snapshot 4.
3. Take snapshot 4 and apply changes 5 and 6. Done.

### 3.5 The daily cleanup

Once a day, one node deleted what was older than 7 days. On **day 12** you could go back to day 5 at most. Snapshot 4 is the
newest snapshot that is old enough to reach day 5, so the cleanup kept it and everything after it. It deleted changes 1 to 4.

To find out what was old, the node read the pointer of **every** actor, also of those that nobody had used for years.

### 3.6 Alarms

`cart` can ask to be woken on day 14 at 9:00. The owner first writes a reminder to the bucket, and then saves. There are 16 lists of reminders, and each list belongs to
one node. That node read the beginning of its list **every 5 seconds** and woke the actors that were due.

There was also a daily check. At its start and then once a day, one node read **every** actor that can have alarms, and wrote missing reminders again. Alarms are off by
default (`ALARMS_ENABLED`, before and now), and then no node reads these lists.

### 3.7 What was wrong with it

| Problem | Measured with a simulated bucket, or calculated |
|---|---|
| Everyone paid for history, even if nobody used it | A 4.5 MiB actor that saves every 30 s fills 728 MiB after 8 days |
| Most of that was full copies | About 440 of the 728 MiB are snapshots |
| Moving an actor to another node was slow | 0.45 s on S3 and 2.4 s on R2 for a 4.6 MiB actor, because files were read one after another |
| Extra writes only for history | Up to half of all writes, for actors that save now and then |
| The 7 days could not be changed | They were fixed in the code |
| Cleaning read every actor, every day | For 300 million actors: about $110 for each pass on R2, and 295 days, because they were read one after another. So a pass would never finish in a day. |
| Nodes looked for alarms even if none was due | 276,480 list requests a day, about $37 a month on R2 |

## 4. The new design

### 4.1 PITR off: keep only the newest version

This is the default. The owner deletes old files as soon as a new snapshot replaces them.

On **day 9**, the pointer update puts snapshot 8 in use. From now on nobody needs snapshot 4 or changes 5 to 8. The owner
deletes these 5 files in the background. (Changes 1 to 4 went on day 5, in the same way.)

```mermaid
flowchart LR
    subgraph D [Deleted by the owner]
        C1[changes 1 to 4] --- S4[snapshot 4] --- C2[changes 5 to 8]
    end
    subgraph N [All that is left on day 10: 4 files]
        P[pointer] --> S8[snapshot 8] --- C3[changes 9 and 10]
    end
    D ~~~ N
```

**How the owner knows what to delete.** It uploaded these files itself, or read them when it took over the actor. It
keeps their names in a short list in memory, so it needs no extra request to find them.

**What we give up.** Before, if snapshot 8 were damaged in the bucket, someone could rebuild the data by hand from snapshot 4 and
changes 5 to 8. With PITR off this second copy is gone. That is why the owner **reads every new snapshot back and
checks it** before it is put in use. It always did this, and it now matters more.

**If the owner crashes before it deletes,** the files stay until the next reminder for this actor is due, at most about a day. A snapshot that was uploaded but not yet in use can stay about two days
([section 4.4](#44-reminders-work-only-when-something-is-due)).

### 4.2 PITR on: all changes, few snapshots

Changes are small and snapshots are large. With all the changes and *one* old snapshot, you can rebuild every later save.
So we keep **every change** in the window, but only **a few snapshots**.

Snapshots are still made after every 4 saves, because a recent one makes opening the actor fast. The difference is what
happens to a snapshot when the next one replaces it: usually, it is deleted.

```mermaid
flowchart LR
    S1[save 1<br/>full copy] --- C1[changes 2 to 12] --- S12[snapshot 12<br/>kept] --- C2[changes 13 to 24] --- S24[snapshot 24<br/>in use] --- C3[change 25]
    X[snapshots 4, 8, 16, 20<br/>deleted]
```

This is `cart` on day 25, with a window of 30 days. To get **day 18**, start from snapshot 12 and apply changes 13 to 18. Before, you would
start from snapshot 16 and apply 2 changes. Going back is slower now, but it is rare, and this is a trade we accept.

The note next to a snapshot now also names **the last kept snapshot**. The note of snapshot 24 says "history before me starts at snapshot 12", so a
reader finds it at once.

**Which snapshots are kept?** The owner keeps a snapshot when both are true:

- since the last kept one, the changes add up to at least **2 times** the size of the snapshot;
- these changes are at least **16 MiB**, or at least a **day** has passed.

In our example, changes 2 to 8 are 14 MiB, less than twice a snapshot (20 MiB), so snapshot 8 is not kept. Changes 2 to 12 are 22 MiB, so
snapshot 12 is. An actor with few changes keeps few snapshots. The owner also keeps one before the changes get too many to apply ([appendix A](#appendix-a-details-for-implementers)). We tried other values and the space needed hardly
changed, so these numbers do not need a setting.

### 4.3 Faster start on another node

On day 11, the node dies and another one takes over. It needs the pointer, snapshot 8 and changes 9, 10 and 11.

- **Before:** a node cannot guess file names, and each change contained only the name of the one before it. The node had to read 11 to learn
  about 10, and 10 to learn about 9.
- **New:** change 11 also lists all earlier ones since the snapshot. The node reads 11, then 9 and 10 together. It starts
  reading while it is still taking over the actor.

At the end it reads the pointer once more, to be sure that it is still the owner.

```mermaid
flowchart LR
    subgraph T [Before: seven waits]
        A1[pointer] --> A2[take over] --> A3[change 11] --> A4[change 10] --> A5[change 9] --> A6[snapshot 8] --> A7[pointer again]
    end
    subgraph W [Now: four waits]
        B1[pointer] --> B2[take over, and read<br/>snapshot 8 and change 11] --> B3[changes 9 and 10<br/>together] --> B4[pointer again]
    end
```

After a crash, there are up to two short reads more before the take-over, before and now: the time of the last save and the sign of life of the old owner. If the take-over fails, the node throws away what it has read. This works with PITR on and off.

### 4.4 Reminders: work only when something is due

Over the years, an application creates hundreds of millions of actors, and only a few of them are used in a week. So no job may look at all actors. Instead, **whoever
creates work for later writes a reminder**. Alarms already have reminders. Now cleaning gets them too.

```mermaid
flowchart LR
    O[owner of cart] -->|before it uploads snapshot 8| L["list 5 of 16, sorted by time<br/>day 9: clean cart<br/>day 12: clean order-7<br/>day 40: clean user-3"]
    L -->|only what is due| N[the node that has list 5] --> C[cleans cart,<br/>and nothing else]
```

There are 16 lists for alarms and 16 for cleaning. Each list belongs to one node. If that node dies, another one gets the list. A list is sorted by time, so the
node reads only its beginning and stops at the first reminder that is not due. The cost does not depend on how many actors exist.

**Cleaning, with `cart` and PITR off:**

1. **Day 8.** Before the owner uploads snapshot 8, it writes the reminder "clean `cart` on day 9".
2. **Day 9, early.** The reminder is due. Snapshot 8 is not in use yet, so there will be something to clean later. The node writes a reminder for day 10, and then deletes this
   one.
3. **Day 9, later.** Save 9 puts snapshot 8 in use. The owner deletes snapshot 4 and changes 5 to 8, as in [section 4.1](#41-pitr-off-keep-only-the-newest-version).
4. **Day 10.** Only the newest version is left, so the node deletes the reminder. If the owner had crashed on day 9 before it deleted the files, they would be deleted now.

If nobody uses `cart` after this, **no node ever looks at it again**. With a window of 7 days the steps are the same, but the reminder is due 7 to 8 days after the
upload, when the old files have left the window. The last reminder goes away when the owner has let go of the actor and all old saves have left the window.

Three things make this safe:

- **First the reminder, then the files.** So every file that a snapshot replaces has a reminder. (Only a change that was uploaded just before its node died has none, see [section 9](#9-what-is-still-open).) An upload must end within 30 minutes, long before its reminder is due.
- **A reminder goes away only when nothing is left to clean.** Otherwise the next one is written first. If cleaning fails, it is tried again the next day.
- **A dead owner is removed first.** If the owner is dead, the node takes its name out of the pointer before it cleans. A late request of the dead owner can then no longer put an old file in use.

**Alarms:**

- The owner of the actor knows the alarm. If it is due in the next 5 minutes, the owner sets a timer in memory, and the alarm rings on time.
- The node that has the list reads the beginning of it **every 5 minutes** instead of every 5 seconds, and sets timers for alarms that were set long ago.
- When a node stops or dies, the others read its lists at once. So an alarm is late only as long as it takes to notice a dead node, usually 20 to 30 seconds, as before.
- If two nodes have a timer for the same alarm, the actor still runs it once. It checks this itself, as before.

**The daily alarm check is gone.** The reminder is written before the save, and no step and no crash of `godo` loses it ([section 5.4](#54-results)). The check only helped if
something else deleted reminders, for example a wrong rule in the bucket. So never put such a rule on `meta/alarms/`.

| | Before | Now |
|---|---|---|
| Actors that are read for cleaning, each day | All | Only those with a due reminder |
| Price of cleaning on R2, 300 million actors, 10,000 used a day | About $110 for each daily pass | About $0.10 to $0.20 a day |
| List requests for alarms on a day without alarms | 276,480 | 4,608 |
| How late an alarm is, typical and worst | 2.2 s and 5 s | On time, plus the time to open the actor if it is closed |
| Actors that are read by the daily alarm check | All that can have alarms | None |
| Settings for alarms | On or off, number of lists, time between checks | On or off |

### 4.5 The setting

| `PITR_WINDOW_DAYS` | What you get |
|---|---|
| `0` (default) | Only the newest version. No going back. |
| `1` to `30` | Go back to any save of the last 1 to 30 days |

**Each actor remembers its own window.** When a node takes over an actor, it writes its setting into the pointer. This is part of a write that happens anyway, so it costs nothing. If the
new setting is different, one rule decides:

**A save stays as long as any setting promised that covered it.**

For example, on day 20 the window of `cart` changes:

| | What happens | When does the new window count fully? |
|---|---|---|
| From 7 to **10** days | Nothing more is deleted until there are 10 days. | On day 23, after 3 days |
| From 7 to **3** days | New saves are promised only 3 days. Older ones keep their 7 days. The last of them, save 20, ends on day 27. Until then, everything from the last 7 days stays. | On day 27, after 7 days |
| From 0 to 7 days | History starts now. Older saves are already gone. | On day 27 |
| From 7 to 0 days | The same as for 3 days: the last old save ends on day 27. Then only the newest version stays. | On day 27 |

**After 7 days or after 4?** You could also let the 3 days count after 7 − 3 = 4 days. Then `cart` can go back to day 21 on day 24, and saves 18 to 20 are gone, although they were promised until days 25 to 27. This
saves a little space for 3 days, and is a change of one line. We chose to keep the promise.

What follows from the rule:

- **One node with a wrong setting cannot delete history.** It only gives the saves that it makes itself a shorter window. And with a different setting on each node, each save keeps what its own node promised.
- **The node that cleans** uses what the actor remembers. If its own setting is longer, it uses that one.
- **An actor that nobody uses** keeps the window it had. It does not need a new one, because it gets no new saves.
- **Turning it off by mistake can be undone** while the old saves are still there: turn it on again.

The exact rule has four numbers. It is explained and proved in the [second document](pitr-window-algorithms.md#32-the-window-of-one-actor).

### 4.6 Five rules for deleting

The bucket has no undo, so every delete follows these rules:

| Rule | Why |
|---|---|
| **1. Replace first, delete later.** Delete a file only after the pointer update that replaced it has succeeded. | A crash in between leaves too many files, never too few |
| **2. If unsure, do not delete.** If the reply to the pointer update is lost, delete nothing. | The old snapshot may still be in use |
| **3. Never use a file name twice,** and never use a replaced file again. Of the files of an actor, only the pointer is rewritten. | A delete that arrives an hour late can only hit a file that nobody needs |
| **4. With PITR on, while an actor has an owner, the cleanup keeps more.** It also keeps the snapshot named in the note of the snapshot in use, and all changes after it, even if they are older than the window. | The owner may be about to rely on it. Without an owner, nobody can. |
| **5. Without an owner, write the pointer first.** Before the cleanup deletes history that is too old, it writes the pointer once. | A node that is just taking over looked at its clock a moment earlier, and may still want this history. Now its write fails, and it starts again. |

"The cleanup" is the node that follows a reminder. Rules 4 and 5 are new. They prevent the mistakes described in [section 5.5](#55-the-mistakes-that-these-checks-found).

## 5. How we make sure no data is lost

### 5.1 The promises and where we stand

We check these promises:

1. **A confirmed save is never lost.** If the caller was told "saved", it is there.
2. **The newest version can always be opened.**
3. **Every save that is still promised can be restored,** exactly as it was. The promise is the longest window of any setting that covered it.
4. **You get the right data or an error,** never wrong data.
5. **A request that is sent twice is applied once.**
6. **An alarm that was saved has its reminder.**
7. **A file that a snapshot replaced has a reminder,** so it does not stay forever.

**Where we stand:** in all runs, no save was lost and no alarm was forgotten. There are three exceptions. A cleaning node with a wrong clock can delete
history too early, as before. The other two only cost space: an upload that arrives after its reminder was used, which is at least an hour late, and a change that was uploaded just before its node died, can have no reminder. The
next snapshot of the actor makes one. This was on a **simulated** bucket. Nothing has run on a real bucket yet.
[Section 5.8](#58-what-these-checks-cannot-promise) lists what we cannot promise.

### 5.2 The main idea: check the bucket after every step

A node's memory and disk are throwaway. So when a node dies, what is left is exactly **the bucket as it was at that moment**.

This makes the problem much simpler. We do not have to guess when a crash is dangerous. If the bucket is good after **every
single step** of a story, then a crash at **any** moment of that story is safe.

```mermaid
flowchart LR
    A[store change 9] --> OK1{good?} --> B[update pointer] --> OK2{good?} --> C[delete snapshot 4] --> OK3{good?} --> D[delete change 5]
```

A **story** is a fixed list of events: 36 saves, during which the actor is stopped and started, moves to other nodes, and is cleaned up.
After each step, the test stops everything and opens the newest version. History can only get worse when a file is deleted or a new snapshot is put in
use, so after those steps it also restores **every save in the window**. It compares the checksum of the whole database file with that of what was saved. Every request that got no answer
is sent again, and the test checks that it was applied once. In every step it also looks for alarms and unneeded files without a reminder. At the end nobody uses the actor any more, and
after some days only the newest version may be left: no replaced file, and no reminder.

Then it plays the same story again and again, each time with **one failure at a different step**, until every kind of failure in
[section 5.4](#54-results) has happened at every step where it can happen. The real code runs, with a bucket in memory and a simulated clock, so days pass in milliseconds.

### 5.3 Five layers of checks

No single test finds everything, so we use several that are weak in different places.

| Layer | What it answers | State |
|---|---|---|
| **1. A specification in TLA+, and a proof** | Is the *idea* right, in every order of a story? | In `spec/` |
| **2. Every failure at every step** | Is the *code* right when something fails? | `TestEveryFailure` |
| **3. Damaged files** | Do we ever return wrong data? | `TestDamagedObjects` |
| **4. Bugs added on purpose** | Would our tests notice a mistake? | Done by hand ([section 5.6](#56-do-the-tests-notice-mistakes)) |
| **5. Real services** | Do S3, R2 and Azure behave as we assume? | **Not done yet** |

**About layer 1.** Two nodes, the owner's deletes and the cleanup all work at the same time. A test of the code tries only a few orders. So we wrote the rules
down in TLA+, a language for this, and a program tries **every** order of short stories. In the specification, a snapshot can be made after any save, a node can be replaced or let go of the actor at any time, history can be
switched on and off, and any delete may arrive late or never. The [second document](pitr-window-algorithms.md) explains it.

### 5.4 Results

| Check | Runs of the story | Times the bucket was checked | Saves or alarms lost |
|---|---:|---:|---:|
| The code: one failure at every step, for ten kinds of settings and actors | 30,389 | 11,038,139 | **0** |
| The prototype before it (not in the repository): the same, and two failures in one story, slow uploads, and cleaning with a wrong clock | 70,274 | 19,174,314 | **0** |

In 708 more stories of the prototype, one in five writes got no answer. Nothing was lost there either.

The first complete run was not clean. It found the two mistakes in how the code handles failures in [section 5.5](#55-the-mistakes-that-these-checks-found). The numbers above are from the run after the fixes.

**The rule for the window.** We tried every sequence of up to three changes of the setting, and compared the four numbers in the pointer with a plain list of all promises: 4,190,165 comparisons, and no save was kept
shorter than promised. After several changes, some are kept a little longer.

**Damaged files.** In the prototype, we damaged, cut short or removed every file in turn, in 2,716 ways. After each one we tried to restore several saves. We got the right data 31,107 times, an error 8,275
times, and **wrong data 0 times**. `TestDamagedObjects` repeats a part of this on the code.

**Failures that were played**

| Failure | How it was played |
|---|---|
| A node dies | Before and after every request that changes the bucket |
| The bucket answers with an error | Every read, write and delete of the files, the pointer and the reminders of the actor, and every list of its files |
| A request or its reply is lost | Every request that changes one of these |
| A request arrives late | At once, 5 saves later and 15 saves later, usually after another node has taken over |
| The bucket cannot be reached for a while | From every step on, for 9 s. The node is still the owner afterwards. |
| The bucket refuses only the pointer | For 40 s. The node still shows that it is alive, but it cannot save until the bucket accepts the pointer again. |
| The bucket refuses all deletes | From every step on, until the end |
| The bucket says "stored", but the file is damaged | Every snapshot, its note, and every file with several changes (`seg`) |
| A snapshot is slow to upload | New saves, moves and cleanups happen during the upload |
| The cleaning node has a wrong clock | Prototype only: from 1 day slow to 60 days fast. The newest version is safe. History can be deleted too early, as before. |
| The setting is switched on and off, or changes its length | At every move, together with every failure above |
| The actor is deleted and used again | In one story, together with every failure above |

**Not played here:** a node that runs out of memory, wrong clocks on the owner, lists of reminders that fail, going back by time instead of by number, and the small `.ack` file. Other tests cover the last two.

### 5.5 The mistakes that these checks found

Our first design passed **500 long runs with random failures**, and it was still wrong. Here it is with `cart` and a window of
**4 days**:

```mermaid
flowchart TB
    A["Day 20, owner: uploads snapshot 20.<br/>Its note says: history before me starts at snapshot 12"]
    A --> B["Day 20, cleanup: snapshot 16 is in use and old enough.<br/>It deletes everything before it, also snapshot 12"]
    B --> C["Day 21, owner: puts snapshot 20 in use and deletes snapshot 16,<br/>because the note of snapshot 20 says that snapshot 12 is enough"]
    C --> D["Snapshots 12 and 16 are both gone:<br/>days 17, 18 and 19 cannot be restored"]
```

1. **Day 20, owner:** uploads snapshot 20. Its note says "history before me starts at snapshot 12".
2. **Day 20, cleanup:** you may go back to day 16. Snapshot 16 is enough for that, so it deletes everything before it, also snapshot 12.
3. **Day 21, owner:** puts snapshot 20 in use and deletes snapshot 16, because the note of snapshot 20 says that snapshot 12 is enough.

Now snapshots 12 and 16 are both gone. Days 17, 18 and 19 are inside the window, but there is nothing to start from. Each step was right on its own. The **newest** version was never at risk. The random runs missed it for two reasons:
they seldom reach this situation, and they accepted a hole as "older than the window".

**The fix** is rule 4 of [section 4.6](#46-five-rules-for-deleting): the cleanup sees that the note of snapshot 16 names snapshot 12, and keeps both.

We first tried another fix: the owner looks whether snapshot 12 is still there before it deletes snapshot 16. This stops the story above, but the cleanup can delete snapshot 12 a moment after the owner has looked. With
rule 4, the owner does not need to look.

**Two mistakes in the finished code** were found by the TLA+ specification. All our tests had passed.

- **A cleanup during a take-over.** Node B reads the pointer and its clock. Before B writes, the cleanup looks at a later time, sees no owner, and deletes old history. Then B writes a longer
  window that still contains this history. A later snapshot can then start from a file that is gone. Rule 5 prevents this.
- **An owner that looks at the clock too late.** An owner with PITR off waits until the last old promise has ended, and then deletes old files. It looked at the clock *after* writing the pointer.
  In between, a new owner could have made the history longer. Now it uses the time of its last save, which is always before the write.

Both need a pause at exactly the wrong moment. Each now has a test that fails without the fix.

**Two mistakes in how the code handles failures** were found by playing every failure:

- **"I could not ask" was taken as "it is not there".** The cleanup asked whether snapshot 12 still exists. The bucket answered with an error, and the cleanup went on as if the snapshot was missing.
  This is the first mistake again, by another way. Now an unanswered question ends the cleaning of this actor until the next day.
- **A node that is no longer allowed to write kept cleaning.** Each time it failed, and moved the reminder to the next day, before a healthy node could use it. Old files stayed. Now it leaves the reminder alone.

**Three more mistakes** came up while we built and tested the reminders:

- **A very slow upload.** The reminder was due while snapshot 8 was still being uploaded. The cleaning node saw nothing to clean and deleted the reminder. Then the upload ended, and nobody
  would have cleaned it. Now an upload must end within 30 minutes, and its reminder is due at least an hour after it was written.
- **A node that lost the actor without noticing.** It saw a newer alarm, compared it with its own old data, and deleted the reminder as outdated. Now a node may use its own data only to
  say "this alarm is wanted". To say "not wanted", it must read the pointer.
- **Turning PITR on while an old delete is still on its way.** With PITR off, the owner sent the delete of snapshot 4, and it got stuck in the network. Then PITR was turned on. The new owner still saw
  snapshot 4, let history start there, and deleted snapshot 8. Then the late delete arrived, and both were gone. Only 2 of more than 2,500 stories of one kind showed this. Now the pointer
  remembers when history started, and history never starts from an older snapshot.

### 5.6 Do the tests notice mistakes?

A test that never fails proves nothing. So we put 23 bugs into the code on purpose, one at a time. `TestEveryFailure` found 21 of them, each after playing only a part of the stories:

- **Deleting too much:** delete before the new snapshot is in use, delete the base, delete new changes, delete after a lost reply, clean without looking at the bases, and take "could not ask" for "missing"
- **The window:** each node uses its own setting, a shorter setting counts at once or too early, the start of history is forgotten, and history starts from an old snapshot
- **The owner:** the cleanup does not keep one more for it, keeps one more forever, or does not remove a dead owner
- **Reminders:** none is written, it is not moved, there is no limit for the upload, and an alarm has none
- **Saving:** two nodes win, "saved" although nobody knows, and a snapshot is not read back

The other two are found by a small test of their own, because they need a rare moment: the cleanup does not write first, and the owner looks at the clock too late.

For comparison: 120 runs with random failures found only 5 of 8 such bugs in the prototype. They missed "delete although the reply was lost" and the first mistake of section 5.5.

**A test can go blind.** When we added reminders, cleaning ran at other moments, and the test no longer found two of these bugs. We saw it only because we planted the bugs again. Stories with slow actors brought both
back. It happened again while we built the final code: a faster setup of the test let the actor stop after every save, and two bugs were missed. So plant them again after **every** change of the design.

### 5.7 What a release must pass

**One broken promise blocks the release.** A failed run is never just started again until it passes.

| When | What runs | Time |
|---|---|---|
| Every pull request that changes the code | The ten stories of `TestEveryFailure` without failures; damaged files; the two checks of the window rule | Less than a minute |
| Every night | One of 16 parts of all stories with failures | Minutes |
| By hand, after every change of a rule | All stories (`EVERY_FAILURE=0/1`), the specification in TLA+ (a workflow in GitHub Actions, or Docker), and the planted bugs | About 30 minutes on 16 cores |
| Before a release (by hand) | On real S3, R2 and Azure buckets: 24 hours of saves while nodes are killed. At the end, **every** actor is opened and compared with what its callers were told. | About 2 days |
| After a release (by the operator) | Every day, open at least 100 random actors from the bucket with `doctl export`, and raise an alarm for each one that is damaged or incomplete | Always |

`doctl export` can also fail because a very busy actor replaces its files during the reading ([appendix B](#appendix-b-more-measurements)). This is
not a lost save. The check must try such an actor again later, and raise an alarm only for a damaged or missing file that stays.

**A second safety net for the first weeks.** S3 and Azure can keep deleted files for some days (*versioning* and *soft delete*).
Turn this on for the first release, so that a wrong delete can still be undone. It costs extra: the pointer is replaced at every save, and every old copy is kept.
[R2's list of supported features](https://developers.cloudflare.com/r2/api/s3/api/) marks versioning as missing, so check this first, or copy the bucket.

### 5.8 What these checks cannot promise

- **A file that is damaged in the bucket later.** A snapshot is checked when it is uploaded, and when the cleanup deletes what came before it, but not at other times. With PITR off there is no older copy to repair from
  ([section 4.1](#41-pitr-off-keep-only-the-newest-version)).
- **A single change that is stored damaged.** It is not read back, because that would make every save slower. This was always so.
- **People.** An operator who deletes the bucket deletes the history. Turning PITR off deletes it later. With PITR off, a bug in the *application* cannot be
  undone either.
- **Several different failures at once,** and longer or other stories than we played.
- **Real services** that behave differently from our simulated bucket, until layer 5 is done.

## 6. Other options we looked at

### 6.1 Who deletes old files when PITR is off?

| Option | In our example, on day 9 | Verdict |
|---|---|---|
| **A. The owner remembers the names** | Deletes 5 files at once. No extra request. | **Chosen** |
| B. The owner asks the bucket for a list | Same result, but one more list request for every snapshot, and one more download to be sure | Costs more |
| C. Only a daily cleanup | Old files stay for up to a day. An actor with one save a second still keeps 8.7 GiB. | Not "only the newest" |
| D. A rule in the bucket: "delete files older than 1 day" | After a quiet day it deletes snapshot 8, which is **in use** | **Loses data** |
| E. Always write to the same file name | A slow old node can overwrite the newest snapshot with an older one | Breaks rule 3 |

### 6.2 How do we make history smaller and starting faster?

Typical result for seven kinds of actors, compared with the old design. Lower is better. "Typical" is the geometric mean, which counts
"half" and "double" as equally far from it. The plain average of the chosen option is 54% of the space. The last column is what stays with PITR off.

| Option | Time to start (S3) | Space with 7 days | Space of the newest version alone |
|---|---:|---:|---:|
| The old design | 100% | 100% | 100% |
| Make fewer snapshots | 152% | 64% | about 120% |
| Make fewer snapshots, read at the same time | 41% | 64% | about 120% |
| Merge all changes into one extra file | 36% | 44% | 233% |
| **Make as many, keep few, read at the same time** | **38%** | **48%** | **100%** |

The merged file is slightly better with PITR on, but it is a new kind of file with new ways to fail, and it needs more than twice the space with
PITR off. It can be added later if very large actors need it.

**Why not merge old changes?** We also tried to merge the changes of each past hour into one file. This saves 80 to 98% of their space, but reading and writing them again costs as much as it saves: for
1,000 actors on R2, a chat room saves $0.80 a month and costs $1.50. You could also no longer go back to every save. Saves that wait at the same time were already merged
before.

### 6.3 How do we find work that is due?

| Option | With 300 million actors, 10,000 of them used each day | Verdict |
|---|---|---|
| Read all actors every day (the old design) | $110 a day, and a pass takes longer than a day | Does not work at this size |
| Read all actors once a week | $16 a day, nearly all of it for nothing | Still grows with every actor ever created |
| **Reminders in 16 lists, sorted by time** | **$0.10 to $0.20 a day** | **Chosen** |
| Each node remembers its own actors | Free, but lost in a crash | Used for timers only. The reminder is the safe copy. |
| An outside scheduler or queue | A new service to run | Against our goal: only a bucket |

### 6.4 What if the setting changes, or nodes have different ones?

| Option | One node starts without the setting | Verdict |
|---|---|---|
| The shortest one wins | It deletes history for good | Our first design. Too dangerous. |
| A node refuses to start with a shorter one | Nothing is lost, but the operator must confirm every change | One more setting, and one more file |
| **Each actor remembers it, in the pointer** | Only its own new saves get a shorter window | **Chosen.** No extra request. |
| Each actor remembers it, in its own file | The same | One more read for every start, and two files that can disagree |
| Each save carries its own window | The same, and exact after any number of changes | More bytes in every save, and the cleaning must read them all |

### 6.5 Smaller choices

| Question | Choice | Why |
|---|---|---|
| Delete at once, or wait some minutes? | At once | Waiting 15 minutes keeps about 1 GiB for an actor with 10 saves a second |
| Read the alarm lists less often than every 5 minutes? | No | It would save less than $1 a month, and the timers must then reach further ahead |
| One setting for all actors? | Yes | Nobody has needed more so far. It can be added later. |
| What if you ask for a day that is gone? | A clear error | `doctl export` reads the window from the pointer, so it knows where history begins |

## 7. What it saves

### Space, average over the last day of a 9-day run (MiB)

| Kind of actor | Before | PITR 1 day, all snapshots | **PITR off** |
|---|---:|---:|---:|
| 4.5 MiB, saved every 30 s | 779 | 163 | **3** |
| 4.5 MiB, 60 saves an hour | 213 | 45 | **3** |
| 0.9 MiB, saved every 10 min | 6 | 2 | **1** |
| 87 MiB, saved every 5 min | 447 | 145 | **49** |

Stored snapshots are compressed, so they can be smaller than the database. The first actor had 728 MiB after 8 days, just after a cleanup, and 779 MiB on average on day 9.

A 4.9 MiB actor with **one save a second** has 9,022 MiB (8.8 GiB) after one day with the old design, 8,860 MiB if only a daily cleanup deletes files, and **3.3 MiB** with PITR off.

For the actor that saves every 30 seconds, the monthly R2 price falls from $0.92 to $0.51. Nearly all of it is writes: PITR
off skips a small file that is written after each save only for history. Saving is as fast as before (typically 21 ms, both before and after).

### Work that is not done any more

With PITR off, cleaning one actor after use takes 2 writes or lists and 1 or 2 reads. This is about $10 for a million actors on R2, and nothing for actors that are not used. With PITR on, it is 3 writes or lists and
about 3 reads, about $15. It can be twice as much if the actor is still open when its reminder is due.

| Actors used each day (with a new snapshot) | Cleaning on R2, a day, PITR off |
|---:|---:|
| 10,000 | $0.10 |
| 100,000 | $1 |
| 1,000,000 | $10 |

Before, one pass over 300 million actors cost about $110, whether they were used or not. The daily alarm check cost about the same again, if all of them can have alarms.

All numbers come from a simulation or a calculation, not from a real bucket. More of them are in [appendix B](#appendix-b-more-measurements).

## 8. Upgrading

Before v0.1, `godo` does not promise that a new version can read what an old one stored. So there is no code for the change:

- **Stop all nodes, then start the new version.** This is necessary: an old node refuses only the pointers of actors with history.
  With the default setting it can still take over an actor, and then no reminder for cleaning is written.
- **Actors keep their newest version,** but not the history made so far. To have history from now on, set `PITR_WINDOW_DAYS`.
- **An actor that is never used again has no reminder for cleaning,** so its old files stay. They only cost space.

## 9. What is still open

- **No real bucket yet.** This is the largest gap, and layer 5 closes it.
- **The TLA+ specification describes the rules, not the code.** Tests connect the two, but do not prove that they are the same.
- **Large actors gain less.** The large actor (58 MiB stored) starts in 1.3 s instead of 2.1 s on S3, because one big file takes most of the time.
- **A few files can stay after a crash,** if nobody ever uses this actor again: a change that was uploaded just before the node died, or an upload that arrives after its reminder was used, at least an hour late.
- **The seven kinds of actors are our own test programs.** Real ones may differ.

## Appendix A: Details for implementers

### Names in the code

| In this document | In the code and in the bucket |
|---|---|
| Save | Commit, or batch |
| Pointer | `leader.json`, also called the manifest |
| Snapshot | `snapshot/….ltx` |
| A snapshot's note about the one before it | `snapshot/….idx` |
| Change | Inside `leader.json` if small, `log/….ltx` if large. Up to 32 small ones are moved to a `seg/….seg` file when `leader.json` is full (64 KiB or 32 changes). |
| Reminder for an alarm | `meta/alarms/<list>/<time>/…`, called a hint. It does not change. |
| Reminder for cleaning | `meta/cleanup/<list>/<time>/<namespace>/<id>`. |
| List of reminders | Alarm shard |
| The small file written only for history | `….ack`, with the time of a save. Written 2 s after the last save. |
| "Accepts a new pointer only if nobody changed it" | Conditional PUT (compare-and-swap) |

### Real rules behind the simple example

- **When a snapshot is made:** when the current snapshot and the files after it reach 32 (or one per MiB for larger databases), or the changes are as large as
  the snapshot (at least 1 MiB), or after 352 saves or 176 MiB of changes.
- **When it is put in use:** by the next save, when the owner releases the actor, or at once at the hard limit of 512 saves or 240 MiB of changes.
- **Which snapshot is kept:** the rule of [section 4.2](#42-pitr-on-all-changes-few-snapshots). One is also kept before the changes pass 240 MiB or
  about 32,000 saves, so going back never needs more than that.
- **Reading at the same time:** at most 16 files at once.

### New fields

| File | Field | Meaning |
|---|---|---|
| `leader.json` | `history` | The window of this actor: `keep_s`, and if needed `from_s`, `old_keep_s` and `old_until_s`, all in seconds. 15 to 90 bytes. Missing means no history. |
| `.idx` | `base` | The kept snapshot from which the saves before this snapshot can be restored. Missing if it is the snapshot before this one. |
| `.idx` | `changes` | Bytes of changes since that one |
| `.seg` | `earlier` | All earlier `seg` files since the snapshot. This is the list in "change 11" of [section 4.3](#43-faster-start-on-another-node). |

### How deleting works in detail

- **The list of the owner.** Every upload adds a name. Taking over an actor adds the names of the files that were read, so files of earlier
  owners are deleted too. There is at most one name for each uploaded file since the snapshot.
- **The queue.** Each node has one queue of 16,384 names and 8 workers, enough for about 400 actors with one save a second. If it is full or a delete fails, the
  name is dropped and the next cleanup of this actor deletes the file.
- **The cleanup** with PITR off keeps the snapshot in use and what follows it. With PITR on, it uses the window, and keeps the `base` of the snapshot in use while the actor has an owner.
  It deletes a snapshot inside the window only if `base` replaces it. It must look at the clock **before** it reads the pointer.
- **An old snapshot in use:** if the snapshot in use is itself older than the window, the owner takes it as the `base` of the next one.
- **The window of an actor** is set in the write that takes over the actor, and nowhere else. Every older save was made before this write, and every save of the new owner after it. A node that cleans never changes it.
- **Turning PITR on later:** the chain of `.idx` files ends early. The cleanup must accept this, and delete no history by age until a newer snapshot is old enough.

### How reminders work in detail

- **When cleaning is due:** now + window + the largest clock error + 1 hour, rounded up to the next midnight (UTC). So an actor gets at most one new reminder a day, however often it is saved.
  A second one for the same day has the same name and is skipped.
- **The limit for an upload** is 30 minutes, with reading it back. The largest snapshot (1.1 GiB) needs about 4 minutes at 10 MiB/s. An upload that takes longer is stopped and tried again.
- **Written by:** the owner before each snapshot upload, if it has not already written this name; deleting an actor, before it is marked as deleted; the cleanup, when something is left.
- **Read:** every hour, one list request for each list.
- **Permissions:** the nodes need permission to read, list, write and delete in `meta/cleanup/`. Without permission to write, no snapshot is made, and the actor refuses saves after about 512.
- **Removing a dead owner:** with a normal conditional write of the pointer, after the lease has run out. A node that has not watched this owner before looks twice, so the cleaning can end one day later.
- **Alarm timers:** for alarms due within 5 min 30 s, set when a save is confirmed, after a take-over, and from the list. At most 100,000 timers and 64 deliveries at a time for each node. What does not fit is found
  by the next list. A failed delivery is tried again after 5 s.
- **Outdated alarm reminders** are deleted by the owner right after the save. One that it misses is deleted when it is due. This needs no extra pass.
- **Settings that are gone:** `ALARM_REPAIR_INTERVAL_S` and `ALARM_SHARDS`. They reduced requests that are no longer made.

### Vision check

- **No weaker promise** about confirmed saves, and no new service.
- **One conflict:** principle 8 asks for upgrades without a stop, and for a way to keep old data. We leave both out on purpose, because nothing is promised before v0.1 ([section 8](#8-upgrading)).
- **Cost:** one tiny write for each actor and day with a new snapshot, in place of a daily pass over all actors. With PITR on, one more read for each snapshot.
- **Smallest design:** one new setting and two fewer old ones, one queue with a limit, one new kind of tiny file. An earlier setting `PITR_ENABLED` was removed when history was always on;
  this brings a choice back.
- **Left out on purpose:** merged changes, reading a large snapshot in parts, one recovery point per hour, a window for each kind of actor.

## Appendix B: More measurements

These numbers, and those of sections 3.7, 6 and 7, were measured once while we designed this, partly with a prototype. The programs are not in the repository. The actors remove old request keys after an hour (`IdempotencyWindow`), so each save stores more than it would without this
setting (see "Databases that change all the time").

### Seven kinds of actors

We wrote seven small test programs, recorded their saves, and replayed them. Times include transfer and CPU. "S3" and "R2" are simulated request times.

| Actor | Snapshot | Start on S3 | Start on R2 | Space, 7 days | Space, off |
|---|---:|---:|---:|---:|---:|
| Shopping cart, 30 saves a day | 0.05 MiB | 358 → 149 ms | 1.3 → 0.6 s | 1.5 → 1.5 MiB | 0.5 MiB |
| Chat room, 750 a day | 4.6 MiB | 573 → 179 ms | 2.1 → 0.7 s | 246 → 115 MiB | 4.7 MiB |
| AI agent, 450 a day | 17.5 MiB | 759 → 287 ms | 2.6 → 0.8 s | 457 → 102 MiB | 13.6 MiB |
| Document, 1,200 saves of 50 KB a day | 1.9 MiB | 386 → 142 ms | 1.4 → 0.6 s | 1,856 → 1,092 MiB | 2.1 MiB |
| Counter, 1 a second¹ | 0.3 MiB | 485 → 159 ms | 1.8 → 0.6 s | 2,666 → 2,132 MiB | 0.8 MiB |
| Table, 1 every 30 s | 2.9 MiB | 631 → 182 ms | 2.3 → 0.7 s | 748 → 333 MiB | 3.8 MiB |
| Large, 1 every 10 min | 58 MiB | 2.1 → 1.3 s | 5.3 → 2.1 s | 642 → 184 MiB | 59 MiB |

¹ Recorded for 2 days, with a window of 1 day.

### Starting an actor, measured on the real code

60 starts for each row. Request times only: a typical read takes 25 ms on S3 and 85 ms on R2.

| Database | Store | Typical, before | Typical, now | Slowest 5%, before | Slowest 5%, now |
|---|---|---:|---:|---:|---:|
| 0.9 MiB | S3 | 488 ms | 152 ms | 933 ms | 218 ms |
| 4.6 MiB | S3 | 454 ms | 144 ms | 912 ms | 231 ms |
| 18 MiB | S3 | 547 ms | 165 ms | 916 ms | 226 ms |
| 0.9 MiB | R2 | 1,556 ms | 661 ms | 3,913 ms | 1,060 ms |
| 4.6 MiB | R2 | 2,354 ms | 692 ms | 3,613 ms | 1,046 ms |
| 18 MiB | R2 | 2,369 ms | 728 ms | 3,784 ms | 1,165 ms |

### Going back in time

The actor with a save every 30 seconds, with 8 days of saves:

| | Before | Now |
|---|---:|---:|
| Snapshots left | about 180 | 19 |
| Space | 728 MiB | 357 MiB |
| Files read to go back 2.5 hours | 170 (14 MiB) | 386 (23 MiB) |

The slowest case we saw read 912 files instead of 726. One after another, this would take about 25 s on S3 and 80 s on R2. The final code reads most files at the same time, so it is faster.

### Writes and R2 price

| Kind of actor | Writes in 9 days, before | PITR off | R2 a month, before | PITR off |
|---|---:|---:|---:|---:|
| Every 30 s | 59,479 | 33,562 | $0.92 | $0.51 |
| 60 an hour, in one burst | 15,173 | 14,952 | $0.234 | $0.227 |
| Every 5 min, 87 MiB | 5,960 | 3,268 | $0.097 | $0.051 |
| Every 10 min | 2,675 | 1,377 | $0.041 | $0.021 |

Deletes are free on S3, R2 and Azure.

### Other values for the "which snapshot is kept" rule

| Value | Default | Tried | Space, share of before |
|---|---|---|---|
| Changes for each kept snapshot | 2 × its size | 1 to 4 × | 48–51% |
| Smallest amount of changes | 16 MiB | 4 to 64 MiB | 47–51% |
| Or this much time | 1 day | Never, 1 day, 7 days | 48–52% |

### Alarms

Three nodes, 300 alarms due within 40 minutes, simulated clock:

| | Before | Now |
|---|---:|---:|
| Typical delay | 2.2 s | 0 s |
| Worst delay | 5.0 s | 0 s |
| Worst delay when a node stops | 5.0 s | 0 s |
| Worst delay when a node crashes | 28.8 s | 26.8 s |
| List requests on a quiet day | 276,497 | 4,608 |
| Alarms lost, or run twice | 0 | 0 |

### Databases that change all the time

One save every 10 seconds for 9 days:

| What the saves do | Database | PITR off | 7 days, before | 7 days, now |
|---|---:|---:|---:|---:|
| Update the same 2,000 rows | 1.1 MiB | 1.1 MiB | 2.1 GiB | 1.3 GiB |
| Add a row and delete the oldest | 4 MiB | 3.2 MiB | 5.9 GiB | 2.1 GiB |
| Add rows, delete old ones every night | 1 to 4 MiB | 3.1 MiB | 4.7 GiB | 1.7 GiB |

With PITR off, the space follows the size of the database, whatever the saves do.

**One save is larger than the row it changes.** An update of a 400-byte row stores about 7 KiB. About half of it are the tables in which `godo` remembers request keys, so that a request that is sent twice is
applied once. If old keys are removed after some time (`IdempotencyWindow`), as in all runs here, it is 21 to 25 KiB. This was the same before. Making it smaller would be a separate change.

### Export while the owner deletes

A 20 MiB actor, 40 exports for each row. An export that fails starts again, up to 3 tries.

| Saves | Connection | Failed on one try | Failed after 3 tries |
|---|---|---:|---:|
| 1 a second | 2 to 100 MiB/s | 2–12% | 0 of 40 |
| 10 a second | 100 MiB/s | 10% | 0 of 40 |
| 10 a second | 10 MiB/s | 33% | 0 of 40 |
| 10 a second | 2 MiB/s | 86% | **25 of 40** |

For the last case, turn PITR on before exporting.

## Appendix C: Run it yourself

All stories, in 16 parts that can run side by side (`0/16` to `15/16`), and the other checks:

```sh
EVERY_FAILURE=0/16 CGO_ENABLED=1 go test ./durable -run 'TestEveryFailure$' -v -timeout 2h
CGO_ENABLED=1 go test ./durable -run 'TestDamagedObjects|TestHistoryRule' -v
```

The specification: [second document, section 8](pitr-window-algorithms.md#8-run-it-yourself).

Prices: [Amazon S3](https://aws.amazon.com/s3/pricing/), [Cloudflare R2](https://developers.cloudflare.com/r2/pricing/),
[Azure Blob Storage](https://azure.microsoft.com/pricing/details/storage/blobs/).
