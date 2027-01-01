# The algorithms behind the history window, and why they are safe

> **Status:** Built, in pull requests [212](https://github.com/viethoangcr/go-durable-objects/pull/212) to [219](https://github.com/viethoangcr/go-durable-objects/pull/219) · 2027-01-01
>
> **Belongs to:** [Choose how much history to keep, and keep none by default](pitr-window.md)

## 1. In short

The [design](pitr-window.md) says *what* we built and why. This document says exactly *how* each step works, and *why* it cannot lose data.

It has three parts:

1. **Pictures and short programs** of the five algorithms: owning an actor, the window, snapshots, cleaning, alarms.
2. **A proof.** We list six facts that must always be true, and show that no step can break them. This proof is written by hand.
3. **A check by computer** of the same facts, with a specification in TLA+, a language made for this, and why we chose it.

**What the proof is worth.** It shows that the *idea* is right, if the bucket behaves as described in [section 2](#2-what-we-rely-on). It does not show that the *code* follows the
idea. For that we have tests that run the code with a failure at every step ([design, section 5](pitr-window.md#5-how-we-make-sure-no-data-is-lost)).

The words are those of the design: a **save** is one successful write, a **change** is what it changed, a **snapshot** is a full copy, the **pointer** is the small file
`leader.json`, and a **reminder** is a tiny file that says "look at this actor at this time".

## 2. What we rely on

If one of these is wrong, the proof is worth nothing. So these are the points to test on a real bucket.

| | We rely on this | Who gives it |
|---|---|---|
| **A1** | If two nodes replace the same version of the pointer, only one succeeds | The bucket (conditional write) |
| **A2** | After a successful write or delete, every read sees it | The bucket |
| **A3** | A stored file does not change by itself. A snapshot is checked after the upload, and again before the cleaning node deletes what came before it. | The bucket |
| **A4** | A file name is never used for two different files. Names contain a random number of 128 bits. (Only reminders for cleaning do not, see 4.5.) | `godo` |
| **A5** | The clocks of the nodes differ by less than a known limit | The operator |

We do **not** rely on a request being fast, on requests arriving in order, or on a node noticing that it is dead. A delete can arrive a week late, or never.

## 3. The algorithms

### 3.1 Who owns an actor

```mermaid
stateDiagram-v2
    [*] --> Owned: first use
    Free --> Owned: a node writes its name
    Owned --> Owned: save
    Owned --> Free: the owner lets go
    Owned --> Free: the owner is dead, and a cleaning node removes its name
    Owned --> Owned: the owner is dead, and another node writes its name
    Free --> Free: a cleaning node writes the pointer again
```

Every arrow is **one** conditional write of the pointer. This is the most important fact of the whole design: by A1 these writes happen one after another, so there is always exactly one
newest pointer. A node that lost the actor still knows only the old version, so its next write fails.

Each take-over also adds 1 to a number in the pointer, and the names of all files that the owner uploads contain this number. So everybody can see which files came from an earlier owner.

```text
take_over(actor):
    p = read pointer
    stop if the owner in p is alive
    p.owner = me
    t = the later of now and the time of the newest save       # my clock may be behind
    p.history = change_setting(p.history, my setting, t)       # section 3.2
    write p, only if nobody changed the pointer                # one write for all of it

save(change):
    if the change is large: upload it under a new name
    p = my copy of the pointer + this change
    if a new snapshot is ready: p.snapshot = the new one       # section 3.3
    write p, only if nobody changed the pointer
        success      -> tell the caller "saved"
        refused      -> I am not the owner any more: stop
        no reply     -> read the pointer to find out.
                        Until I know: do not say "saved", and delete nothing.
```

### 3.2 The window of one actor

Each actor remembers in its pointer **what it has promised**. It needs four numbers:

| Number | Meaning |
|---|---|
| `keep` | The window for new saves: the setting of the last owner |
| `from` | History begins here. What is older may already be gone. |
| `old` | A longer window from before, which still counts for older saves |
| `until` | The day on which the last promise of `old` ends |

```mermaid
stateDiagram-v2
    One: one window (keep)
    Two: two windows (keep, and old until a day)
    [*] --> One
    One --> One: a longer setting. It counts at once.
    One --> Two: a shorter setting
    Two --> Two: another setting
    Two --> One: the day has come, or the new setting is long enough
```

```text
window(h, t):                                # how many days back we keep at time t
    if t <= h.until: return the longer of h.keep and h.old
    return h.keep

begins(h, t):                                # the first moment that can be restored
    return the later of h.from and t - window(h, t)

change_setting(h, new, now):
    w = window(h, now)
    if now > h.until:  h.old, h.until = none
    if new > w:        h.from  = the later of h.from and now - w      # days before this may be gone
    if new < h.keep:   h.old   = the longer of h.old and h.keep       # older saves keep their promise
                       h.until = the later of h.until and now + h.keep
    h.keep = new
    if h.old <= new:   h.old, h.until = none                          # not needed any more
    return h
```

**Why only when a node takes over?** A node reads its setting once, when it starts, and then it must take over every actor that it wants to use. So this is the only moment at which the
setting of an actor can change, and it costs no extra request.

**Example.** `cart` is saved once a day. On day 20, just after the save of that day, the window changes.

| Day | From 7 to 10 days | From 7 to 3 days |
|---:|---|---|
| 19 | Back to day 12 | Back to day 12 |
| 20 | Back to day 13 | Back to day 13 |
| 21 | Back to day 13 | Back to day 14 |
| 23 | Back to day 13: **the full 10 days** | Back to day 16 |
| 26 | Back to day 16 | Back to day 19 |
| 27 | Back to day 17 | Back to day 20 |
| 28 | Back to day 18 | Back to day 25: **3 days from now on** |

- **Longer:** nothing more is deleted until there are 10 days, which takes 10 − 7 = **3 days**. No code waits for this. It follows from the numbers.
- **Shorter:** save 20 was made when the setting said 7 days, so it stays until the end of its 7 days, on day 27. Then the short window counts. This takes **7 days**, the length of the old window.

**What if the setting becomes shorter twice?** Then `old` and `until` take the larger value of both. Some saves stay a little longer than promised, and none goes earlier. In exchange, there
are always four numbers, never a list that grows.

### 3.3 The life of a snapshot

```mermaid
stateDiagram-v2
    Up: being uploaded
    Ready: ready
    Use: in use
    Hist: history
    Gone: deleted
    [*] --> Up: first write a reminder
    Up --> Ready: read back, and correct
    Ready --> Use: a pointer write succeeds
    Use --> Hist: replaced, and history starts from it
    Use --> Gone: replaced, and not needed
    Hist --> Gone: older than the window
    Up --> Gone: the owner lost the actor
    Ready --> Gone: the owner lost the actor
    Up --> Gone: the upload failed
```

No arrow leads back to "in use". Once a snapshot is replaced, it can never be used for the newest version again.

```text
make_snapshot():
    c = the snapshot in use
    base = choose_base(c)
    write a reminder, if this actor has none for that day      # before there is anything to clean
    upload the snapshot, with a note: "history before me starts at <base>"
    read it back and compare                                   # at most 30 minutes for all of this
    it is ready: the next save puts it in use, or the release,
    or a write of its own if there are too many changes

choose_base(c):                                                # where does history start?
    if the window is 0, or c is not newer than begins(now):  return c
    b = the base in the note of c
    if there are enough changes since b: return c              # c becomes a kept snapshot
    return b                                                   # c is not needed after this

after the pointer write that replaced c:
    if the window is 0:         delete c and everything before the new snapshot
    else if base is not c:      delete c (its note stays)
    "the window" is the one at the time of the last save, so from before the write,
    minus the largest clock error
    if the reply was lost:      delete nothing
    it deletes only files whose names it remembers; the cleaning node finds the rest
```

So each snapshot has a **base**: the snapshot from which the saves before it can be restored. The base is either the snapshot before it, or the base of that one.

### 3.4 Cleaning

```mermaid
stateDiagram-v2
    Wait: waiting
    Due: due
    Gone: deleted
    [*] --> Wait: an owner is about to upload a snapshot
    Wait --> Due: its day has come
    Due --> Due: the node may not write any more. Another node tries.
    Due --> Gone: cleaning failed. First write a reminder for another day.
    Due --> Gone: something is left. First write the next reminder.
    Due --> Gone: nothing is left
```

```text
clean(actor):                                                  # its reminder is due
    t = now - the largest clock error                          # look at the clock first...
    p = read pointer                                           # ...then at the pointer
    if the owner in p is dead: remove its name from the pointer                # older take-overs now fail
    else if p has no owner, the actor has history, and there is something to delete:
        write the pointer again                                                # the same
    limit = first_needed(p, t)
    read the snapshot at limit and compare it. If it is wrong: delete nothing before it
    for each file of the actor, from a list request:
        delete it if it is before limit
        delete a snapshot after limit, if the next one names an older base, and that is there
        delete it if it was uploaded by an earlier owner and never used
        delete it if it is another copy of the snapshot in use
    if anything is left that the newest version does not need:
        write the next reminder
    delete this reminder
    if a step fails: stop, write a reminder for another day, and delete this one

first_needed(p, t):
    c = the snapshot in use
    if the window is 0, and no older promise is noted:  return c
    s = the newest snapshot that is not newer than begins(t)
    if there is none, or a note is missing: return the very beginning
    if s is not c:                         return the base of the snapshot after s
    if the actor has an owner, and the base of c is there:
                                           return the base of c      # the owner may choose it
    return c
```

"The window" is that of the actor, or the setting of the cleaning node if that is longer.

### 3.5 Alarms

```mermaid
stateDiagram-v2
    Set: reminder written
    Saved: saved
    Timer: a timer is set
    Ring: ringing
    [*] --> Set: the actor asks for an alarm
    Set --> Saved: the pointer names it
    Saved --> Timer: due in about 5 minutes
    Timer --> Ring: due
    Ring --> [*]: done, and the pointer does not name it any more
    Ring --> Timer: it failed. Try again.
    Timer --> Saved: the node died. Another node reads the list.
```

```text
set_alarm(time):
    write a reminder. It contains the version of the pointer that I am about to replace.
    save, with the name of the reminder in the pointer

when a reminder is due:
    if I own the actor and my copy of the pointer names this reminder: ring
    else read the pointer:
        it names this reminder                   -> ring
        it is the version in the reminder        -> the save may still succeed: look again later
        else                                     -> nobody wants this alarm: delete the reminder
```

Two rings at the same time are harmless, because the actor checks in its own database whether the alarm is already done. After a crash the alarm can run again, so what it does outside the actor must
be safe to repeat.

### 3.6 Opening and going back

```text
open the newest version:
    take the snapshot in use, and apply the changes after it

go back to save n:
    r = the snapshot in use;  start = r
    while n is before r:
        read the note of r
        start = the base in the note;  r = the snapshot before r
    take start, and apply the changes up to n
```

## 4. Why it is safe

### 4.1 Six facts that are always true

"Promised" means: some setting covered this save, and that time is not over yet.

| | Always true |
|---|---|
| **F1** | The snapshot in use and all changes after it are there. |
| **F2** | For every promised save, its start snapshot and all changes from there are there. |
| **F3** | A delete that is still on its way only names files that F1 and F2 do not need, now or later. |
| **F4** | Every promised save is newer than `begins(now)`. |
| **F5** | If the pointer names an alarm, its reminder is there. |
| **F6** | While a snapshot is being uploaded, or a file that it replaced is left, there is a reminder. |

F1 means that no confirmed save is lost: a caller hears "saved" only after the pointer names the save. F2 is the promise of point-in-time recovery.

The method is always the same: the facts are true for a new actor, and **each single step keeps them true**. Then they are true forever, for every order of steps, any number of nodes, and a crash
at any moment, because a crash only means that the next step does not come.

### 4.2 The window keeps its promises (F4)

**Time passes.** Nothing to show: a promise of `k` days for a save at time `s` ends at `s + k`, and until then `window` is at least `k`.

**The setting changes at time T,** from `keep` to `new`. Look at a save that is still promised.

- *The new setting is longer.* `window` does not get smaller. `from` may move to `T − w`, where `w` is the window until now. The save was promised at T, so by F4 it is newer than that.
- *The new setting is shorter.* The save was covered by one of two numbers. If it was `keep`, its promise ends before `T + keep`, and until then `old` is at least `keep`. If it was `old`, then `old` and `until`
  did not get smaller.
- *A promise can also grow.* If a save is still there and the new setting is longer, it now gets the new setting. `keep` covers this, and `from` is older than the save.

**A new save** is made after the take-over that set `keep`, so it is newer than `from`, and covered by `keep`. (The code counts whole seconds and rounds the time of the take-over up. The allowance for clocks covers this.) ∎

**Fact F4b: `begins` never goes back.** When time passes, `t − window` only grows. When the setting gets longer, `from` holds the old value. When it gets shorter, `old` keeps the window as it was. This needs times that
only go up from one write of the pointer to the next, so the cleaning node writes the pointer too (4.4). ∎

We need this fact below: **what was once too old stays too old.** It is the reason for the number `from`.

### 4.3 The base never goes back

A new snapshot takes as base either the snapshot in use, or the base of that one. Both are at least as new as the base of the snapshot in use. So along the life of an actor, the base
only moves forward. ∎

One more consequence: a snapshot that is deleted because its successor has an older base **is nobody's base**. Later snapshots start at that successor, at its base, or at something newer, and none of these is the deleted one. Earlier ones have older bases. ∎

### 4.4 No delete hits a file that is needed (F1, F2, F3)

Names are never used twice (A4), and no replaced file comes back. So it is enough to show that a file is not needed *when the delete is decided*, and can never be needed *later*. Then it does not
matter when the delete arrives. There are five kinds.

**1. The owner deletes the replaced snapshot `c`, with PITR on.** The pointer write succeeded, so `c` is not in use (F1). It is nobody's base (4.3), so no promised save starts from it (F2). All changes stay. The cleaning
node may also delete such a snapshot, for the same reason. ∎

**2. The owner deletes everything before the new snapshot, with a window of 0.** Then no save but the newest is promised, by F4. If a later setting turns history on, `from` is set to that moment, so older saves are not
promised again, and `choose_base` starts from the snapshot in use. This needs one more thing: both owners must agree that the time of the second one is later, although
their clocks differ. So the owner does not use its clock, but the time of its last save, which is in the pointer, minus the largest clock error. The next owner reads the pointer after
that write, and uses at least the time of that save, even if its own clock is behind. So F4b holds between the two. ∎

**3. The cleaning node deletes everything before `first_needed`.** Let `s` be the newest snapshot that is not newer than `begins`. By F4, every promised save is newer than `s`, and by F4b this stays so.

- *`s` is not in use.* A promised save is restored with the note of a snapshot after `s`. The first of these has the base `first_needed`, and later ones have the same or a newer one (4.3). So nothing before it is needed.
- *`s` is in use, and the actor has an owner.* The next snapshot will have `s` or the base of `s` as its base. We keep both.
- *`s` is in use, and nobody owns the actor.* Who can make the next snapshot? Not the last owner: its name is gone from the pointer, so its next write fails (A1). Not a node that
  is already taking over: the cleaning node has written the pointer, so the write of that node fails too (A1). Only a node that reads the pointer after this. It sees that `s` is not newer than `begins`, by F4b,
  and chooses `s` itself. So nothing before `s` is needed.

The last point needs two things. The cleaning node looks at the clock **before** it reads the pointer, and it **writes** the pointer before it deletes. Then every later owner sees a later time, and F4b holds between the
two. Our first version of this proof forgot the node that is already taking over. The TLA+ specification found it. ∎

**4. The cleaning node deletes files that were never used.** It does this only for files of an earlier owner, or if nobody owns the actor. The pointer write that would use them can only fail (A1). ∎

**5. The cleaning node deletes another copy of the snapshot in use,** from an upload that failed, or from a node that then lost the actor. A snapshot must contain a later save than the one in use to replace it, so this copy is never used. ∎

**If a reply is lost,** the owner cannot know whether `c` is still in use. It deletes nothing, so there is nothing to show. ∎

### 4.5 Nothing is forgotten (F5, F6)

**Alarms.** The reminder is written before the pointer names it. It is deleted only if the pointer does not name it and cannot do so later: the pointer has changed since the reminder was written, so the
save that wanted it can only fail (A1). ∎

**Cleaning.** Before the upload of a snapshot starts, its reminder is written, and it is due at least an hour later. The upload ends within 30 minutes. So when the reminder is used, the file is in the list. If something is left, the
next reminder is written before this one is deleted. An owner never relies on a reminder that is already being used, because it only writes reminders that are due at least an hour later. ∎

**Two gaps.** An upload that the owner has stopped can still arrive from the network, hours or days later, when its reminder is already used. And a change that was uploaded just before its node died, so that no pointer names it, never had a reminder. Both files
stay until the next snapshot of this actor. They cost a little space. F1 to F5 do not depend on F6.

### 4.6 Each rule is needed

A proof is easier to trust if every part of it has a purpose. So we removed the rules one at a time, and let the computer look for a story that goes wrong.

| Without this | What goes wrong | Found by |
|---|---|---|
| `old` and `until` | A shorter setting deletes saves that were promised for longer | Model and code |
| `until` = now + old window (only the difference instead) | Saves are deleted up to `new` days too early | Code |
| The window in the pointer (each node uses its own setting) | One node with a wrong setting deletes history | Code |
| `from` | History starts from a snapshot for which a delete is on its way | Model and code |
| "Not newer than `begins`: take `c`" in `choose_base` | The same | Model and code |
| "Keep the base of `c` if there is an owner" | Two correct steps delete both start snapshots | Model and code |
| The cleaning node looks at the clock first, then at the pointer | The new owner and the cleaning node disagree about what is old | Model |
| A new owner reads the pointer first, then the clock | The same, with an owner that has just deleted old files | Model |
| The cleaning node writes before it deletes | The same, with a node that is already taking over | Model |
| The owner looks at the clock before its write | The same, with the owner and the next one | Model |
| Delete nothing if the reply was lost | The newest version is lost | Model and code |
| The reminder before the upload, and the limit of 30 minutes | A file that nobody will ever clean | Code |

"Found by model" means the TLA+ specification, or the small model in Go that came before it. "Code" means the test that plays every failure. The rows with only "Model" need a pause at exactly the
wrong moment. Three of them have a small test of their own. For the clock of the cleaning node, only the specification warns us.

## 5. What the computer has checked

We wrote the rules of 3.1 to 3.4 and 3.6 down in **TLA+**, without the reminders, and two programs looked for a story that breaks a promise. The files are in `spec/`, and `spec/README.md` explains them.

| Program | What it does | Result |
|---|---|---|
| **TLC** | Tries **every order** of all steps, in short stories: 2 nodes, 1 cleaning node, 4 saves, 2 more snapshots, 2 changes of the owner (or 1 node and 3 changes). Any delete may arrive late or never. | 6.0 million different situations, and 48 million more in the longer stories of `large`. No promise broken. |
| **Apalache, the window** | Proves F4 and F4b for **any** times and settings, and any number of changes | Proved |
| **Apalache, the files** | Proves F1 to F4 for any number of steps, and any times and settings, with 2 nodes, 1 cleaning node, and at most 3 saves, 2 more snapshots and 2 changes of the owner in total | Proved |
| **Planted mistakes** | The same rules with one of them left out | 11 of 11 found |
| **The Go code of the window** | `TestHistoryRule` compares it with a plain list of all promises, for every sequence of up to 3 changes. `TestHistoryRuleInduction` checks single steps from every possible start. | 4,190,165 comparisons and 287,058 steps, no mistake |

It was worth it. This check found two wrong orders of steps: the cleaning node deleted before it wrote the pointer, and the owner looked at the clock after its write ([section 4.6](#46-each-rule-is-needed)). Our code had both mistakes, and all tests had passed.

Before this, we had a small model in Go, which is not in the repository. It went through 57.8 million situations and found neither mistake, because it treated "read the pointer, look at the clock, write the pointer" as **one** step. In TLA+ they are separate steps.
This is the most important thing to get right in such a model.

## 6. Why TLA+

Our risk is the **order of steps** of several nodes that share only a bucket. TLA+ was made to describe this. It is a language for the idea, not for the code.

- It needs **no proofs by hand**. TLC tries all orders, and when a promise breaks, it prints the shortest story that leads there. Everybody can read this.
- **Apalache** uses the same files and covers any number of steps, for a small number of saves.
- It is the usual choice for this kind of system. For example, [Amazon has used it for its cloud services](https://cacm.acm.org/practice/systems-correctness-practices-at-amazon-web-services).

| Other option | Good at | Why not here |
|---|---|---|
| **Lean 4** | Proofs about anything, checked down to the last step | A person, or an AI, must write each proof, and change it with every change of the design |
| Lean 4 with [Veil](https://lean-lang.org/use-cases/veil/) | Tries stories and proves, in one tool | The best alternative. It is young, and needs an expert when the automatic proof stops. |
| P | Programs that send messages to each other | Our nodes do not talk. They share a bucket. |
| Dafny, or a full proof of the code | Shows that the **code** is right | The code would have to be written again. [IronFleet](https://www.andrew.cmu.edu/user/bparno/papers/ironfleet.pdf) needed about 3.7 person-years for two systems. |
| Quint, FizzBee | The same idea as TLA+, easier to read | Fewer users and examples |
| Our own model in Go | No new language | It missed two mistakes (section 5) |

**The price:** a second description of the rules, which can become wrong when the code changes. Nothing connects the two automatically. So `spec/README.md` has a table of which step is which function, and the rule is: change the
specification first, then the code.

## 7. What this does not prove

- **That the bucket behaves as in section 2.** Only tests with real services can show this.
- **That owners with different clocks agree.** In the TLA+ specification all owners share one clock, and only the cleaning node may be behind. That a difference below the limit of A5 is harmless is shown in 4.4 by hand,
  but not checked by a computer.
- **That the code does what section 3 says.** The tests support this, but do not prove it.
- **That nothing is forgotten (F5, F6).** The specification does not contain reminders. 4.5 shows this by hand, and the tests look for forgotten alarms and files after every step.
- **Deleting an actor.** All its files may go, only the pointer stays, and a new actor with the same name gets new file names. The tests cover this.
- **Files that hold several changes.** They go only when their last change is not needed any more. The tests cover this too.
- **That something happens in time.** We show that nothing wrong happens, not that cleaning or an alarm comes at the right time. The tests measure this.
- **That a node with a wrong clock does no harm.** If a clock is wrong by more than A5 allows, history can be deleted too early, as before. F1 does not use clocks for deleting, so the newest version stays.

## 8. Run it yourself

```sh
# the specification and the planted mistakes, about 10 minutes, needs Docker
./scripts/spec.sh

# longer stories and a larger proof, about 1.5 hours
./scripts/spec.sh large

# the stories without failures, and the rule of 3.2 against its definition
go test ./durable -run 'TestEveryFailure|TestHistoryRule'

# one of 16 parts of all stories
EVERY_FAILURE=0/16 go test ./durable -run TestEveryFailure -timeout 2h
```

On GitHub, start the workflow **Spec** by hand.

Words in the code: `keep`, `from`, `old` and `until` are `keep_s`, `from_s`, `old_keep_s` and `old_until_s` in the field `history` of `leader.json`, in seconds. The largest clock error is one second.

| Section | Files in `durable/` |
|---|---|
| 3.1 | `publisher.go`, `journal_publish.go` |
| 3.2 | `window.go` |
| 3.3 | `compact.go`, `sparse.go`, `replaced.go` |
| 3.4 | `retention.go`, `cleanup.go` |
| 3.5 | `alarm.go`, `alarm_timers.go`, `scanner.go` |
| 3.6 | `restore.go`, `export.go` |
