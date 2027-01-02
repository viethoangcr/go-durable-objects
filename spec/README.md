# The rules for keeping and deleting files, checked by a computer

`godo` deletes files from the bucket, and the bucket has no undo. Several nodes work on the same bucket, each step can be
late, and any node can stop at any moment. A wrong order of two correct steps can lose data, and a normal test will
almost never run into that order.

So the rules are also written in **TLA+**, a language for describing such systems precisely. A program then tries
**every** order of the steps and looks for one that breaks a promise.

## What is here

| File | What it is |
|---|---|
| [`Files.tla`](Files.tla) | The nodes, the cleaning node, the pointer (`leader.json`), the files, and deletes that arrive late or never |
| [`WindowRule.tla`](WindowRule.tla) | The four numbers that say how long an actor keeps old saves |
| `Files*.cfg`, [`large/`](large) | How long the stories are that TLC tries: how many saves, nodes, and so on |
| [`mistakes/`](mistakes) | The same rules with one mistake each. The checker must find every one. |
| [`WindowProof.tla`](WindowProof.tla), [`FilesProof.tla`](FilesProof.tla) | The same rules for any number of steps, for Apalache |

These promises are checked after every step:

- **F1:** the newest version can be opened.
- **F2:** every save that is still promised can be restored. The promise is the longest setting that covered the save while
  it was still promised. The specification keeps it in a list of its own, so the rule is not compared with itself.
- **F3:** both stay true when the deletes arrive that are on their way, in any order.
- **F4:** the four numbers in the pointer cover every promise.

`WindowProof.tla` also shows **F4b:** what was too old when the cleaning node wrote the pointer stays too old. It proves this
and F4 for any number of saves.

## Run it

You need Docker, 4 CPUs and 6 GB of free memory. The first run downloads about 250 MB.

```sh
./scripts/spec.sh                                     # everything below except "large", about 35 minutes
./scripts/spec.sh stories                             # short stories and planted mistakes, about 30 minutes
./scripts/spec.sh Files.cfg                           # one configuration, and all that TLC says
./scripts/spec.sh large                               # longer stories and a larger proof, about 1.5 hours
```

On GitHub, `./scripts/test-github.sh spec.yml` runs the parts side by side for your pushed branch. It does not run for pull requests.

Two programs do the work:

- **TLC** tries every order of steps, in short stories: two nodes, one cleaning node, up to 4 saves, 2 more snapshots, and
  2 changes of the owner. `FilesThreeOwners.cfg` has 3 changes of the owner and one node.
- **Apalache** covers **any number of steps**, with any times and settings. It starts from every situation that fits a
  list of facts (`Situation`), does one step, and shows that the list is still true. The size still has a limit: two
  nodes, one cleaning node, and in total 3 saves, 2 more snapshots and 2 changes of the owner (`large`: 4, 3 and 3). For the window rule
  alone there is no limit.

## Read a story that goes wrong

Look at a planted mistake. Here the cleaning node forgets that the owner may still need the older snapshot:

```sh
./scripts/spec.sh mistakes/cleaner-forgets-base.cfg
```

TLC prints `Invariant DeletesAreHarmless is violated`, and then the shortest story, one `State` for each step. The name
after the number is the action in `Files.tla`. Below it are all variables after this step. Read only the names first, and then
what changed in `pointer`, `deletes` and `cleaner`. In short, this story is:

1. `Save`: snapshot 1 comes into use. It contains save 2, and its base is snapshot 0.
2. `StartSnapshot(n1,0)`: the owner uploads snapshot 2. Its note says "history before me starts at snapshot 0".
3. `CleanerReads`: the cleaning node sees that snapshot 1 is in use, and old enough.
4. `UseSnapshot`: snapshot 2 replaces snapshot 1. The owner deletes snapshot 1, because history starts at snapshot 0.
5. `CleanerDeletes`: the cleaning node deletes everything before snapshot 1, also snapshot 0.

Now both are gone, and save 3 cannot be restored.

If this happens with the real rules, the rules are wrong, or the specification is. Find out which before you change one.

Apalache prints only two situations, before and after one step. If no story can reach the first one, then a fact is missing in
`Situation`, and the rules can still be right.

## When to change it

**Change the specification first** when you change which files are kept or deleted, when that is decided, or in which order
requests are sent. Then run it, and then change the code. If you add a rule, also add a mistake that leaves it out.

Nothing connects the specification to the code. This table does, so keep it up to date:

| In `Files.tla` | In `durable/` |
|---|---|
| `ReadPointer`, `TakeOver` | `claim` in `publisher.go`: read the pointer, then the clock, then one write |
| `UploadChange` | `stageBatch` in `journal_publish.go` |
| `UploadPack` | `sealEntries` in `journal.go`, in the background from `startPreSeal` or during a save from `place` |
| `ThrowPackAway` | `discardPreparedSeg` in `journal_publish.go` |
| `Save` | `commitBatch` in `journal_publish.go`. A lost answer is handled in `publishLocked`. |
| `UseSnapshot` | `compact` in `compact.go`, with `install` |
| `Release` | `release` in `publisher.go`, or `publishLocked` with `release`, which saves and releases in one write |
| `StartSnapshot` | The first half of `compact`, which writes the note (`snapshotLink`). `historyBase` in `sparse.go` chooses the base. |
| `FinishSnapshot` | `stage` in `compact.go` |
| `pack` in `Write` | `place` in `journal_publish.go` puts the segment into the pointer. `packed` deletes the files that it took in. |
| `Replaced` | `deleteOlder` in `replaced.go`: what the owner deletes after one of these writes |
| `CleanerReads`, `CleanerWrites`, `CleanerDeletes` | `collect` in `retention.go`. It writes to remove a dead owner, or, if nobody owns an actor with history, before it deletes. |
| `FirstNeeded` | `floor` in `retention.go`. What is before it, or was never used, is in `collectable`. `collect` also deletes other copies of the snapshot in use. |
| `DeleteArrives` | A delete request reaches the bucket |
| `ChangeSetting`, `Window`, `Begins` | `apply`, `window` and `starts` in `window.go`: the window in `leader.json`. The cleaning node uses `cutoff`. |

In six places the code is more careful than the specification. It deletes less, or the same later, so the promises still hold:

- The owner does not look at the clock before the write, but uses the time of its last save, which is earlier. If there was no
  history at that time, there is none at the write either, because without a new setting history can only end.
- If the cleaning node cannot write the pointer, it deletes no history.
- The cleaning node also keeps what its own setting asks for, and waits a little longer because clocks differ.
- It does not use `from`, so it keeps some saves longer than promised.
- It deletes an unneeded snapshot only if the base of the next one is there.
- A pack does not take in every change: a large one, or one from an earlier owner, keeps its own file.

## Each rule is needed

| Without this rule | File in `mistakes/` |
|---|---|
| Delete a snapshot only after the next one is in use | `delete-before-use` |
| If the answer to a write is lost, delete nothing | `delete-after-lost-reply` |
| Delete the file of a change only after the pointer names the pack that has it | `delete-before-pack` |
| If the answer to a write is lost, keep the pack that it named | `delete-pack-after-lost-reply` |
| The cleaning node keeps what the owner has uploaded and not used yet | `cleaner-deletes-unused` |
| While somebody can still choose the base of the snapshot in use, the cleaning node keeps it | `cleaner-forgets-base` |
| History before a new snapshot never starts at the base of one that is older than the window | `owner-chooses-old-base` |
| The cleaning node looks at the clock first, and then at the pointer | `cleaner-clock-last` |
| A new owner looks at the pointer first, and then at the clock | `new-owner-clock-first` |
| The cleaning node writes the pointer before it deletes that base | `cleaner-does-not-write-first` |
| The owner looks at the clock before it writes the pointer, and not after it | `owner-clock-after-write` |
| The pointer remembers where history begins (`from`) | `forget-from` |
| A shorter window does not count for older saves (`old`, `until`) | `shorter-window-at-once` |

Two of them are easy to miss, and the checker found them:

- **The cleaning node writes first.** A node that takes over reads the pointer and the clock, and writes a little later. If the
  cleaning node looks at the pointer in between, it sees no owner, although one is on its way with an older time. Then the two
  disagree about what is too old. After a write by the cleaning node, the write of the other node fails. An actor that has
  had no history since its setting became 0 does not need this, and neither does an actor without an older base to delete.
- **The owner looks at the clock before the write.** Otherwise it can find that history has just ended, while the next owner has
  looked a moment earlier and made history longer.

One check is **not** needed: the owner does not have to look whether the base is still there before the replaced snapshot is deleted,
or before the base is chosen.

## Why TLA+

Our risk is the order of steps of several nodes on shared storage. This is what TLA+ describes.

- TLC needs no proofs, and prints the story that goes wrong.
- Apalache extends this to any number of steps.
- It is widely used for this kind of system, for example [at Amazon](https://cacm.acm.org/practice/systems-correctness-practices-at-amazon-web-services).

| Other option | Why not |
|---|---|
| Lean 4 with [Veil](https://lean-lang.org/use-cases/veil/) | Tries stories and proves in one tool, but it is younger, needs the Lean tools, and an expert when the automatic proof stops |
| P | Made for programs that send messages to each other. Ours share only a bucket. |
| Dafny, or a full proof | The code would have to be written again. IronFleet took [about 3.7 person-years](https://www.andrew.cmu.edu/user/bparno/papers/ironfleet.pdf). |
| Our own model in Go | It missed two mistakes, only we know it, and it covers short stories only |

## What this does not show

- **That the code follows these rules.** The tests that run the code with a failure at every step check that. A specification can
  look right and still not match the code, above all if an AI wrote it: in [one study](https://arxiv.org/pdf/2606.05792), most
  specifications by language models did not even pass the checker. This is why the table of places in the code and the planted
  mistakes exist.
- **That the bucket works as expected:** only one of two writes to the same version of the pointer succeeds, and a read
  sees the last write.
- **Anything beyond the sizes above**, for example four nodes at once or two cleaning nodes for one actor.

Left out on purpose:

- Reminders for alarms and for cleaning (F5 and F6 of the design), and whether cleaning happens in time.
- Deleting an actor and creating it again.
- Clocks that disagree. All nodes share one clock here. Only the cleaning node may be behind.
- Damaged files.
