# How an Actor's Data Works

This guide follows one actor from its first request to its deletion, and shows
what `godo` writes to object storage at each step. You need no knowledge of
`godo` to read it. For setup, settings and limits, see
[Object Storage & Recovery](storage.md).

## The short version

An **actor** is a small, private SQLite database with a name, such as the
shopping cart of one customer. Your code reads and changes it through requests.
A **node** is one running copy of your server. Many nodes can run at once, but
only one of them at a time, the **owner**, works on a given actor. In a cluster, the
other nodes forward requests to it.

> **The bucket is the real copy. Local disk is a cache.**
>
> A **bucket** is a storage space in Cloudflare R2, Amazon S3 or Azure Blob. Each
> file in it is an **object**. A node keeps a working copy of the SQLite file on
> its disk to be fast. It can lose that copy at any time without losing a saved
> write, and a restarted node never reuses it.

```mermaid
flowchart LR
    C["Client"] -->|request| N
    subgraph N["Owner node (can disappear)"]
        W["Working copy<br/>SQLite file on local disk"]
    end
    subgraph B["Bucket (the real copy)"]
        L["leader.json<br/>who owns the actor,<br/>and where its data is"]
        D["Data objects<br/>snapshots and changes"]
        L --> D
    end
    N -->|"save before replying"| B
    B -->|"rebuild when needed"| N
```

This guide describes the normal, durable mode. Running with `-local` uses no bucket and
loses everything on exit.

## What is in the bucket

Our example is the actor `alice` in the **namespace** `cart`. A namespace is a
type of actor: all carts share the same code and tables.

| Object | What it is | Can it change? |
| --- | --- | --- |
| `meta/do/…/leader.json` | The actor's **manifest**: its owner, and the list of data that makes up its current state | Replaced on every save |
| `meta/nodes/<node>.json` | One node's **heartbeat**: proof that the node is alive | Replaced every few seconds |
| `data/do/…/snapshot/….ltx` | A **snapshot**: the whole database at one moment | Never |
| `data/do/…/log/….ltx` | One large change, until the next segment takes it in | Never |
| `data/do/…/seg/….seg` | A **segment**: up to 32 saves in one object | Never |
| `meta/cleanup/…` | A **reminder** to clean up this actor at a certain time | Never |

An object under `data/` counts only if `leader.json` leads to it. An upload that
was never added to `leader.json` is not part of the actor. Cleanup removes it later,
in some cases only after the actor is used again. `godo` never works out an actor's state by listing the bucket. The
[full layout](storage.md#object-storage-key-layout) also shows smaller helper objects.

## Two ideas everything depends on

### Conditional writes

Every version of an object has a tag, called an **ETag**. A **conditional write**
says: "replace this object only if its tag is still the one I read", or "create
it only if it does not exist". If two nodes try at once, the bucket accepts one
and refuses the other. This is also called compare-and-swap, or **CAS**.

Every change to `leader.json` is a conditional write. That one rule decides who
owns an actor and which writes are saved, with no other database or lock server.

### Leases and heartbeats

At startup each node picks a new random ID and writes a heartbeat object. It then
renews it every sixth of the **lease time**, which is 20 seconds by default
(`LEASE_TTL_S`), so about every 3.3 seconds. The **lease** is the node's permission
to work, and each renewal extends it.

- **The node's side:** if it cannot renew in time, it stops serving by itself. In a
  cluster it stops 5 seconds before the lease time is over.
- **The other nodes' side:** they may take over only after they have seen the *same*
  heartbeat for a full lease time, measured on their own clock. They never compare
  clocks with the silent node.

The lease belongs to the node, not to the actor. One heartbeat covers all the
actors that the node owns, so an idle actor costs no renewals.

## The life of one actor

```mermaid
flowchart TB
    Start(["No leader.json yet"]) -->|"1. first claim"| Work["Owned by a node<br/>2. writes, 3. batching,<br/>4. sealing, 5. snapshots"]
    Work -->|"let go"| Free["No owner<br/>data stays in the bucket"]
    Free -->|"6. restore"| Work
    Work -->|"owner crashes"| Lost["Owner is gone,<br/>but still named"]
    Lost -->|"7. takeover"| Work
    Free -->|"8. deletion"| Dead["Deleted"]
```

### 1. First claim

The first request for `cart/alice` reaches node A. There is no `leader.json` yet,
so A creates it with a "create only if absent" write. This is a **claim**. If node B
tries at the same moment, one of them gets refused and does not become the owner.

The new `leader.json` holds no data yet, only:

- **owner:** the ID of node A.
- **epoch:** `1`. The epoch goes up by one each time the actor is claimed or deleted,
  so it tells an old owner from a new one.
- **generation:** a random ID for this lifetime of the actor. If the actor is deleted
  and used again, it gets a new one.

Even a read makes this claim, so reading an actor that never existed creates a small
`leader.json`.

### 2. A write

Alice adds an apple. Node A runs your code inside one SQLite transaction, called a
**turn**. Turns of one actor run one after another.

SQLite stores a database as fixed-size blocks called **pages**. After the turn,
`godo` collects just the pages that changed and packs them in the **LTX** format,
made for SQLite changes. An LTX file also holds checksums of the database before and
after the change, so it can only be applied in the right place. A number, the
**TXID**, counts the transactions that changed the actor: 1, 2, 3, and so on.

Then A saves the change, and only after that replies:

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Node A
    participant S as Bucket
    C->>A: add apple (key k2)
    A->>A: run the turn in SQLite,<br/>collect the changed pages
    A->>S: replace leader.json, if its tag is still "v1"<br/>(the change is inside it)
    S-->>A: done, the new tag is "v2"
    Note over A,S: The write is now saved
    A-->>C: OK
```

Where the change goes depends on its size:

| Change | What is written |
| --- | --- |
| The actor's first write | A snapshot object, then `leader.json` |
| Up to 24 KiB compressed | Usually `leader.json` only, with the change inside it ([exceptions](#4-sealing)) |
| Larger | A `log/….ltx` object, then `leader.json` |

In each case, replacing `leader.json` is the moment of saving. A crash before it
leaves the actor as it was. A crash after it leaves the write saved, even if the
client never got the reply.

If the save fails, or its result stays unknown, A throws away its working copy
instead of relying on it. The next request starts again from the bucket.

### 3. Batching

Saving takes a trip to the bucket, so requests that arrive close together share one.
Node A waits a short time (10 milliseconds by default) for more turns, and while one
save is on its way, it collects the next group. The changes of a group become one
**batch**, saved by one replacement of `leader.json`. Every caller in the group waits
for that save. A batch is saved completely or not at all.

Reads see only saved data too: a read that arrives after an unsaved write waits for
it. (The optional [write-behind](#what-is-guaranteed) mode is different.) When nothing is waiting, the owner answers reads from its local copy, without
asking the bucket. That is safe because it stops when its lease runs out, before
anyone can take over.

### 4. Sealing

The recent batches listed in `leader.json` are its **journal**. The journal cannot grow
forever, because the whole file is rewritten on each save. Before
the journal reaches 32 batches or `leader.json` reaches 64 KiB, `godo` **seals** it:

1. It writes the batches in the journal to one new segment object, compressed together.
   Batches in a row often change the same pages, so this makes them much smaller.
2. It reads the segment back and checks it. Saves continue in the meantime.
3. When the journal is full, the next save makes `leader.json` point to the segment. Only
   batches that are not in the segment stay in the journal.
4. Changes that were in their own `log/` object are now in the segment too, so the owner
   deletes those objects. Changes of more than 1 MiB stay where they are, and the segment
   refers to them. So do changes that a previous owner uploaded.

Each segment points to the one before it, so they form a chain.

One exception: if fewer than 4 batches are in the journal, a small new batch that does
not fit goes to its own `log/` object, and nothing is sealed.

### 5. A snapshot

Rebuilding an actor from thousands of small changes would be slow. So `godo`
regularly writes a new snapshot of the whole database. This is **compaction**. It runs
in the background, when the stored changes since the last snapshot are as large as the
snapshot itself (and at least 1 MiB), or spread over many objects
([exact rules](storage.md#offline-export-and-retention)).

`godo` uploads the snapshot, reads it back and checks it. Usually, the next save then makes
`leader.json` point to it. In this example, batches 1 to 34 are in the new snapshot:

```mermaid
flowchart LR
    L["leader.json"] --> S2["New snapshot<br/>batches 1 to 34"]
    L --> J["Journal<br/>batches 33 to 35"]
    S2 -.->|replaces| S1["First snapshot<br/>batch 1"]
    S2 -.->|replaces| G["Segment<br/>batches 1 to 32"]
```

To rebuild the newest state, a node now needs only the new snapshot and batch 35. By
default, the owner deletes the replaced objects soon after that save has succeeded. If you
[turn on history](#going-back-in-time), they stay longer.

Before it uploads a snapshot, the owner also writes a reminder. If the owner crashes before
it has deleted everything, the node that follows the reminder finishes the work.

### 6. Restore on another node

An owner can let go of an actor, for example when the node shuts down or needs the
memory or disk. It saves what is waiting and clears the owner in `leader.json`. Then it
deletes its working copy.

The next request goes to node B:

1. **Claim:** B reads `leader.json`, sees no owner, and writes itself as the owner with
   epoch 2. It does not have to wait.
2. **Download:** B fetches the snapshot, and any segments and `log/` objects after it. To
   save time, it starts during the claim, and throws the data away if the claim fails.
3. **Rebuild:** B applies the changes in order. Each data object and batch must match
   its stored SHA-256 hash, each batch names the hash of the one before it, and the
   final database must match its checksum.
4. **Check again:** B makes sure that it is still the owner, then runs the request.

If something is missing or damaged, B refuses to open the actor. It never serves a
database with a gap.

### 7. Takeover after a failure

Now node B crashes. It had no time to clear the owner, so `leader.json` still names it.
Node C must be sure that B has stopped, so it waits:

```mermaid
sequenceDiagram
    participant B as Node B (old owner)
    participant S as Bucket
    participant C as Node C
    B->>S: heartbeat 41
    Note over B: crashes or loses its network
    C->>S: read B's heartbeat
    S-->>C: heartbeat 41
    Note over C: waits one full lease time (20 s)
    C->>S: read B's heartbeat
    S-->>C: still heartbeat 41
    C->>S: replace leader.json, if its tag is still "v7"<br/>(owner C, epoch 3)
    S-->>C: done, the new tag is "v8"
    C->>S: download the data and rebuild
    opt B was only stuck, and its old write arrives late
        B->>S: replace leader.json, if its tag is still "v7"
        S-->>B: refused
        Note over B: nothing is saved, B drops its copy
    end
```

The last part is **fencing**: an old owner that wakes up late cannot damage anything.
Its lease has run out, so it stops by itself. Even if a write was already on its way,
the tag in the bucket has changed and the bucket refuses it. Leases keep the wait short
and orderly, but the conditional write is what protects the data.

Nodes that were running when B crashed can usually take over within about 1.5 lease
times, or 30 seconds by default. Until then, requests for this actor fail and clients
should retry. A restarted B also has to wait, because every start gets a new node ID.

### 8. Deletion

`Publisher.DeleteAll` deletes an actor. It is a Go function: HTTP, gRPC and `godo.App`
have no call for it. It needs the ID of the generation to delete, so a late retry cannot
delete a newer actor of the same name. It also refuses while another live node owns the
actor. If the same process owns the actor, let it go (`Manager.Evict`) first.

Deletion replaces `leader.json` with a **tombstone**: it is marked as deleted, has no
owner, and its epoch goes up. From then on:

- The data can no longer be restored or exported with `godo`'s tools.
- Cleanup deletes the actor's data objects, normally within about a day. **This is also
  true if history is on.** Export first if you might need the data.
- `leader.json` itself stays as the tombstone. `godo` never removes this file.
- The next request for `cart/alice` starts a new, empty generation. Old data and old
  idempotency keys do not come back.

## Inside `leader.json`

This is the file after the second write, with hashes and IDs shortened and some fields
left out:

```json
{
  "format": 3,
  "transition_id": "14a9…",
  "generation": "df1d…",
  "owner": "cf4a…",
  "epoch": 1,
  "deleted": false,
  "snapshot": { "batch": 1, "ltx_sha256": "2497…" },
  "latest":   { "batch": 2, "ltx_sha256": "074b…", "parent_sha256": "c068…" },
  "journal": [
    { "ref": { "batch": 1 }, "observed_ns": 946684800000000000 },
    { "ref": { "batch": 2 }, "inline": true, "zstd": true, "length": 248 }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `transition_id` | A new random ID for each replacement, so no two versions are the same |
| `generation`, `owner`, `epoch`, `deleted` | See [first claim](#1-first-claim) and [deletion](#8-deletion). An owner of all zeros means nobody |
| `snapshot` | Where a restore starts |
| `latest` | The newest saved batch: this is the actor's current state |
| `journal` | Recent batches. `inline` means that the change is in this file |
| `prev_seg` | The newest segment, once there is one |
| `history` | How long earlier saves of this actor are kept. Missing if they are not |
| `parent_sha256` | The hash that links a batch to the one before it |
| `observed_ns` | A time at which the batch was known to be saved |

The `inline` changes follow the JSON as binary data, so a JSON tool cannot read the
whole file. Never edit it: `godo` refuses a file that is not exactly in its own format.

| What happens | How `leader.json` changes |
| --- | --- |
| First claim | Created, only if absent |
| Claim, takeover | Replaced: new owner, epoch + 1. After a deletion, also a new generation |
| Save | Replaced: new `latest` and `journal`, sometimes `snapshot` and `prev_seg` |
| New snapshot | Usually part of the next save or of letting go. If too many changes have piled up, a replacement of its own |
| Owner lets go | Replaced: no owner, same epoch. Often in the same step as the last save |
| `DeleteAll` | Replaced by a tombstone: no owner, epoch + 1 |
| Cleanup | Usually unchanged. Cleanup can clear an owner that is dead. It can also replace the file without a change of meaning, so that a claim made at the same moment fails and is tried again |

## Idempotency keys: safe retries

A client sends a write and the connection breaks. Was it saved? The client cannot know,
and sending it again might add two apples.

So every write carries an **idempotency key**, a name that the client picks for that one
operation. `godo` stores the key, a hash of the request and the reply in a table called
`_do_requests`. That table is **inside the actor's own database**, and the row is written in
the same transaction as the change. Both are saved, or neither is.

| The client sends | Result |
| --- | --- |
| A new key | The write runs |
| The same key and the same request | The stored reply, without running the write again |
| The same key with a different request | An error (HTTP 409) |

Since the keys are part of the data, they move to the next node too. A client that lost
the reply of node B gets the same reply from node C after the takeover.

Keys are kept for at least 24 hours. Later writes delete older ones, so a retry after that
can run the write again. To keep keys longer or forever, set `IdempotencyWindow`. See
[how long to keep keys](embedding.md#how-long-to-keep-keys).

## Going back in time

By default, `godo` keeps only the newest state of an actor. Earlier saves cannot be
restored.

**PITR** means point-in-time recovery: getting the data as it was at an earlier moment. To
have it, set `PITR_WINDOW_DAYS` to a number of days from 1 to 30, on every node. This is the
**PITR window**. An actor takes the setting of a node when that node claims it, and remembers
it in `leader.json`. History starts then: turning it on does not bring back older saves.

`doctl export` writes the state of an actor to a new SQLite file:

```sh
./doctl export cart alice -o now.sqlite
./doctl export cart alice --at-time 2026-12-28T09:00:00Z -o before.sqlite
```

The first command works for every actor that has data and is not deleted. The second one,
and `--at-txid`, need history. Both only read the bucket and work while all nodes are stopped. They do not change the live actor: to
undo a mistake, copy what you need from the exported file with your own code.

With history, replaced objects stay until the window no longer needs them. This is what
remains of an actor with a window of 7 days:

```mermaid
flowchart LR
    O["Older objects<br/>deleted"] ~~~ F["One snapshot from<br/>which the oldest save in<br/>the window is rebuilt"]
    F --> R["All later changes,<br/>and some of the<br/>later snapshots"]
    R --> N["Current state<br/>always kept"]
```

No node looks through all actors to clean up. The nodes share the reminders, and look once
an hour for those that are due. Before older objects are deleted, the snapshot that replaces
them is downloaded and checked.
What the current state needs always stays, however old it is.

If you make the window shorter, saves from before the change keep the time that they were
promised. See [history](storage.md#history-pitr_window_days) for examples.

Times come from the clocks of your nodes, so keep those
[within one second](storage.md#offline-export-and-retention). Ownership does not depend
on clock times.

## What is guaranteed

| You can rely on | Because |
| --- | --- |
| A write that got a normal success reply survives the loss of any node, or of all nodes | `godo` replies only after the bucket accepted it |
| Two nodes never both save changes to one actor's history | Each save must match the current tag of `leader.json` |
| A write is saved completely or not at all | One replacement of `leader.json` saves it, with its idempotency key |
| A retry with the same key does not run a saved write twice, while the key is stored | The key is saved with the data |
| Damaged or missing data is refused, not served | Hashes and checksums are checked on restore |
| You can always export the current state of an actor that has data and is not deleted | Cleanup never deletes what it needs |
| With `PITR_WINDOW_DAYS` set, you can also export earlier states in that window, from when history was turned on | Cleanup keeps what they need |

Some things are **not** guaranteed:

- **Earlier states are gone by default.** Without `PITR_WINDOW_DAYS`, a mistake in your code
  that changes or deletes data cannot be undone with `godo`.
- **The bucket has to survive.** `godo` keeps no second copy elsewhere. Back it up, and
  never add a rule that expires or deletes objects.
- **An error can hide a success.** HTTP 503, a timeout or a broken connection means "the
  result is unknown". Retry with the same key and the same request.
- **Write-behind replies can be lost.** This option is off by default. It replies before
  saving and marks the reply, in HTTP with the header `X-Actor-Provisional: true`. A crash can lose such a write and its
  key. See [how to save on demand](embedding.md#save-provisional-writes-on-demand).
- **Work outside the database is not covered.** `AfterCommit` functions, such as sending an
  email, can be lost in a crash. Store the task in the actor's database instead.
- **Actors need the bucket to keep working.** If a node cannot reach it, writes fail. Reads
  also stop once the lease runs out.
- **An export by time can fail for a moment just after the newest write**, until the save
  time of that write is recorded. This normally takes about 2 seconds. An export of the
  current state does not need it.

## Glossary

| Word | Meaning |
| --- | --- |
| Batch | One or more turns saved together |
| CAS, conditional write | A write that the bucket accepts only if the object has not changed |
| Claim | Becoming the owner of an actor |
| Compaction | Making a new snapshot so that restores stay fast |
| Epoch | A number that goes up with each claim and deletion |
| Fencing | Making sure that an old owner can no longer save |
| Generation | One lifetime of an actor, until it is deleted |
| Heartbeat | The object that a node renews to show that it is alive |
| Journal | The recent batches listed in `leader.json` |
| Lease | A node's permission to work, for a limited time |
| LTX | The file format for changed SQLite pages |
| Manifest | Another name for `leader.json` |
| PITR window | The days for which earlier states are kept. None by default |
| Reminder | A note in the bucket that an actor has something to clean up |
| Segment | One object with the batches of a full journal |
| Snapshot | The whole database at one moment |
| Tombstone | The `leader.json` of a deleted actor |
| Turn | One request running in one SQLite transaction |
| TXID | The number of a transaction within one generation |

## Where to go next

- [Object Storage & Recovery](storage.md): bucket setup, settings, limits and export.
- [Architecture Overview](../architecture.md): how the parts of `godo` fit together.
- [Implicit State Machines](../reference/state-machines.md): every state and exception, for
  contributors.
- In the code: `durable/publisher.go` (claim, release, delete), `durable/lease.go`
  (heartbeats), `durable/journal_publish.go` (saving and sealing), `durable/compact.go`
  (snapshots), `durable/restore.go`, `durable/window.go` (history), `durable/replaced.go`,
  `durable/cleanup.go` and `durable/retention.go` (cleanup), and `actor/turn.go` (turns and
  idempotency). The rules for deleting files also have a
  [checked specification](../../spec/README.md).
