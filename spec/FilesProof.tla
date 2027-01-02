----------------------------- MODULE FilesProof -----------------------------
(* Shows that the facts of module Files hold after any number of steps.

   Situation lists what is true at every moment. Apalache starts from any situation that fits this list, does one step,
   and looks whether the list is still true. So there is no limit for the number of steps, the times and the settings.
   There still is one for the number of nodes, saves, snapshots and owners: see Bounds.                            *)
EXTENDS Files

left  == files \ deletes            \* what is certain to stay
inUse == pointer.snapshot
rule  == pointer.window

\* The snapshot that was in use before i.
Previous(i) ==
    CHOOSE j \in used : SaveOf(j) < SaveOf(i) /\ \A k \in used : SaveOf(k) < SaveOf(i) => SaveOf(k) <= SaveOf(j)

Types ==
    /\ pointer.owner \in Nodes \union {Nobody} /\ pointer.epoch \in 0..MaxEpoch
    /\ pointer.latest \in 1..MaxSaves /\ pointer.snapshot \in 0..MaxSnapshots
    /\ deletes \subseteq files
    /\ undecided = {}

SavesAreInOrder ==
    /\ \A n \in DOMAIN saves : n < pointer.latest => saves[n].at < saves[n + 1].at
    /\ \A n \in DOMAIN saves : n <= pointer.latest => saves[n].epoch \in 0..pointer.epoch
    /\ saves[pointer.latest].at <= now
    /\ rule.from <= now /\ rule.keep >= 0
    /\ (rule.old = 0 /\ rule.until = 0) \/ rule.old > rule.keep

\* A pack takes everything before it that is not in a pack.
PacksAreInOrder ==
    \A n \in DOMAIN saves : saves[n].pack /= 0 =>
        /\ 1 < n /\ n <= saves[n].pack /\ saves[n].pack <= pointer.latest
        /\ saves[n].by \in 0..pointer.epoch
        /\ NotPacked(saves[n].pack) = {}

\* See the same fact in WindowProof.
PromisesAreCovered ==
    \A n \in DOMAIN saves : Promised(n) =>
        /\ saves[n].at > rule.from
        /\ \/ saves[n].promised <= saves[n].at + rule.keep
           \/ saves[n].promised <= saves[n].at + rule.old /\ saves[n].promised <= rule.until

Exists(i) == SaveOf(i) /= 0
SnapshotsAreInOrder ==
    /\ 0 \in used /\ inUse \in used /\ SaveOf(0) = 1 /\ Base(0) = 0
    /\ \A i \in DOMAIN snapshots :
         /\ SaveOf(i) \in 0..pointer.latest /\ snapshots[i].epoch <= pointer.epoch
         /\ i > 0 /\ Exists(i) => Exists(i - 1)
         /\ ~Exists(i) => i \notin used /\ Snapshot(i) \notin files /\ Note(i) \notin files
    /\ \A i, j \in used : i < j => SaveOf(i) < SaveOf(j)
    /\ \A i \in used : i <= inUse
    /\ \A i \in used \ {0} : Base(i) = Previous(i) \/ Base(i) = Base(Previous(i))

\* m is a node that can still write the pointer.
Current(m) == nodes[m].step /= "stopped" /\ nodes[m].pointer = pointer

\* p is a version of the pointer that somebody has read.
\* @type: $pointer => Bool;
IsEarlier(p) ==
    /\ p.epoch \in 0..pointer.epoch /\ p.latest \in 1..pointer.latest /\ p.snapshot \in used
    /\ SaveOf(p.snapshot) <= p.latest
    /\ p.epoch = pointer.epoch /\ p.owner = Nobody => p = pointer
    /\ p.epoch = pointer.epoch => pointer.owner \in {p.owner, Nobody}

OneNode(m) ==
    LET me == nodes[m] IN
    /\ me.step \in {"stopped", "taking over", "owner"}
    /\ me.step = "stopped" => me = Stopped
    /\ me.step /= "stopped" => IsEarlier(me.pointer)
    /\ \A i \in {me.uploading, me.ready} \ {None} : i \in DOMAIN snapshots /\ Exists(i)
    /\ me.step = "taking over" => me.saving = 0 /\ me.uploading = None /\ me.ready = None
    /\ me.step = "owner" => me.pointer.owner = m
    \* Later owners wrote what it does not know of.
    /\ me.step = "owner" =>
         \A n \in DOMAIN saves : me.pointer.latest < n /\ n <= pointer.latest => saves[n].epoch > me.pointer.epoch
    \* Nobody has named the pack that waits.
    /\ me.packing /= 0 =>
         /\ me.step = "owner" /\ me.packing \in 2..me.pointer.latest
         /\ \A n \in DOMAIN saves : ~(saves[n].pack = me.packing /\ saves[n].by = me.pointer.epoch)
    /\ Current(m) =>
         /\ me.clock <= now /\ rule.from <= me.clock
         /\ me.step = "taking over" => saves[pointer.latest].at <= me.clock
         /\ me.saving /= 0 =>
              /\ me.pointer.latest < MaxSaves
              /\ saves[pointer.latest].at < me.saving /\ rule.from < me.saving /\ me.saving <= now
              /\ Change(pointer.latest + 1, pointer.epoch) \in left
         \* It can be gone only if all that it holds is not needed any more.
         /\ me.packing /= 0 =>
              /\ me.packing \in NotPacked(me.packing)
              /\ ChangesOf(NotPacked(me.packing)) \subseteq deletes \/ Pack(me.packing, pointer.epoch) \in left
         /\ me.uploading = None \/ me.ready = None
         /\ \A i \in DOMAIN snapshots : i = me.uploading \/ i = me.ready =>
              /\ i > inUse
              /\ SaveOf(i) > SaveOf(inUse) /\ snapshots[i].epoch = pointer.epoch
              /\ Base(i) = inUse \/ (Base(i) = Base(inUse) /\ (rule.keep > 0 \/ rule.old > 0))
              /\ Snapshot(i) \notin deletes /\ Note(i) \notin deletes
              /\ i = me.ready => Snapshot(i) \in left /\ Note(i) \in left

\* Somebody may still start the history before the next snapshot at the base of the one in use, or has done so.
BaseMayBeChosen ==
    \/ TimeOf(inUse) > Begins(rule, now)
    \/ \E m \in Nodes :
         /\ Current(m)
         /\ \/ nodes[m].step = "taking over" /\ TimeOf(inUse) > Begins(rule, nodes[m].clock)
            \/ \E i \in DOMAIN snapshots : (i = nodes[m].uploading \/ i = nodes[m].ready) /\ Base(i) /= inUse

NeededFilesExist ==
    /\ DeletesAreHarmless
    /\ BaseMayBeChosen => Snapshot(Base(inUse)) \in left /\ ChangesExist(SaveOf(Base(inUse)), pointer.latest, left)

\* Nothing deletes what the owner has uploaded and not used yet.
\* @type: ($pointer, Int) => Bool;
Ended(p, e) == e < p.epoch \/ (e = p.epoch /\ p.owner = Nobody)
FilesAreKnown ==
    /\ \A f \in files : HasChanges(f) => f.epoch <= pointer.epoch
    /\ pointer.owner /= Nobody =>
         \A f \in deletes : ~(f.kind = "change" /\ f.number > pointer.latest /\ f.epoch = pointer.epoch)

Cleaning ==
    LET p == cleaner.pointer
        t == cleaner.clock
        s == p.snapshot
    IN  /\ cleaner.step \in {"waiting", "cleaning"}
        /\ cleaner.step = "waiting" => cleaner = NoCleaning
        /\ cleaner.step = "cleaning" =>
             /\ IsEarlier(p) /\ t <= now
             /\ cleaner.wrote => p.owner = Nobody
             \* What it finds too old stays too old.
             /\ \A n \in DOMAIN saves : Promised(n) /\ n <= p.latest => saves[n].at > Begins(p.window, t)
             \* What came after p was written by later owners, or by the owner in p.
             /\ \A i \in used : SaveOf(i) > SaveOf(s) => ~Ended(p, snapshots[i].epoch)
             /\ \A n \in DOMAIN saves : p.latest < n /\ n <= pointer.latest => ~Ended(p, saves[n].epoch)
             /\ \A n \in DOMAIN saves : p.latest < saves[n].pack => ~Ended(p, saves[n].by)
             \* If it will delete the base of s, nobody can choose this base any more.
             /\ /\ cleaner.wrote \/ (p.window.keep = 0 /\ p.window.old = 0)
                /\ TimeOf(s) <= Begins(p.window, t)
                => /\ inUse = s => ~BaseMayBeChosen
                   /\ \A i \in used : SaveOf(i) > SaveOf(s) => SaveOf(Base(i)) >= SaveOf(s)

Situation ==
    /\ Types /\ SavesAreInOrder /\ PacksAreInOrder /\ PromisesAreCovered /\ SnapshotsAreInOrder
    /\ \A m \in Nodes : OneNode(m)
    /\ NeededFilesExist /\ FilesAreKnown /\ Cleaning
-----------------------------------------------------------------------------
(* Any values that fit the list. This is how the checker is told to choose them freely. *)

AllFiles == [kind: {"change", "pack"}, number: 1..MaxSaves, epoch: 0..MaxEpoch] \union
            [kind: {"snapshot", "note"}, number: 0..MaxSnapshots, epoch: {0}]

\* Everybody who has a copy of the pointer, and the bucket itself.
Readers == Nodes \union {"cleaner", "bucket"}

AnySituation ==
    /\ now \in Int
    /\ files \in SUBSET AllFiles /\ deletes \in SUBSET AllFiles /\ used \in SUBSET (0..MaxSnapshots)
    /\ undecided = {}
    /\ \E at \in [1..MaxSaves -> Int], epoch \in [1..MaxSaves -> 0..MaxEpoch], promised \in [1..MaxSaves -> Int],
          pack \in [1..MaxSaves -> 0..MaxSaves], by \in [1..MaxSaves -> 0..MaxEpoch] :
         saves = [n \in 1..MaxSaves |-> [ at |-> at[n], epoch |-> epoch[n], promised |-> promised[n],
                                          pack |-> pack[n], by |-> by[n] ]]
    /\ \E save \in [0..MaxSnapshots -> 0..MaxSaves], base \in [0..MaxSnapshots -> 0..MaxSnapshots],
          epoch \in [0..MaxSnapshots -> 0..MaxEpoch] :
         snapshots = [i \in 0..MaxSnapshots |-> [ save |-> save[i], base |-> base[i], epoch |-> epoch[i] ]]
    /\ \E owner \in [Readers -> Nodes \union {Nobody}], epoch \in [Readers -> 0..MaxEpoch],
          latest \in [Readers -> 0..MaxSaves], snapshot \in [Readers -> 0..MaxSnapshots],
          keep \in [Readers -> Int], from \in [Readers -> Int], old \in [Readers -> Int], until \in [Readers -> Int] :
         LET p(r) == [ owner |-> owner[r], epoch |-> epoch[r], latest |-> latest[r], snapshot |-> snapshot[r],
                       window |-> [ keep |-> keep[r], from |-> from[r], old |-> old[r], until |-> until[r] ] ]
         IN  /\ pointer = p("bucket")
             /\ \E step \in [Nodes -> {"stopped", "taking over", "owner"}], clock \in [Nodes -> Int],
                   saving \in [Nodes -> Int],
                   uploading \in [Nodes -> -1..MaxSnapshots], ready \in [Nodes -> -1..MaxSnapshots],
                   packing \in [Nodes -> 0..MaxSaves] :
                  nodes = [m \in Nodes |-> [ step |-> step[m], pointer |-> p(m), clock |-> clock[m],
                                             saving |-> saving[m], uploading |-> uploading[m], ready |-> ready[m],
                                             packing |-> packing[m] ]]
             /\ \E step \in {"waiting", "cleaning"}, clock \in Int, wrote \in BOOLEAN :
                  cleaner = [ step |-> step, pointer |-> p("cleaner"), clock |-> clock, wrote |-> wrote ]
    /\ Situation

\* Every step of Files, with any time and any setting.
AnyStep ==
    \/ \E t \in Int :
         /\ t > now /\ now' = t
         /\ UNCHANGED <<pointer, files, deletes, nodes, cleaner, snapshots, used, saves, undecided>>
    \/ \E n \in Nodes : ReadPointer(n, now)
    \/ \E n \in Nodes, setting \in Int : setting >= 0 /\ TakeOver(n, setting)
    \/ \E n \in Nodes : UploadChange(n)
    \/ \E n \in Nodes : UploadPack(n)
    \/ \E n \in Nodes : ThrowPackAway(n)
    \/ \E n \in Nodes : Save(n)
    \/ \E n \in Nodes : UseSnapshot(n)
    \/ \E n \in Nodes : Release(n)
    \/ \E n \in Nodes, base \in 0..MaxSnapshots : StartSnapshot(n, base)
    \/ \E n \in Nodes : FinishSnapshot(n)
    \/ \E f \in deletes : DeleteArrives(f)
    \/ \E t \in Int : CleanerReads(t)
    \/ CleanerWrites
    \/ CleanerDeletes

Start == \E keep \in Int : keep >= 0 /\ StartWith(keep)

\* F1, F2 and F4
Wanted == NewestOpens /\ PromisedSavesExist /\ PromisesAreInTheWindow

Bounds ==
    /\ Mistake = "none" /\ Nodes = {"n1", "n2"} /\ Nobody = "nobody"
    /\ MaxSaves = 3 /\ MaxSnapshots = 2 /\ MaxEpoch = 2
    /\ Settings = {} /\ MaxTime = 0                   \* not used here

MoreBounds ==
    /\ Mistake = "none" /\ Nodes = {"n1", "n2"} /\ Nobody = "nobody"
    /\ MaxSaves = 4 /\ MaxSnapshots = 3 /\ MaxEpoch = 3
    /\ Settings = {} /\ MaxTime = 0
=============================================================================
