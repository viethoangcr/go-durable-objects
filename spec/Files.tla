------------------------------- MODULE Files --------------------------------
(* The files of one actor in the bucket: who writes them, who deletes them, and when.

   Several nodes and one cleaning node work at the same time, and share only the bucket. Each action
   below is one step of the real code that other steps can come before or after: one request to the
   bucket, or one look at the clock. The README names the code for each action.

   A node that is slow, cut off or dead needs no action of its own: its next step comes late or never.
   Nobody can know for sure that an owner is dead, so here any node may take over at any time.       *)
EXTENDS WindowRule, FiniteSets, TLC

CONSTANTS
    \* @type: Set(Str);
    Nodes,
    \* @type: Str;
    Nobody,
    \* @type: Set(Int);
    Settings,       \* the windows that nodes may be started with
    \* @type: Int;
    MaxTime,
    \* @type: Int;
    MaxSaves,
    \* @type: Int;
    MaxSnapshots,   \* not counting the first one
    \* @type: Int;
    MaxEpoch        \* how often it gets a new owner, or the cleaning node writes the pointer of a free actor

(* @typeAlias: pointer = { owner: Str, epoch: Int, latest: Int, snapshot: Int, window: $window };
   @typeAlias: save = { at: Int, epoch: Int, promised: Int, pack: Int, by: Int };
   @typeAlias: snapshot = { save: Int, base: Int, epoch: Int };
   @typeAlias: file = { kind: Str, number: Int, epoch: Int };
   @typeAlias: node = { step: Str, pointer: $pointer, clock: Int, saving: Int, uploading: Int, ready: Int, packing: Int };
   @typeAlias: cleaner = { step: Str, pointer: $pointer, clock: Int, wrote: Bool };  *)
FilesAliases == TRUE

VARIABLES
    \* @type: Int;
    now,
    \* @type: $pointer;
    pointer,        \* leader.json
    \* @type: Set($file);
    files,          \* all other files in the bucket
    \* @type: Set($file);
    deletes,        \* deletes that are decided and did not arrive yet
    \* @type: Str -> $node;
    nodes,          \* the memory of each node
    \* @type: $cleaner;
    cleaner,        \* the memory of the cleaning node
    \* @type: Int -> $snapshot;
    snapshots,      \* what each snapshot and its note say. Files never change.
    \* @type: Set(Int);
    used,           \* the snapshots that were ever in use, one after the other
    \* @type: Int -> $save;
    saves,          \* every successful save, and until when it is promised
    \* @type: Set(<<Int, Int, $window>>);
    undecided       \* only for the mistake "owner reads the clock after the write"

vars == <<now, pointer, files, deletes, nodes, cleaner, snapshots, used, saves, undecided>>
-----------------------------------------------------------------------------
(* Files and snapshots. Save 1 is stored as a snapshot, number 0. *)

Change(n, epoch) == [ kind |-> "change",   number |-> n, epoch |-> epoch ]
Pack(n, epoch)   == [ kind |-> "pack",     number |-> n, epoch |-> epoch ]  \* its last change is n
Snapshot(i)      == [ kind |-> "snapshot", number |-> i, epoch |-> 0 ]
Note(i)          == [ kind |-> "note",     number |-> i, epoch |-> 0 ]

None == -1                          \* no snapshot

\* The change of save n is in a file of its own, or in a pack that the owner of epoch "by" made.
StoredIn(n) == IF saves[n].pack = 0 THEN Change(n, saves[n].epoch) ELSE Pack(saves[n].pack, saves[n].by)
\* @type: $file => Bool;
HasChanges(f) == f.kind \in {"change", "pack"}

\* The saves that a pack up to n takes: all before it that are not in a pack yet.
NotPacked(n) == {i \in DOMAIN saves : 1 < i /\ i <= n /\ saves[i].pack = 0}
ChangesOf(some) == files \intersect {Change(i, saves[i].epoch) : i \in some}

SaveOf(i) == snapshots[i].save      \* the last save that snapshot i contains
TimeOf(i) == saves[SaveOf(i)].at
Base(i)   == snapshots[i].base      \* the saves before i are restored from here

\* The first of some snapshots.
\* @type: Set(Int) => Int;
First(some) == CHOOSE i \in some : \A j \in some : SaveOf(i) <= SaveOf(j)
-----------------------------------------------------------------------------
(* What must always be true *)

ChangesExist(after, to, have) ==
    \A n \in DOMAIN saves : after < n /\ n <= to => StoredIn(n) \in have

\* A reader starts at the snapshot in use. For an older save n it goes back from note to note, to the first
\* snapshot after n, and starts from the base of that one.
CanRestore(n, have) ==
    LET after == {i \in used : SaveOf(i) > n}
        start == IF after = {} THEN pointer.snapshot ELSE Base(First(after))
    IN  /\ \A i \in after : Note(i) \in have
        /\ Snapshot(start) \in have
        /\ ChangesExist(SaveOf(start), n, have)

Promised(n) == n <= pointer.latest /\ now < saves[n].promised

\* F1: the newest version can be opened.
NewestOpens == CanRestore(pointer.latest, files)

\* F2: every save that is still promised can be restored.
PromisedSavesExist == \A n \in DOMAIN saves : Promised(n) => CanRestore(n, files)

\* F3: both stay true when the deletes arrive that are on their way: all, some or none, in any order.
DeletesAreHarmless ==
    \A n \in DOMAIN saves : n = pointer.latest \/ Promised(n) => CanRestore(n, files \ deletes)

\* F4: the four numbers in the pointer cover every save that is still promised.
PromisesAreInTheWindow == \A n \in DOMAIN saves : Promised(n) => saves[n].at > Begins(pointer.window, now)
-----------------------------------------------------------------------------
(* What the owner deletes *)

\* All files that are only needed to restore saves before snapshot i.
Before(i) == {f \in files : \/ HasChanges(f) /\ f.number <= SaveOf(i)
                            \/ ~HasChanges(f) /\ SaveOf(f.number) < SaveOf(i)}

\* A snapshot, new, came into use and replaced another, old. With history, at most old can go.
\* Without history, everything before new can go. more: what the same write replaced with a pack.
\* @type: (Int, Int, Bool, Set($file)) => Bool;
DeleteReplaced(old, new, history, more) ==
    deletes' = deletes \union more \union (IF ~history THEN Before(new)
                               ELSE IF Base(new) /= old THEN files \intersect {Snapshot(old)} ELSE {})

\* The owner reads the clock before it writes the pointer. Later would be a mistake: the next owner may have
\* looked at the clock in between, when there was still history.
\* @type: (Int, Int, $window, Set($file)) => Bool;
Replaced(old, new, window, more) ==
    IF Mistake = "owner reads the clock after the write"
    THEN undecided' = undecided \union {<<old, new, window>>} /\ deletes' = deletes \union more
    ELSE DeleteReplaced(old, new, Window(window, now) > 0, more) /\ UNCHANGED undecided

DecideLate ==
    \E r \in undecided :
      /\ undecided' = undecided \ {r}
      /\ DeleteReplaced(r[1], r[2], Window(r[3], now) > 0, {})
      /\ UNCHANGED <<now, pointer, files, nodes, cleaner, snapshots, used, saves>>

DeleteArrives(f) ==
    /\ files' = files \ {f}
    /\ deletes' = deletes \ {f}
    /\ UNCHANGED <<now, pointer, nodes, cleaner, snapshots, used, saves, undecided>>
-----------------------------------------------------------------------------
(* One node *)

NoPointer == [ owner |-> Nobody, epoch |-> 0, latest |-> 0, snapshot |-> 0,
               window |-> [ keep |-> 0, from |-> 0, old |-> 0, until |-> 0 ] ]
Stopped == [ step |-> "stopped", pointer |-> NoPointer, clock |-> 0, saving |-> 0, uploading |-> None, ready |-> None,
             packing |-> 0 ]

\* Node n replaces the pointer that it knows with new.
\*   lands:    the write succeeds. The bucket refuses it if the pointer has changed.
\*   answered: the node learns that it succeeded. Otherwise the answer was "no", or it was lost. Then the node stops,
\*             and deletes nothing.
\*   pack:     the write can also replace changes with the pack that is ready. Then their own files can go.
\* @type: (Str, $pointer) => Bool;
Write(n, new) ==
    LET me  == nodes[n]
        old == me.pointer.snapshot
    IN \E lands, answered \in BOOLEAN, pack \in {0, me.packing} :
       LET taken == NotPacked(pack)
           replaced == IF answered \/ Mistake = "delete although the reply was lost" THEN ChangesOf(taken)
                       ELSE IF pack /= 0 /\ Mistake = "delete a pack although the reply was lost"
                       THEN {Pack(pack, new.epoch)} ELSE {}
       IN
        /\ lands => me.pointer = pointer
        /\ answered => lands
        /\ pointer' = IF lands THEN new ELSE pointer
        /\ used' = IF lands THEN used \union {new.snapshot} ELSE used
        /\ saves' = IF ~lands THEN saves
                    ELSE [i \in DOMAIN saves |->
                             IF i = new.latest /\ i > me.pointer.latest
                             THEN [ at |-> me.saving, epoch |-> new.epoch, promised |-> me.saving + new.window.keep,
                                    pack |-> 0, by |-> 0 ]
                             ELSE IF i \in taken THEN [saves[i] EXCEPT !.pack = pack, !.by = new.epoch] ELSE saves[i]]
        /\ nodes' = [nodes EXCEPT ![n] =
                         IF answered /\ new.owner = n
                         THEN [me EXCEPT !.pointer = new, !.saving = 0, !.ready = None,
                                         !.packing = IF pack = 0 THEN @ ELSE 0]
                         ELSE Stopped]
        /\ IF new.snapshot /= old /\ (answered \/ Mistake = "delete although the reply was lost")
           THEN Replaced(old, new.snapshot, new.window, replaced)
           ELSE deletes' = deletes \union replaced /\ UNCHANGED undecided

\* It reads the clock, t, after the pointer. If it does so later than here, this step can just as well come later: if
\* the pointer changes in between, the write will fail anyway.
ReadPointer(n, t) ==
    /\ t = now \/ (Mistake = "new owner reads the clock first" /\ saves[pointer.latest].at <= t /\ t <= now)
    /\ nodes' = [nodes EXCEPT ![n] = [Stopped EXCEPT !.step = "taking over", !.pointer = pointer, !.clock = t]]
    /\ UNCHANGED <<now, pointer, files, deletes, cleaner, snapshots, used, saves, undecided>>

\* One write for the new owner and its setting. Saves that are still promised get the new setting, if it is longer.
TakeOver(n, setting) ==
    LET me  == nodes[n]
        new == [me.pointer EXCEPT !.owner = n, !.epoch = @ + 1, !.window = ChangeSetting(@, setting, me.clock)]
    IN \E lands, answered \in BOOLEAN :
        /\ me.step = "taking over" /\ me.pointer.epoch < MaxEpoch
        /\ lands => me.pointer = pointer
        /\ answered => lands
        /\ pointer' = IF lands THEN new ELSE pointer
        /\ saves' = [i \in DOMAIN saves |->
                        IF lands /\ Promised(i) THEN [saves[i] EXCEPT !.promised = Max(@, saves[i].at + setting)]
                        ELSE saves[i]]
        /\ nodes' = [nodes EXCEPT ![n] = IF answered THEN [me EXCEPT !.step = "owner", !.pointer = new] ELSE Stopped]
        /\ UNCHANGED <<now, files, deletes, cleaner, snapshots, used, undecided>>

\* A change is uploaded before the pointer names it. The times of saves only go up.
UploadChange(n) ==
    LET me == nodes[n] IN
    /\ me.step = "owner" /\ me.saving = 0 /\ me.pointer.latest < MaxSaves
    /\ now > me.clock /\ now > saves[me.pointer.latest].at
    /\ files' = files \union {Change(me.pointer.latest + 1, me.pointer.epoch)}
    /\ nodes' = [nodes EXCEPT ![n].saving = now]
    /\ UNCHANGED <<now, pointer, deletes, cleaner, snapshots, used, saves, undecided>>

\* The owner puts all changes that have a file of their own into one pack. The pointer names it later, with any write.
\* Real names are random: a second pack up to the same save is another file than the one that was thrown away.
UploadPack(n) ==
    LET me == nodes[n]
        k  == me.pointer.latest
    IN  /\ me.step = "owner" /\ me.packing = 0 /\ me.pointer = pointer /\ k \in NotPacked(k)
        /\ files' = files \union {Pack(k, me.pointer.epoch)}
        /\ nodes' = [nodes EXCEPT ![n].packing = k]
        /\ deletes' = (deletes \ {Pack(k, me.pointer.epoch)}) \union
                          (IF Mistake = "delete changes before the pack is used" THEN ChangesOf(NotPacked(k)) ELSE {})
        /\ UNCHANGED <<now, pointer, cleaner, snapshots, used, saves, undecided>>

\* The owner does not need the pack any more, and no write has named it.
ThrowPackAway(n) ==
    LET me == nodes[n] IN
    /\ me.step = "owner" /\ me.packing /= 0
    /\ deletes' = deletes \union (files \intersect {Pack(me.packing, me.pointer.epoch)})
    /\ nodes' = [nodes EXCEPT ![n].packing = 0]
    /\ UNCHANGED <<now, pointer, files, cleaner, snapshots, used, saves, undecided>>

\* @type: $node => Int;
Newest(me) == IF me.ready = None THEN me.pointer.snapshot ELSE me.ready

Save(n) ==          \* A snapshot that is ready comes into use with the same write.
    LET me == nodes[n] IN
    /\ me.step = "owner" /\ me.saving /= 0
    /\ Write(n, [me.pointer EXCEPT !.latest = @ + 1, !.snapshot = Newest(me)])
    /\ UNCHANGED <<now, files, cleaner, snapshots>>

UseSnapshot(n) ==   \* without a save, when there are too many changes
    LET me == nodes[n] IN
    /\ me.step = "owner" /\ me.saving = 0 /\ me.ready /= None
    /\ Write(n, [me.pointer EXCEPT !.snapshot = Newest(me)])
    /\ UNCHANGED <<now, files, cleaner, snapshots>>

Release(n) ==
    LET me == nodes[n] IN
    /\ me.step = "owner" /\ me.saving = 0
    /\ Write(n, [me.pointer EXCEPT !.owner = Nobody, !.snapshot = Newest(me)])
    /\ UNCHANGED <<now, files, cleaner, snapshots>>

\* The owner decides where the history before the new snapshot starts: at the snapshot c that it will replace, or at
\* the base of c. Then c is not needed any more. The choice depends on sizes, so here both can happen.
StartSnapshot(n, base) ==
    LET me == nodes[n]
        c  == me.pointer.snapshot
        i  == Cardinality({j \in DOMAIN snapshots : SaveOf(j) /= 0})    \* the next free number
    IN  /\ me.step = "owner" /\ me.uploading = None /\ me.ready = None
        /\ me.pointer.latest > SaveOf(c) /\ i \in DOMAIN snapshots
        /\ \/ base = c
           \/ base = Base(c) /\ (TimeOf(c) > Begins(me.pointer.window, now) \/ Mistake = "owner chooses an old base")
        /\ snapshots' = [snapshots EXCEPT ![i] =
                            [ save |-> me.pointer.latest, base |-> base, epoch |-> me.pointer.epoch ]]
        /\ nodes' = [nodes EXCEPT ![n].uploading = i]
        /\ UNCHANGED <<now, pointer, files, deletes, cleaner, used, saves, undecided>>

FinishSnapshot(n) ==
    LET me == nodes[n] IN
    /\ me.step = "owner" /\ me.uploading /= None
    /\ files' = files \union {Snapshot(me.uploading), Note(me.uploading)}
    /\ nodes' = [nodes EXCEPT ![n].uploading = None, ![n].ready = me.uploading]
    /\ IF Mistake = "delete before use" THEN Replaced(me.pointer.snapshot, me.uploading, me.pointer.window, {})
       ELSE UNCHANGED <<deletes, undecided>>
    /\ UNCHANGED <<now, pointer, cleaner, snapshots, used, saves>>
-----------------------------------------------------------------------------
(* The cleaning node *)

NoCleaning == [ step |-> "waiting", pointer |-> NoPointer, clock |-> 0, wrote |-> FALSE ]

\* It read the clock some time before, at t. Anything can have happened since then.
CleanerReads(t) ==
    /\ cleaner.step = "waiting" /\ t <= now
    /\ cleaner' = [NoCleaning EXCEPT !.step = "cleaning", !.pointer = pointer, !.clock = t]
    /\ UNCHANGED <<now, pointer, files, deletes, nodes, snapshots, used, saves, undecided>>

\* It removes a dead owner. If there is no owner, it writes the pointer again. After this, a node that read the
\* pointer earlier cannot write it any more. (Every version of the real pointer contains a new random number. Here
\* the epoch makes the difference.)
CleanerWrites ==
    LET p   == cleaner.pointer
        new == [p EXCEPT !.owner = Nobody, !.epoch = IF p.owner = Nobody THEN @ + 1 ELSE @]
    IN  /\ cleaner.step = "cleaning" /\ ~cleaner.wrote /\ p = pointer /\ new.epoch < MaxEpoch
        /\ pointer' = new
        /\ cleaner' = [cleaner EXCEPT !.pointer = new, !.wrote = TRUE]
        /\ UNCHANGED <<now, files, deletes, nodes, snapshots, used, saves, undecided>>

\* Everything before this snapshot can go. None: nothing can go.
\* gone: the base of the snapshot in use is deleted already, so nobody can choose it.
\* @type: ($pointer, Int, Bool, Bool) => Int;
FirstNeeded(p, t, wrote, gone) ==
    LET chain == {i \in used : SaveOf(i) <= SaveOf(p.snapshot)}
        later == {i \in chain : TimeOf(i) > Begins(p.window, t)}
        \* Can nobody choose the base of the snapshot in use any more?
        final == \/ wrote
                 \/ p.window.keep = 0 /\ p.window.old = 0
                 \/ Mistake = "cleaner forgets the base"
                 \/ Mistake = "cleaner does not write first" /\ (p.owner = Nobody \/ Window(p.window, t) = 0)
    IN  IF later = chain \/ \E i \in later : Note(i) \notin files THEN None
        ELSE IF later /= {} THEN Base(First(later))
        ELSE IF final \/ gone THEN p.snapshot ELSE Base(p.snapshot)

\* A base whose delete is on its way can be gone or not.
CleanerDeletes == \E gone \in BOOLEAN :
    LET p        == cleaner.pointer
        limit    == FirstNeeded(p, IF Mistake = "cleaner reads the clock last" THEN now ELSE cleaner.clock, cleaner.wrote, gone)
        chain    == {i \in used : SaveOf(i) <= SaveOf(p.snapshot)}
        \* Later snapshots from which no history starts. They can go even if nothing else can.
        skipped  == {i \in chain \ {p.snapshot} :
                        SaveOf(i) > (IF limit = None THEN 0 ELSE SaveOf(limit)) /\ Base(First({j \in chain : SaveOf(j) > SaveOf(i)})) /= i}
        \* Uploaded by an owner that lost the actor before it could use them
        ended(e) == \/ e < p.epoch \/ (e = p.epoch /\ p.owner = Nobody)
                    \/ Mistake = "cleaner deletes what the owner has not used yet"
        unused   == {f \in files : IF HasChanges(f) THEN f.number > p.latest /\ ended(f.epoch)
                                   ELSE SaveOf(f.number) > SaveOf(p.snapshot) /\ ended(snapshots[f.number].epoch)}
        \* Contains the same save as the snapshot in use. A snapshot must contain a later one to come into use.
        copies   == {f \in files : ~HasChanges(f) /\ f.number /= p.snapshot /\ SaveOf(f.number) = SaveOf(p.snapshot)}
    IN  /\ cleaner.step = "cleaning"
        /\ gone => Snapshot(Base(p.snapshot)) \notin files \ deletes
        /\ deletes' = deletes \union unused \union copies \union (files \intersect {Snapshot(i) : i \in skipped})
                         \union (IF limit = None THEN {} ELSE Before(limit))
        /\ cleaner' = NoCleaning
        /\ UNCHANGED <<now, pointer, files, nodes, snapshots, used, saves, undecided>>
-----------------------------------------------------------------------------
(* All stories *)

\* The actor was saved once, and nobody owns it.
StartWith(keep) ==
    /\ now = 1
    /\ pointer = [ owner |-> Nobody, epoch |-> 0, latest |-> 1, snapshot |-> 0,
                   window |-> [ keep |-> keep, from |-> 0, old |-> 0, until |-> 0 ] ]
    /\ saves = [i \in 1..MaxSaves |-> IF i = 1 THEN [ at |-> 1, epoch |-> 0, promised |-> 1 + keep, pack |-> 0, by |-> 0 ]
                                      ELSE [ at |-> 0, epoch |-> 0, promised |-> 0, pack |-> 0, by |-> 0 ]]
    /\ files = {Snapshot(0)}
    /\ deletes = {}
    /\ nodes = [n \in Nodes |-> Stopped]
    /\ cleaner = NoCleaning
    /\ snapshots = [i \in 0..MaxSnapshots |-> [ save |-> IF i = 0 THEN 1 ELSE 0, base |-> 0, epoch |-> 0 ]]
    /\ used = {0}
    /\ undecided = {}

Init == \E keep \in Settings : StartWith(keep)

TimePasses ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<pointer, files, deletes, nodes, cleaner, snapshots, used, saves, undecided>>

\* Every step except that a delete arrives.
Steps ==
    \/ TimePasses
    \/ \E n \in Nodes, t \in 1..MaxTime : ReadPointer(n, t)
    \/ \E n \in Nodes, setting \in Settings : TakeOver(n, setting)
    \/ \E n \in Nodes : UploadChange(n)
    \/ \E n \in Nodes : UploadPack(n)
    \/ \E n \in Nodes : ThrowPackAway(n)
    \/ \E n \in Nodes : Save(n)
    \/ \E n \in Nodes : UseSnapshot(n)
    \/ \E n \in Nodes : Release(n)
    \/ \E n \in Nodes, base \in 0..MaxSnapshots : StartSnapshot(n, base)
    \/ \E n \in Nodes : FinishSnapshot(n)
    \/ DecideLate
    \/ \E t \in 1..MaxTime : CleanerReads(t)
    \/ CleanerWrites
    \/ CleanerDeletes

Next == Steps \/ \E f \in deletes : DeleteArrives(f)
Spec == Init /\ [][Next]_vars
-----------------------------------------------------------------------------
(* Shortcuts, so that the computer can try longer stories. large/EveryStep.cfg and the proof do not use them.

   1. Deletes never arrive. Instead, DeletesAreHarmless looks at the worst case, that all of them have arrived.
      Only the cleaning node looks whether a file is there. Without a note it deletes less. Whether the base of the
      snapshot in use is gone is chosen freely once its delete is decided.
   2. Two situations count as the same if they differ only in something that cannot matter any more: the memory of a
      node that has lost the actor, and files that no pointer can name. (Such a node can still use up a number for
      a snapshot, so TLC counts a few situations more or fewer in each run.)
   3. It makes no difference which node is which.                                                              *)
FastSpec == Init /\ [][Steps]_vars

CanWrite(n) == nodes[n].pointer = pointer
CanBeUsed(i) == i \in used \/ \E n \in Nodes : CanWrite(n) /\ i \in {nodes[n].uploading, nodes[n].ready}
\* @type: $file => Bool;
CanBeNamed(f) ==
    IF f.kind = "pack" THEN \/ \E n \in DOMAIN saves : saves[n].pack = f.number /\ saves[n].by = f.epoch
                            \/ \E n \in Nodes : CanWrite(n) /\ nodes[n].packing = f.number /\ f.epoch = pointer.epoch
    ELSE IF f.kind /= "change" THEN CanBeUsed(f.number)
    ELSE IF f.number <= pointer.latest THEN f = StoredIn(f.number)
    ELSE f.epoch = pointer.epoch /\ \E n \in Nodes : CanWrite(n) /\ nodes[n].saving /= 0
View == << now, pointer, cleaner, used, saves, undecided,
           {f \in files \ deletes : CanBeNamed(f)},
           [n \in Nodes |-> IF CanWrite(n) THEN nodes[n] ELSE Stopped],
           [i \in DOMAIN snapshots |-> IF CanBeUsed(i) THEN snapshots[i]
                                     ELSE [ save |-> IF SaveOf(i) = 0 THEN 0 ELSE None, base |-> 0, epoch |-> 0 ]] >>

Symmetry == Permutations(Nodes)
=============================================================================
