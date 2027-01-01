---------------------------- MODULE WindowProof -----------------------------
(* The window rule alone, with any numbers and any number of steps.

   It follows one save. Saves do not influence the window, so what holds for any one save holds for all.
   It also follows one node that looks at the window and deletes what is too old: the cleaning node. *)
EXTENDS WindowRule

VARIABLES
    \* @type: Int;
    now,
    \* @type: $window;
    window,
    \* @type: Int;
    written,        \* when the pointer was last written
    \* @type: Int;
    taken,          \* the clock that the last owner read before it took over
    \* @type: { at: Int, promised: Int };
    save,           \* some save, and until when it is promised
    \* @type: Int;
    tooOld          \* what somebody has seen as too old, and may have deleted

\* Every look at the pointer comes before the look at the clock, so that clock is not before the last write.
TakeOver(setting, clock) ==
    /\ setting >= 0 /\ written <= clock /\ clock <= now
    /\ window' = ChangeSetting(window, setting, clock)
    /\ save' = IF now < save.promised THEN [save EXCEPT !.promised = Max(@, save.at + setting)] ELSE save
    /\ written' = now /\ taken' = clock
    /\ UNCHANGED <<now, tooOld>>

Save(at) ==
    /\ taken < at /\ at <= now
    /\ save' = [ at |-> at, promised |-> at + window.keep ]
    /\ written' = now
    /\ UNCHANGED <<now, window, taken, tooOld>>

\* A cleaning node reads the clock, then the pointer, and then writes the pointer.
Clean(clock) ==
    /\ clock <= now
    /\ tooOld' = Max(tooOld, Begins(window, clock))
    /\ written' = IF Mistake = "cleaner does not write first" THEN written ELSE now
    /\ UNCHANGED <<now, window, taken, save>>

TimePasses(t) == t > now /\ now' = t /\ UNCHANGED <<window, written, taken, save, tooOld>>

AnyStep ==
        \/ \E setting \in Int, clock \in Int : TakeOver(setting, clock)
        \/ \E at \in Int : Save(at)
        \/ \E clock \in Int : Clean(clock)
        \/ \E t \in Int : TimePasses(t)

Start ==
    /\ now = 1 /\ written = 1 /\ taken = 0 /\ tooOld = 0
    /\ \E keep \in Int :
         /\ keep >= 0
         /\ window = [ keep |-> keep, from |-> 0, old |-> 0, until |-> 0 ]
         /\ save = [ at |-> 1, promised |-> 1 + keep ]

\* F4: a save that is still promised is never too old.
PromisesAreInTheWindow == now < save.promised => save.at > Begins(window, now)
\* F4b: what was once too old stays too old.
TooOldStaysTooOld == Begins(window, now) >= tooOld

Wanted == PromisesAreInTheWindow /\ TooOldStaysTooOld

Bounds == Mistake = "none"

\* The two facts follow from this one, which every step keeps true.
Situation ==
    /\ written <= now /\ taken <= written /\ save.at <= written
    /\ window.keep >= 0 /\ window.from <= taken
    /\ (window.old = 0 /\ window.until = 0) \/ window.old > window.keep
    /\ Begins(window, written) >= tooOld
    /\ now < save.promised =>
         /\ save.at > window.from
         /\ \/ save.promised <= save.at + window.keep
            \/ save.promised <= save.at + window.old /\ save.promised <= window.until

\* Any numbers for which it is true. The checker starts here, and not only from situations that a story can reach.
AnySituation ==
    /\ now \in Int /\ written \in Int /\ taken \in Int /\ tooOld \in Int
    /\ \E keep \in Int, from \in Int, old \in Int, until \in Int :
         window = [ keep |-> keep, from |-> from, old |-> old, until |-> until ]
    /\ \E at \in Int, promised \in Int : save = [ at |-> at, promised |-> promised ]
    /\ Situation
=============================================================================
