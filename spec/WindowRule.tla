----------------------------- MODULE WindowRule -----------------------------
(* The window of one actor: how long it keeps old saves. These four numbers are in leader.json:
     keep   the window for new saves, which is the setting of the last owner
     from   history begins here: what is older may be deleted already
     old    a longer window from before, which still counts for older saves (0: none)
     until  the time at which the last promise of old ends                          *)
EXTENDS Integers

CONSTANT
    \* A rule that is left out on purpose, or "none". The checker must notice it.
    \* @type: Str;
    Mistake

\* @type: (Int, Int) => Int;
Max(a, b) == IF a >= b THEN a ELSE b

(* @typeAlias: window = { keep: Int, from: Int, old: Int, until: Int }; *)
WindowRuleAliases == TRUE

\* How far back saves are kept at time t.
\* @type: ($window, Int) => Int;
Window(h, t) == IF t <= h.until THEN Max(h.keep, h.old) ELSE h.keep

\* Every save after this moment can be restored.
\* @type: ($window, Int) => Int;
Begins(h, t) == Max(h.from, t - Window(h, t))

\* A node with the setting new takes over the actor. Its clock says t.
\* @type: ($window, Int, Int) => $window;
ChangeSetting(h, new, t) ==
    LET w        == Window(h, t)
        over     == t > h.until
        old0     == IF over THEN 0 ELSE h.old
        until0   == IF over THEN 0 ELSE h.until
        shorter  == new < h.keep /\ Mistake /= "a shorter window counts at once"
        old1     == IF shorter THEN Max(old0, h.keep) ELSE old0
        until1   == IF shorter THEN Max(until0, t + h.keep) ELSE until0
        longer   == new > w /\ Mistake /= "from is forgotten"
    IN  [ keep  |-> new,
          from  |-> IF longer THEN Max(h.from, t - w) ELSE h.from,
          old   |-> IF old1 <= new THEN 0 ELSE old1,
          until |-> IF old1 <= new THEN 0 ELSE until1 ]
=============================================================================
