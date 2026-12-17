---------------------------- MODULE PackRetry ----------------------------
EXTENDS Naturals
CONSTANT Fault

\* Two dirty ranges already sealed in different open epochs. A physical
\* identity is abstracted by (range, epoch) since a range is replaced only
\* after its old epoch closes. EpochCollision covers within-epoch collisions.
Parts == 1..2
Keys(p) == {<<i, p[i]>> : i \in Parts}
VARIABLES closed, pack, stored, phase, pending, receipt
vars == <<closed, pack, stored, phase, pending, receipt>>
Init ==
    /\ closed = 0
    /\ pack = [i \in Parts |-> i]
    /\ stored = Keys(pack)
    /\ phase = "publish"
    /\ pending = {}
    /\ receipt = {}

Tick ==
    /\ closed < 3
    /\ closed' = closed + 1
    /\ UNCHANGED <<pack, stored, phase, pending, receipt>>

Sweep ==
    \E k \in stored \ receipt :
        /\ k[2] <= closed
        /\ stored' = stored \ {k}
        /\ UNCHANGED <<closed, pack, phase, pending, receipt>>

Expired == {i \in Parts : pack[i] <= closed}
Publish ==
    /\ phase = "publish"
    /\ UNCHANGED <<closed, pack, stored, pending>>
    /\ IF Expired = {} \/ Fault = "Bypass"
       THEN /\ receipt' = Keys(pack)
            /\ phase' \in {"done", "uncertain"}
       ELSE /\ phase' = IF Fault = "Latch" THEN "failed" ELSE "reserve"
            /\ UNCHANGED receipt

Resolve ==
    /\ phase = "uncertain"
    /\ phase' = IF Fault = "Replay" /\ Expired # {} THEN "reserve" ELSE "done"
    /\ UNCHANGED <<closed, pack, stored, pending, receipt>>

\* A closed grant is definitive only after resolving the previous CAS.
\* The local spool still holds the dirty bytes. Acknowledged reservations
\* precede replacement PUTs. The epoch may close again even during retry.
Reserve ==
    /\ phase = "reserve"
    /\ pack' = [i \in Parts |-> IF i \in Expired \/ Fault = "ResetAll"
                                 THEN closed + 2 ELSE pack[i]]
    /\ pending' = {<<i, closed + 2>> : i \in (IF Fault = "ResetAll" THEN Parts ELSE Expired)}
    /\ phase' = "upload"
    /\ UNCHANGED <<closed, stored, receipt>>

Upload ==
    /\ phase = "upload"
    /\ stored' = stored \cup pending
    /\ pending' = {}
    /\ phase' = "publish"
    /\ UNCHANGED <<closed, pack, receipt>>

Writer == Publish \/ Resolve \/ Reserve \/ Upload
Next == Tick \/ Sweep \/ Writer
Spec == Init /\ [][Next]_vars /\ WF_vars(Writer)
Completes == <>(phase = "done")
Intact == receipt \subseteq stored
NoLatch == phase # "failed"
Once == receipt # {} => phase \in {"done", "uncertain"}
Selective == [][\A i \in Parts : pack[i] > closed => pack'[i] = pack[i]]_vars
=============================================================================
