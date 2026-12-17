--------------------------- MODULE SnapshotRC -----------------------------
EXTENDS Integers, Sequences, FiniteSets
CONSTANTS Limit, Fault
\* One identity, two snapshot IDs which can pin the same generation.
\* Changes to a snapshot consume a content generation. A pin is represented
\* by its source generation and the generation at which it was dropped.
VARIABLES liveTree, pinTree, versions, pins, floor, scan, applied, cleaned, count, refs, pending, stored
vars == <<liveTree,pinTree,versions,pins,floor,scan,applied,cleaned,count,refs,pending,stored>>
N == Len(versions)-1
Absent == 3
Live(g) == versions[g+1] \in {1,2}
ProtectedAt(a) == {p \in pins : p.drop > a /\ Live(p.src)}
Init ==
 /\ liveTree = FALSE /\ pinTree = FALSE
 /\ versions = <<Absent>> /\ pins = {} /\ floor = 0 /\ scan = {}
 /\ applied = 0 /\ cleaned = 0 /\ count = Absent /\ refs = 0
 /\ pending = FALSE /\ stored = FALSE

Write ==
 /\ N < Limit
 /\ \/ /\ versions[N+1] = Absent /\ versions' = Append(versions,1) /\ stored' = TRUE
    \/ /\ Live(N) /\ \E n \in 0..2 : versions' = Append(versions,n) /\ UNCHANGED stored
    \/ /\ versions[N+1] = 0 /\ versions' = Append(versions,0) /\ UNCHANGED stored
 /\ UNCHANGED <<pins,floor,scan,applied,cleaned,count,refs,pending>>
Catalog ==
 /\ N < Limit /\ versions' = Append(versions,versions[N+1])
 /\ \/ /\ Cardinality(pins) < 2
       /\ \E g \in 0..N :
          /\ g >= floor \/ Fault = "LateCapture"
          /\ pins' = pins \cup {[id |-> N+1, src |-> g, drop |-> Limit+1]}
    \/ \E p \in pins :
          /\ p.drop > Limit
          /\ pins' = (pins \ {p}) \cup {[p EXCEPT !.drop = N+1]}
 /\ UNCHANGED <<floor,scan,applied,cleaned,count,refs,pending,stored>>
\* Retention admits any contiguous prefix. The floor and catalog are
\* captured by R. Later writes and drops may race with the independent G CAS.
BeginR ==
 /\ scan = {} /\ ~pending
 /\ \E cut \in (applied+1)..N :
     /\ scan' = {[endGen |-> cut, captured |-> pins, base |-> applied]}
     /\ floor' = N
 /\ UNCHANGED <<versions,pins,applied,cleaned,count,refs,pending,stored>>
InstallG ==
 /\ \E s \in scan :
    LET t == s.endGen
        c == versions[t+1]
        b == CHOOSE g \in 1..t : Live(g) /\ ~Live(g-1)
        d == CHOOSE g \in 1..t : ~Live(g) /\ Live(g-1)
        selected == {p \in s.captured :
              /\ b <= p.src /\ (p.src < d \/ (Fault = "Inclusive" /\ p.src = d))
              /\ p.drop > (IF Fault = "NoRetention" THEN Limit ELSE t)}
        released == {p \in s.captured : applied < p.drop /\ p.drop <= t /\ b <= p.src /\ p.src < d}
        remaining == IF c # 0 THEN 0 ELSE
           IF count # 0 THEN
             IF Fault = "Dedup" THEN Cardinality({p.src : p \in selected})
             ELSE Cardinality(selected)
           ELSE refs - (IF Fault = "DoubleDrop" THEN 2 ELSE 1)*Cardinality(released)
    IN /\ liveTree' = (Live(t) \/ (Fault = "KeepLive" /\ liveTree))
       /\ pinTree' = (remaining > 0 /\ Fault # "LosePin")
       /\ s.base = applied /\ applied' = t /\ count' = c /\ refs' = remaining
       /\ pending' = TRUE
 /\ UNCHANGED <<versions,pins,floor,scan,cleaned,stored>>
FinishR ==
 /\ \E s \in scan : applied = s.endGen
 /\ scan' = {}
 /\ UNCHANGED <<versions,pins,floor,applied,cleaned,count,refs,pending,stored>>
Delete ==
 /\ pending /\ scan = {} /\ stored /\ count = 0 /\ refs = 0
 /\ stored' = FALSE
 /\ UNCHANGED <<versions,pins,floor,scan,applied,cleaned,count,refs,pending>>
AckG ==
 /\ pending /\ scan = {}
 /\ (~stored \/ count # 0 \/ refs # 0 \/ Fault = "EarlyAck")
 /\ pending' = FALSE /\ cleaned' = applied
 /\ UNCHANGED <<versions,pins,floor,scan,applied,count,refs,stored>>
Next == InstallG \/ ((Write \/ Catalog \/ BeginR \/ FinishR \/ Delete \/ AckG) /\ UNCHANGED <<liveTree,pinTree>>)
Partition == liveTree = Live(applied) /\ pinTree = (refs > 0) /\ ~(liveTree /\ pinTree)
Spec == Init /\ [][Next]_vars
Exact == refs = (IF count = 0 THEN Cardinality(ProtectedAt(applied)) ELSE 0)
Coverage == cleaned <= applied /\ applied <= floor /\ floor <= N /\ count = versions[applied+1]
Protected == (Live(N) \/ ProtectedAt(applied) # {}) => stored
Drained == (~pending /\ count = 0 /\ refs = 0) => ~stored
=============================================================================
