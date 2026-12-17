--------------------------- MODULE GenerationRC ---------------------------
EXTENDS Naturals, Sequences
CONSTANTS Limit, Fault
\* One immutable identity, up to two owners. Ghost versions survive truncation.
VARIABLES versions, snaps, floor, suffix, rc, applied, expiry, scan, plan, stored
vars == <<versions, snaps, floor, suffix, rc, applied, expiry, scan, plan, stored>>
Absent == 3
Gen == Len(versions) - 1
HeadRC == versions[Gen + 1]
Pos(n) == n \in {1,2}
LiveAt(g) == Pos(versions[g+1])
Init ==
  /\ versions = <<Absent>> /\ snaps = {} /\ floor = 0
  /\ suffix = <<>> /\ rc = Absent /\ applied = 0 /\ expiry = 0
  /\ scan = {} /\ plan = FALSE /\ stored = FALSE

\* Log the resulting multiplicity. Rust carries the signed change and birth bit.
Publish ==
  /\ Gen < Limit
  /\ \/ /\ HeadRC = Absent /\ versions' = Append(versions,1) /\ stored' = TRUE
     \/ /\ Pos(HeadRC)
        /\ \E n \in 0..2 : versions' = Append(versions,n)
        /\ UNCHANGED stored
     \/ /\ HeadRC = 0 /\ Fault = "Revive"
        /\ versions' = Append(versions,1) /\ UNCHANGED stored
  /\ suffix' = Append(suffix,HeadRC')
  /\ UNCHANGED <<snaps,floor,rc,applied,expiry,scan,plan>>

\* T0 may predate catalog CAS. Catalog-only changes stutter on this identity.
Capture ==
  /\ \E g \in 0..Gen :
        /\ g >= floor \/ Fault = "OldCapture"
        /\ snaps' = snaps \cup {g}
  /\ UNCHANGED <<versions,floor,suffix,rc,applied,expiry,scan,plan,stored>>
Drop ==
  /\ \E g \in snaps : snaps' = snaps \ {g}
  /\ UNCHANGED <<versions,floor,suffix,rc,applied,expiry,scan,plan,stored>>

\* The winning Install consumes the exact scan once. Appends can continue.
Begin ==
  /\ scan = {} /\ ~plan
  /\ floor' = Gen
  /\ scan' = {[cut |-> Gen, pins |-> snaps]}
  /\ UNCHANGED <<versions,snaps,suffix,rc,applied,expiry,plan,stored>>
FirstZero(k) == CHOOSE i \in 1..k :
    /\ suffix[i] = 0 /\ \A j \in 1..(i-1) : suffix[j] # 0
Install ==
  /\ \E s \in scan :
     LET k == s.cut - applied
         effective == IF k = 0 THEN rc ELSE suffix[k]
         death == IF expiry # 0 THEN expiry ELSE
                    IF effective = 0 THEN applied + FirstZero(k) ELSE 0
         protected == \E g \in s.pins : LiveAt(g)
     IN /\ applied' = s.cut /\ rc' = effective /\ expiry' = death
        /\ suffix' = IF Fault = "LoseSuffix" THEN <<>> ELSE SubSeq(suffix,k+1,Len(suffix))
        /\ plan' = (stored /\ death # 0 /\ death <= floor
                      /\ (~protected \/ Fault = "SkipPins"))
  /\ scan' = {}
  /\ UNCHANGED <<versions,snaps,floor,stored>>
Delete ==
  /\ plan /\ stored /\ stored' = FALSE
  /\ UNCHANGED <<versions,snaps,floor,suffix,rc,applied,expiry,scan,plan>>
Ack ==
  /\ plan /\ ~stored /\ plan' = FALSE /\ rc' = Absent /\ expiry' = 0
  /\ UNCHANGED <<versions,snaps,floor,suffix,applied,scan,stored>>
Next == Publish \/ Capture \/ Drop \/ Begin \/ Install \/ Delete \/ Ack
Spec == Init /\ [][Next]_vars
ExactPrefix ==
  /\ applied <= floor /\ floor <= Gen
  /\ suffix = SubSeq(versions, applied+2, Len(versions))
  /\ rc = versions[applied+1] \/ (rc = Absent /\ ~stored /\ versions[applied+1] = 0)
Terminal == \A g \in 0..Gen : versions[g+1] = 0 => HeadRC = 0
Expiration == IF rc = 0 THEN
    /\ expiry \in 1..applied /\ LiveAt(expiry-1) /\ ~LiveAt(expiry)
    ELSE expiry = 0
Protected == (LiveAt(Gen) \/ (\E g \in snaps : LiveAt(g))) => (stored /\ ~plan)
=============================================================================
