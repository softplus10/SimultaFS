-------------------------- MODULE SplitOrphan ------------------------------
EXTENDS Naturals
CONSTANT Fault
\* One GC page P reserved and uploaded before the deadline. GC may stall
\* after preparing P. A second collector can finish the same scan without P.
\* One round, no late PUTs, no UUID reuse. The reservation for P is retained
\* until its absence is confirmed. The normal namespace cannot reference P.
VARIABLES r, closed, grev, points, plan, sweep, stored
vars == <<r,closed,grev,points,plan,sweep,stored>>
Init ==
 /\ r = "idle" /\ closed = FALSE /\ grev = 0 /\ points = FALSE /\ plan = "none"
 /\ sweep = "none" /\ stored = TRUE
StartR ==
 /\ r = "idle" /\ r' = "scanning"
 /\ UNCHANGED <<closed,grev,points,plan,sweep,stored>>
Prepare ==
 /\ r = "scanning" /\ grev = 0 /\ plan = "none"
 /\ (~closed \/ Fault = "IgnoreEpoch")
 /\ plan' = "prepared"
 /\ UNCHANGED <<r,closed,grev,points,sweep,stored>>
InstallG ==
 /\ plan = "prepared" /\ grev = 0
 /\ points' = TRUE /\ grev' = 1 /\ plan' = "used"
 /\ UNCHANGED <<r,closed,sweep,stored>>
PeerG ==
 /\ r = "scanning" /\ grev = 0
 /\ grev' = 1
 /\ UNCHANGED <<r,closed,points,plan,sweep,stored>>
FinishR ==
 /\ r = "scanning" /\ (grev = 1 \/ Fault = "SkipPeerCAS")
 /\ r' = "done"
 /\ UNCHANGED <<closed,grev,points,plan,sweep,stored>>
CloseEpochR ==
 /\ ~closed /\ (r # "scanning" \/ Fault = "CloseDuringScan")
 /\ closed' = TRUE
 /\ UNCHANGED <<r,grev,points,plan,sweep,stored>>
MarkG ==
 /\ closed /\ sweep = "none" /\ ~points
 /\ sweep' = "ready"
 /\ UNCHANGED <<r,closed,grev,points,plan,stored>>
Sweep ==
 /\ sweep = "ready" /\ stored /\ stored' = FALSE
 /\ UNCHANGED <<r,closed,grev,points,plan,sweep>>
Next == StartR \/ Prepare \/ InstallG \/ PeerG \/ FinishR \/ CloseEpochR \/ MarkG \/ Sweep
Spec == Init /\ [][Next]_vars
Intact == points => stored
============================================================================
