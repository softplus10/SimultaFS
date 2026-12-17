-------------------------- MODULE WalReservation --------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLES wal, hold, uploaded, closed, root, other, plan, deleted
vars == <<wal,hold,uploaded,closed,root,other,plan,deleted>>
Init == /\ wal = FALSE /\ hold = FALSE /\ uploaded = FALSE /\ closed = FALSE /\ root = FALSE
        /\ other = FALSE /\ plan = "none" /\ deleted = FALSE
Reserve == /\ ~wal /\ wal' = TRUE /\ hold' = (Fault # "Unpinned")
           /\ UNCHANGED <<uploaded,closed,root,other,plan,deleted>>
Put == /\ wal /\ ~uploaded /\ uploaded' = TRUE
       /\ UNCHANGED <<wal,hold,closed,root,other,plan,deleted>>
Close == /\ uploaded /\ ~closed /\ closed' = TRUE
         /\ UNCHANGED <<wal,hold,uploaded,root,other,plan,deleted>>
Mark == /\ closed /\ plan = "none"
        /\ plan' = IF root \/ (hold /\ Fault # "IgnoreHold") THEN "keep" ELSE "delete"
        /\ UNCHANGED <<wal,hold,uploaded,closed,root,other,deleted>>
Append == /\ ~other /\ other' = TRUE
          /\ UNCHANGED <<wal,hold,uploaded,closed,root,plan,deleted>>
Replay == /\ uploaded /\ ~root /\ root' = TRUE
          /\ UNCHANGED <<wal,hold,uploaded,closed,other,plan,deleted>>
Ack == /\ hold /\ (root \/ Fault = "EarlyRelease") /\ hold' = FALSE
       /\ UNCHANGED <<wal,uploaded,closed,root,other,plan,deleted>>
Sweep == /\ plan = "delete" /\ deleted' = TRUE
         /\ UNCHANGED <<wal,hold,uploaded,closed,root,other,plan>>
Next == Reserve \/ Put \/ Close \/ Mark \/ Append \/ Replay \/ Ack \/ Sweep
Spec == Init /\ [][Next]_vars
Replayable == (root \/ wal) => ~deleted
=============================================================================
