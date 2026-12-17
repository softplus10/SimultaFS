-------------------------- MODULE WalRetirement ---------------------------
EXTENDS Naturals
CONSTANT Fault
\* A worker holds a pending manifest while a peer can complete the same
\* manifest, unseal the ID and allow a new binding with the same logical ID.
VARIABLES binding, pending, sealed, base, checked, published
vars == <<binding,pending,sealed,base,checked,published>>
Init == /\ binding = "old" /\ pending = TRUE /\ sealed = TRUE /\ published = FALSE
        /\ base = "none" /\ checked = FALSE
PeerDelete == /\ pending /\ binding = "old" /\ binding' = "empty"
              /\ UNCHANGED <<pending,sealed,base,checked,published>>
AckG == /\ pending /\ binding = "empty" /\ pending' = FALSE
        /\ UNCHANGED <<binding,sealed,base,checked,published>>
Unseal == /\ sealed /\ (~pending \/ Fault = "EarlyReuse")
          /\ sealed' = FALSE
          /\ UNCHANGED <<binding,pending,base,checked,published>>
Publish == /\ ~sealed /\ binding = "empty" /\ ~published
           /\ binding' = "new" /\ published' = TRUE
           /\ UNCHANGED <<pending,sealed,base,checked>>
ReadR == /\ base = "none" /\ base' = binding
         /\ UNCHANGED <<binding,pending,sealed,checked,published>>
CheckG == /\ base # "none" /\ ~checked
          /\ (pending \/ Fault = "SkipCheck") /\ checked' = TRUE
          /\ UNCHANGED <<binding,pending,sealed,base,published>>
DeleteCAS == /\ checked /\ base # "empty"
             /\ (base = binding \/ Fault = "Rebase")
             /\ binding' = "empty"
             /\ UNCHANGED <<pending,sealed,base,checked,published>>
Next == PeerDelete \/ AckG \/ Unseal \/ Publish \/ ReadR \/ CheckG \/ DeleteCAS
Spec == Init /\ [][Next]_vars
Intact == published => binding = "new"
=============================================================================
