-------------------------- MODULE WalReservation --------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLES current, attempt, uploaded, durable, ledger, acked, crashed
vars == <<current,attempt,uploaded,durable,ledger,acked,crashed>>
Init == /\ current = 1 /\ attempt = 0 /\ uploaded = {}
        /\ durable = TRUE /\ ledger = 0 /\ acked = FALSE /\ crashed = FALSE
Prepare == /\ durable /\ ledger = 0 /\ attempt # current
           /\ attempt' = current
           /\ UNCHANGED <<current,uploaded,durable,ledger,acked,crashed>>
Put == /\ attempt > 0 /\ durable /\ ledger = 0
       /\ uploaded' = uploaded \cup {attempt}
       /\ durable' = (Fault # "EarlyDrop")
       /\ UNCHANGED <<current,attempt,ledger,acked,crashed>>
Advance == /\ current = 1 /\ current' = 2
           /\ UNCHANGED <<attempt,uploaded,durable,ledger,acked,crashed>>
Crash == /\ ~crashed /\ crashed' = TRUE /\ attempt' = 0
         /\ UNCHANGED <<current,uploaded,durable,ledger,acked>>
Commit == /\ ledger = 0 /\ attempt > 0 /\ attempt \in uploaded
          /\ (attempt = current \/ Fault = "Stale")
          /\ ledger' = attempt
          /\ UNCHANGED <<current,attempt,uploaded,durable,acked,crashed>>
Ack == /\ ledger > 0 /\ ~acked /\ acked' = TRUE /\ durable' = FALSE
       /\ UNCHANGED <<current,attempt,uploaded,ledger,crashed>>
Sweep == /\ current = 2 /\ 1 \in uploaded
         /\ (ledger # 1 \/ Fault = "IgnoreLedger")
         /\ uploaded' = uploaded \ {1}
         /\ UNCHANGED <<current,attempt,durable,ledger,acked,crashed>>
Next == Prepare \/ Put \/ Advance \/ Crash \/ Commit \/ Ack \/ Sweep
Spec == Init /\ [][Next]_vars
Replayable == (ledger = 0 => durable) /\ (ledger > 0 => ledger \in uploaded)
              /\ (ledger # 1 \/ current = 1 \/ 1 \in uploaded)
Fenced == [][ledger = 0 /\ ledger' > 0 => ledger' = current]_vars
=============================================================================
