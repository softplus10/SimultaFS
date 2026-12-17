-------------------------- MODULE WalReservation --------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLES current, closed, attempt, uploaded, durable, ledger, acked, crashed
vars == <<current,closed,attempt,uploaded,durable,ledger,acked,crashed>>
Init == /\ current = 1 /\ closed = 0 /\ attempt = 0 /\ uploaded = {}
        /\ durable = TRUE /\ ledger = 0 /\ acked = FALSE /\ crashed = FALSE
Prepare == /\ durable /\ ledger = 0 /\ attempt <= closed
           /\ attempt' = current
           /\ UNCHANGED <<current,closed,uploaded,durable,ledger,acked,crashed>>
Put == /\ attempt > 0 /\ durable /\ ledger = 0
       /\ uploaded' = uploaded \cup {attempt}
       /\ durable' = (Fault # "EarlyDrop")
       /\ UNCHANGED <<current,closed,attempt,ledger,acked,crashed>>
Advance == /\ current < 3 /\ current' = current + 1 /\ closed' = current - 1
           /\ UNCHANGED <<attempt,uploaded,durable,ledger,acked,crashed>>
Crash == /\ ~crashed /\ crashed' = TRUE /\ attempt' = 0
         /\ UNCHANGED <<current,closed,uploaded,durable,ledger,acked>>
Commit == /\ ledger = 0 /\ attempt > 0 /\ attempt \in uploaded
          /\ (attempt > closed \/ Fault = "Stale")
          /\ ledger' = attempt
          /\ UNCHANGED <<current,closed,attempt,uploaded,durable,acked,crashed>>
Ack == /\ ledger > 0 /\ ~acked /\ acked' = TRUE /\ durable' = FALSE
       /\ UNCHANGED <<current,closed,attempt,uploaded,ledger,crashed>>
Sweep == /\ closed = 1 /\ 1 \in uploaded
         /\ (ledger # 1 \/ Fault = "IgnoreLedger")
         /\ uploaded' = uploaded \ {1}
         /\ UNCHANGED <<current,closed,attempt,durable,ledger,acked,crashed>>
Next == Prepare \/ Put \/ Advance \/ Crash \/ Commit \/ Ack \/ Sweep
Spec == Init /\ [][Next]_vars
Replayable == (ledger = 0 => durable) /\ (ledger > 0 => ledger \in uploaded)
              /\ (ledger # 1 \/ closed = 0 \/ 1 \in uploaded)
Fenced == [][ledger = 0 /\ ledger' > 0 => ledger' > closed]_vars
=============================================================================
