--------------------------- MODULE Reservation ---------------------------
EXTENDS Naturals

\* One epoch, two independently acknowledged logs, unique physical keys.
\* The winning root needs a pack, a delta and two GC pages. A prepared
\* spill can be discarded. The writer can abandon any subset before CAS.
\* No delayed PUT: every log/member PUT linearizes before the deadline.
\* Successful writes are visible to subsequent reads. Failed operations
\* that make no durable change can stutter. Each delete is independent.
CONSTANT Fault
Data == {"pack", "spill"}
Control == {"delta", "rcPage", "expirationPage"}
Batches == {Data, Control}
Required == {"pack"} \cup Control
Keys == UNION Batches

VARIABLES logs, acked, uploaded, stored, writer, base,
          expired, closed, gcBase, rc, absent, restarted
vars == <<logs, acked, uploaded, stored, writer, base,
          expired, closed, gcBase, rc, absent, restarted>>

\* Each transition of this pair is unique, so it models an exact root ETag.
Root == <<closed, rc>>
Init ==
    /\ logs = {} /\ acked = {} /\ uploaded = {} /\ stored = {}
    /\ writer = "uploading" /\ base = <<>>
    /\ expired = FALSE /\ closed = FALSE /\ gcBase = <<>> /\ rc = "unseen"
    /\ absent = {} /\ restarted = FALSE

\* The log PUT can succeed durably without the writer receiving its ACK.
PutLog(b) ==
    /\ writer = "uploading" /\ ~expired /\ b \notin logs
    /\ logs' = logs \cup {b}
    /\ UNCHANGED <<acked, uploaded, stored, writer, base, expired, closed,
                   gcBase, rc, absent, restarted>>

AckLog(b) ==
    /\ writer = "uploading" /\ b \in logs \ acked
    /\ acked' = acked \cup {b}
    /\ UNCHANGED <<logs, uploaded, stored, writer, base, expired, closed,
                   gcBase, rc, absent, restarted>>

PutMember(k) ==
    /\ writer = "uploading" /\ ~expired /\ k \notin uploaded
    /\ k \in UNION (IF Fault = "beforeAck" THEN logs ELSE acked)
    /\ uploaded' = uploaded \cup {k} /\ stored' = stored \cup {k}
    /\ UNCHANGED <<logs, acked, writer, base, expired, closed,
                   gcBase, rc, absent, restarted>>

CrashWriter ==
    /\ writer \in {"uploading", "ready"} /\ writer' = "crashed"
    /\ UNCHANGED <<logs, acked, uploaded, stored, base, expired, closed,
                   gcBase, rc, absent, restarted>>

\* A prepared writer retains upload receipts, even if a sweep later
\* removes the bytes. Rechecking the epoch on rebase prevents late use.
Prepare ==
    /\ writer = "uploading" /\ Required \subseteq uploaded /\ ~closed
    /\ writer' = "ready" /\ base' = Root
    /\ UNCHANGED <<logs, acked, uploaded, stored, expired, closed,
                   gcBase, rc, absent, restarted>>

Rebase ==
    /\ writer = "ready" /\ base # Root
    /\ ~closed \/ Fault = "noFence"
    /\ base' = Root
    /\ UNCHANGED <<logs, acked, uploaded, stored, writer, expired, closed,
                   gcBase, rc, absent, restarted>>

PublishCAS ==
    /\ writer = "ready" /\ base = Root
    /\ writer' = "published" /\ rc' = "delta"
    /\ UNCHANGED <<logs, acked, uploaded, stored, base, expired, closed,
                   gcBase, absent, restarted>>

Deadline ==
    /\ ~expired /\ expired' = TRUE
    /\ UNCHANGED <<logs, acked, uploaded, stored, writer, base, closed,
                   gcBase, rc, absent, restarted>>

\* A losing closer must reload the winning root and retry the CAS.
ReadForClose ==
    /\ expired /\ ~closed /\ gcBase # Root /\ gcBase' = Root
    /\ UNCHANGED <<logs, acked, uploaded, stored, writer, base, expired,
                   closed, rc, absent, restarted>>

CloseCAS ==
    /\ expired /\ ~closed /\ gcBase = Root /\ closed' = TRUE
    /\ UNCHANGED <<logs, acked, uploaded, stored, writer, base, expired,
                   gcBase, rc, absent, restarted>>

\* Later maintenance commits from outside this epoch replace both pages
\* and their delta suffix. The pack may then reach zero. It is still owned
\* by used-object GC, whose actual retirement decisions are out of scope.
Maintain ==
    /\ rc \in {"delta", "checkpoint"}
    /\ rc' = IF rc = "delta" THEN "checkpoint" ELSE "zero"
    /\ UNCHANGED <<logs, acked, uploaded, stored, writer, base, expired,
                   closed, gcBase, absent, restarted>>

\* Independent oracle for the winning history and reachable GC metadata.
Owned == IF rc = "unseen" THEN {} ELSE {"pack"}
Marked == IF rc = "delta" THEN Control ELSE {}

\* Each sweep step consults a consistent post-close root. After closure
\* ownership cannot grow and marks can only shrink for this epoch.
Tracked ==
    CASE rc = "checkpoint" -> {"pack"}
      [] rc = "zero" /\ Fault # "forgetZero" -> {"pack"}
      [] rc = "delta" /\ Fault # "noOverlay" -> {"pack"}
      [] OTHER -> {}
Walk == IF Fault = "noMark" THEN {} ELSE Marked

DeleteOrphan(k) ==
    /\ closed /\ k \in stored \cap (UNION logs)
    /\ k \notin Tracked \cup Walk
    /\ stored' = stored \ {k}
    /\ UNCHANGED <<logs, acked, uploaded, writer, base, expired, closed,
                   gcBase, rc, absent, restarted>>

ConfirmAbsent(k) ==
    /\ closed /\ k \in (UNION logs) \ (stored \cup absent)
    /\ absent' = absent \cup {k}
    /\ UNCHANGED <<logs, acked, uploaded, stored, writer, base, expired,
                   closed, gcBase, rc, restarted>>

DropLog(b) ==
    /\ closed /\ b \in logs
    /\ b \subseteq (absent \cup Tracked)
       \/ (Fault = "earlyDrop" /\ b \cap Tracked # {})
    /\ logs' = logs \ {b}
    /\ UNCHANGED <<acked, uploaded, stored, writer, base, expired, closed,
                   gcBase, rc, absent, restarted>>

\* One collector restart can lose volatile evidence even after a DELETE.
RestartGC ==
    /\ ~restarted /\ restarted' = TRUE /\ absent' = {} /\ gcBase' = <<>>
    /\ UNCHANGED <<logs, acked, uploaded, stored, writer, base, expired,
                   closed, rc>>

Sweep ==
    \/ \E k \in Keys : DeleteOrphan(k) \/ ConfirmAbsent(k)
    \/ \E b \in Batches : DropLog(b)

Next ==
    \/ \E b \in Batches : PutLog(b) \/ AckLog(b)
    \/ \E k \in Keys : PutMember(k)
    \/ CrashWriter \/ Prepare \/ Rebase \/ PublishCAS \/ Maintain
    \/ Deadline \/ ReadForClose \/ CloseCAS \/ Sweep \/ RestartGC

\* No fairness for writer or compaction. Persistently marked control
\* pages keep their log until replacement. All other work must drain.
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Deadline) /\ WF_vars(ReadForClose)
        /\ WF_vars(CloseCAS) /\ WF_vars(Sweep)

AckBeforeUpload == uploaded \subseteq UNION acked
PublishedIntact == (Owned \cup Marked) \subseteq stored
ReservationCoverage == stored \subseteq (Owned \cup (UNION logs))
Cleanup == <>[](closed /\ stored = Owned \cup Marked
                /\ logs = {b \in Batches : b \cap Marked # {}})
==========================================================================
