--------------------------- MODULE EpochCollision -------------------------
EXTENDS Naturals
CONSTANT Fault
W == {1,2}
E == {1,2,3}
U == {1,2}
Keys == E \X U
Addr(e,u) == <<IF Fault = "AliasEpoch" THEN 1 ELSE e,u>>
VARIABLES current, closed, stage, epoch, uuid, store, retired, deletes, logs
vars == <<current,closed,stage,epoch,uuid,store,retired,deletes,logs>>
Key(w) == Addr(epoch[w],uuid[w])
Init ==
 /\ current = 1 /\ closed = 0 /\ stage = [i \in W |-> "local"]
 /\ epoch = [i \in W |-> 1] /\ uuid = [i \in W |-> 1]
 /\ store = [k \in Keys |-> 0] /\ logs = {} /\ retired = {} /\ deletes = {}
Reserve(w,u) ==
 /\ stage[w] = "local"
 /\ stage' = [stage EXCEPT ![w] = "reserved"]
 /\ epoch' = [epoch EXCEPT ![w] = current]
 /\ uuid' = [uuid EXCEPT ![w] = u]
 /\ logs' = logs \cup {<<current,u>>}
 /\ UNCHANGED <<current,closed,store,retired,deletes>>
Put(w) ==
 /\ stage[w] = "reserved"
 /\ store[Key(w)] = 0 \/ Fault \in {"Overwrite","Adopt"}
 /\ stage' = [stage EXCEPT ![w] = "prepared"]
 /\ store' = IF store[Key(w)] = 0 \/ Fault = "Overwrite"
             THEN [store EXCEPT ![Key(w)] = w] ELSE store
 /\ UNCHANGED <<current,closed,epoch,uuid,logs,retired,deletes>>
Retry(w) ==
 /\ stage[w] \in {"reserved","prepared"}
 /\ epoch[w] <= closed \/ (stage[w] = "reserved" /\ store[Key(w)] # 0)
 /\ stage' = [stage EXCEPT ![w] = "local"]
 /\ UNCHANGED <<current,closed,epoch,uuid,store,logs,retired,deletes>>
Commit(w) ==
 /\ stage[w] = "prepared"
 /\ (closed < epoch[w] /\ (Fault # "CurrentOnly" \/ epoch[w] = current)) \/ Fault = "StaleCAS"
 /\ stage' = [stage EXCEPT ![w] = "live"]
 /\ UNCHANGED <<current,closed,epoch,uuid,store,logs,retired,deletes>>
Retire(w) ==
 /\ stage[w] = "live"
 /\ stage' = [stage EXCEPT ![w] = "done"]
 /\ retired' = retired \cup {<<epoch[w],uuid[w]>>}
 /\ UNCHANGED <<current,closed,epoch,uuid,store,logs,deletes>>
Advance ==
 /\ current < 3 /\ current' = current + 1 /\ closed' = current - 1
 /\ UNCHANGED <<stage,epoch,uuid,store,logs,retired,deletes>>
Select(k) ==
 /\ k \in logs
 /\ k[1] <= closed \/ (k \in retired /\ Fault = "EarlyRetire")
 /\ \A w \in W : stage[w] = "live" => <<epoch[w],uuid[w]>> # k
 /\ deletes' = deletes \cup {Addr(k[1],k[2])}
 /\ UNCHANGED <<current,closed,stage,epoch,uuid,store,logs,retired>>
Delete(k) ==
 /\ k \in deletes /\ store[k] # 0
 /\ store' = [store EXCEPT ![k] = 0]
 /\ UNCHANGED <<current,closed,stage,epoch,uuid,logs,retired,deletes>>
Next == Advance \/ (\E k \in Keys : Select(k) \/ Delete(k))
        \/ (\E w \in W : (\E u \in U : Reserve(w,u)) \/ Put(w) \/ Retry(w) \/ Commit(w) \/ Retire(w))
Spec == Init /\ [][Next]_vars
\* Scans between ticks leave both epoch boundaries unchanged (stuttering).
\* In particular, rotation alone must never disable an open preparation.
Publishable == \A w \in W : (stage[w] = "prepared" /\ closed < epoch[w]) => ENABLED Commit(w)
Covered == \A w \in W : stage[w] # "local" => <<epoch[w],uuid[w]>> \in logs
Intact == \A w \in W : stage[w] = "live" => store[Key(w)] = w
=============================================================================
