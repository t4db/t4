---------------------------- MODULE FastTakeover ----------------------------
(***************************************************************************)
(* Fast takeover with follower promises (docs/design/fast-takeover.md).    *)
(*                                                                         *)
(* Time is global and every node reads it exactly: monotonic clocks whose  *)
(* rates differ by less than TakeoverAfter - PromiseTTL over a promise.    *)
(* Messages may be delayed, reordered, duplicated or lost; nodes may pause *)
(* (take no steps) or restart. Writes are left out: the election fence    *)
(* keeps a deposed leader from acknowledging them, whatever its lease.     *)
(* The property is about reads: a node that passes checkLease holds the    *)
(* latest term in the lock.                                                *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS Nodes,
          PromiseTTL,     \* a follower's promise not to take over, after it receives a heartbeat
          TakeoverAfter,  \* silence after which a listed follower may take over
          LockTTL,        \* validity of a lock write, from when it started
          Margin,         \* leaseSafetyMargin: the lock lease ends this long before validity
          MaxTime, MaxTerm

None == -100

VARIABLES now,
          lock,      \* [owner, term, list, validUntil]
          role,      \* "F" or "L"
          term,      \* highest term a node has seen; the term it leads if role = "L"
          leaseStart,\* start of the leader's last lock write it knows landed
          believed,  \* list as the leader last saw it written
          counted,   \* followers whose promises the leader's lease depends on
          promise,   \* promise[l][f]: latest send time of a heartbeat of l's term that f answered
          heard,     \* when a node last received a heartbeat of heardTerm, in this process
          heardTerm,
          hbSent,    \* heartbeats sent: <<leader, term, sentAt>>
          prSent,    \* answers: <<follower, leader, term, sentAt>>
          fastTakeovers \* history: takeovers made before the lock's validity ended

vars == <<now, lock, role, term, leaseStart, believed, counted, promise,
          heard, heardTerm, hbSent, prSent, fastTakeovers>>

Init ==
    \E n0 \in Nodes:
        /\ now = 0
        /\ lock = [owner |-> n0, term |-> 1, list |-> {}, validUntil |-> LockTTL]
        /\ role = [n \in Nodes |-> IF n = n0 THEN "L" ELSE "F"]
        /\ term = [n \in Nodes |-> IF n = n0 THEN 1 ELSE 0]
        /\ leaseStart = [n \in Nodes |-> IF n = n0 THEN 0 ELSE None]
        /\ believed = [n \in Nodes |-> {}]
        /\ counted = [n \in Nodes |-> {}]
        /\ promise = [n \in Nodes |-> [m \in Nodes |-> None]]
        /\ heard = [n \in Nodes |-> None]
        /\ heardTerm = [n \in Nodes |-> 0]
        /\ hbSent = {}
        /\ prSent = {}
        /\ fastTakeovers = 0

Tick == /\ now < MaxTime
        /\ now' = now + 1
        /\ UNCHANGED <<lock, role, term, leaseStart, believed, counted, promise,
                       heard, heardTerm, hbSent, prSent, fastTakeovers>>

\* checkLease: the lock lease holds and every counted follower's promise runs.
CanServe(l) ==
    /\ role[l] = "L"
    /\ leaseStart[l] # None
    /\ now < leaseStart[l] + LockTTL - Margin
    /\ \A f \in counted[l]: now < promise[l][f] + PromiseTTL

SendHeartbeat(l) ==
    /\ role[l] = "L"
    /\ hbSent' = hbSent \cup {<<l, term[l], now>>}
    /\ UNCHANGED <<now, lock, role, term, leaseStart, believed, counted, promise,
                   heard, heardTerm, prSent, fastTakeovers>>

\* A follower answers a heartbeat of its term or a later one, and promises.
ReceiveHeartbeat(f) ==
    \E hb \in hbSent:
        LET l == hb[1] t == hb[2] s == hb[3] IN
        /\ role[f] = "F"
        /\ l # f
        /\ t >= term[f]
        /\ t >= heardTerm[f]
        /\ heard' = [heard EXCEPT ![f] = now]
        /\ heardTerm' = [heardTerm EXCEPT ![f] = t]
        /\ term' = [term EXCEPT ![f] = t]
        /\ prSent' = prSent \cup {<<f, l, t, s>>}
        /\ UNCHANGED <<now, lock, role, leaseStart, believed, counted, promise, hbSent, fastTakeovers>>

ReceivePromise(l) ==
    \E pr \in prSent:
        LET f == pr[1] t == pr[3] s == pr[4] IN
        /\ pr[2] = l
        /\ role[l] = "L"
        /\ t = term[l]
        /\ s > promise[l][f]
        /\ promise' = [promise EXCEPT ![l][f] = s]
        /\ UNCHANGED <<now, lock, role, term, leaseStart, believed, counted,
                       heard, heardTerm, hbSent, prSent, fastTakeovers>>

\* A lock write by the leader: renewal, listing or removal. It is conditional
\* on the lock still being its own. It may land and be acknowledged, land
\* unacknowledged, or not land; an added follower counts from the attempt on,
\* a removed one only once the leader saw the write land.
LockWrite(l) ==
    \E new \in SUBSET (Nodes \ {l}):
        /\ role[l] = "L"
        /\ lock.owner = l /\ lock.term = term[l]
        /\ \A f \in new \ believed[l]: promise[l][f] # None   \* only followers that promise are listed
        /\ \/ /\ lock' = [lock EXCEPT !.list = new, !.validUntil = now + LockTTL]
              /\ leaseStart' = [leaseStart EXCEPT ![l] = now]
              /\ believed' = [believed EXCEPT ![l] = new]
              /\ counted' = [counted EXCEPT ![l] = new]
           \/ /\ lock' = [lock EXCEPT !.list = new, !.validUntil = now + LockTTL]
              /\ counted' = [counted EXCEPT ![l] = @ \cup new]
              /\ UNCHANGED <<leaseStart, believed>>
           \/ /\ counted' = [counted EXCEPT ![l] = @ \cup new]
              /\ UNCHANGED <<lock, leaseStart, believed>>
        /\ UNCHANGED <<now, role, term, promise, heard, heardTerm, hbSent, prSent, fastTakeovers>>

\* A leader that reads the lock and finds a later term steps down.
StepDown(l) ==
    /\ role[l] = "L"
    /\ lock.term > term[l]
    /\ role' = [role EXCEPT ![l] = "F"]
    /\ leaseStart' = [leaseStart EXCEPT ![l] = None]
    /\ counted' = [counted EXCEPT ![l] = {}]
    /\ believed' = [believed EXCEPT ![l] = {}]
    /\ UNCHANGED <<now, lock, term, promise, heard, heardTerm, hbSent, prSent, fastTakeovers>>

FastRule(f) ==
    /\ f \in lock.list
    /\ heard[f] # None
    /\ heardTerm[f] = lock.term
    /\ now - heard[f] >= TakeoverAfter

SlowRule == now > lock.validUntil

\* The read of the lock and the conditional write are one step: the ETag
\* makes them atomic.
TakeOver(f) ==
    /\ role[f] = "F"
    /\ lock.owner # f
    /\ lock.term < MaxTerm
    /\ FastRule(f) \/ SlowRule
    /\ lock' = [owner |-> f, term |-> lock.term + 1, list |-> {}, validUntil |-> now + LockTTL]
    /\ role' = [role EXCEPT ![f] = "L"]
    /\ term' = [term EXCEPT ![f] = lock.term + 1]
    /\ leaseStart' = [leaseStart EXCEPT ![f] = now]
    /\ believed' = [believed EXCEPT ![f] = {}]
    /\ counted' = [counted EXCEPT ![f] = {}]
    /\ promise' = [promise EXCEPT ![f] = [m \in Nodes |-> None]]
    /\ fastTakeovers' = IF SlowRule THEN fastTakeovers ELSE fastTakeovers + 1
    /\ UNCHANGED <<now, heard, heardTerm, hbSent, prSent>>

\* A process restart keeps the term (it is on disk) and loses the rest.
Restart(n) ==
    /\ role' = [role EXCEPT ![n] = "F"]
    /\ leaseStart' = [leaseStart EXCEPT ![n] = None]
    /\ believed' = [believed EXCEPT ![n] = {}]
    /\ counted' = [counted EXCEPT ![n] = {}]
    /\ promise' = [promise EXCEPT ![n] = [m \in Nodes |-> None]]
    /\ heard' = [heard EXCEPT ![n] = None]
    /\ heardTerm' = [heardTerm EXCEPT ![n] = 0]
    /\ UNCHANGED <<now, lock, term, hbSent, prSent, fastTakeovers>>

Next ==
    \/ Tick
    \/ \E n \in Nodes:
        \/ SendHeartbeat(n) \/ ReceiveHeartbeat(n) \/ ReceivePromise(n)
        \/ LockWrite(n) \/ StepDown(n) \/ TakeOver(n) \/ Restart(n)

Symmetry == Permutations(Nodes)

Spec == Init /\ [][Next]_vars

\* The safety property: a node that would serve a linearizable read holds the
\* latest term.
ReadSafe == \A l \in Nodes: CanServe(l) => lock.term = term[l]

\* Reachability checks, expected to be violated (FastTakeover-reach.cfg):
\* a listed follower takes over before the lock's validity ends, and a leader
\* serves reads while it counts a follower's promise.
NoFastTakeover == fastTakeovers = 0
NoServeWithPromises == ~(\E l \in Nodes: CanServe(l) /\ counted[l] # {})

=============================================================================
