--------------------------- MODULE RaftObjectStore ---------------------------
(***************************************************************************)
(* Object-storage jobs in Raft mode (docs/design/raft-mode.md).            *)
(*                                                                         *)
(* Raft commits sequences 1..N; every node applies the committed prefix    *)
(* in order. A leader uploads WAL segments of what it applied, writes      *)
(* checkpoints and manifest/latest, and garbage-collects after a manifest  *)
(* write. A deposed leader may go on doing all of this forever (worst      *)
(* case; CheckQuorum stops it in practice). Committed entries have the     *)
(* same bytes on every node, so a segment is just <<term, first, last>>.   *)
(*                                                                         *)
(* GC and replay follow the Go code: GCSegments (internal/wal/gc.go) ends  *)
(* a segment at the next key's first sequence in (term, first) order, and *)
(* replay (wal_replay.go) skips a term's entries from the lowest first     *)
(* sequence of any later term, and a segment's from the next segment of   *)
(* its term.                                                               *)
(*                                                                         *)
(* Property: restoring manifest/latest finds its checkpoint, and the WAL   *)
(* after it has no hole.                                                   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Nodes, N, MaxTerm,
          Order,  \* "seq": manifest ordered by sequence (proposed); "term": by term, then sequence (lock mode)
          Layout  \* "range": keys name first and last sequence, replay takes the union (proposed); "term": lock mode keys and cutoffs

None == <<0, 0>>

VARIABLES commit,   \* committed prefix 1..commit
          applied,  \* applied[n]
          lterm,    \* term n leads, 0 if it never led
          upTo,     \* last sequence n's uploader has uploaded
          lo,       \* first sequence still in n's Raft log
          gcSeq,    \* checkpoint sequence n may GC up to, after its manifest write; -1 if none
          segs,     \* WAL segments in object storage: <<term, first, last>>
          cps,      \* checkpoints in object storage: <<term, seq>>
          manifest, \* manifest/latest: <<term, seq>>, None if never written
          maxTerm

vars == <<commit, applied, lterm, upTo, lo, gcSeq, segs, cps, manifest, maxTerm>>

Max(a, b) == IF a > b THEN a ELSE b

\* (term, first) order of WAL keys and (term, seq) order of checkpoint keys.
Less(x, y) == x[1] < y[1] \/ (x[1] = y[1] /\ x[2] < y[2])

\* replay: a term's entries stop at the first sequence of any later term
Cutoff(t) == LET later == {g[2] : g \in {h \in segs : h[1] > t}}
             IN IF later = {} THEN N + 1
                ELSE CHOOSE m \in later : \A x \in later : m <= x
\* ... and a segment's stop at the next segment of its term
NextSameTerm(g) == LET nx == {h[2] : h \in {h \in segs : h[1] = g[1] /\ h[2] > g[2]}}
                   IN IF nx = {} THEN N + 1
                      ELSE CHOOSE m \in nx : \A x \in nx : m <= x
Covered(s) == \E g \in segs : g[2] <= s /\ s <= g[3]
                             /\ (Layout = "range" \/ (s < Cutoff(g[1]) /\ s < NextSameTerm(g)))
MaxCovered == LET c == {s \in 1..N : Covered(s)} IN
              IF c = {} THEN 0 ELSE CHOOSE m \in c : \A x \in c : x <= m

Newer(a, b) == IF Order = "seq" THEN a[2] > b[2] ELSE Less(b, a)

Init == /\ commit = 0
        /\ applied = [n \in Nodes |-> 0]
        /\ lterm = [n \in Nodes |-> 0]
        /\ upTo = [n \in Nodes |-> 0]
        /\ lo = [n \in Nodes |-> 1]
        /\ gcSeq = [n \in Nodes |-> -1]
        /\ segs = {}
        /\ cps = {}
        /\ manifest = None
        /\ maxTerm = 0

Commit == /\ commit < N
          /\ commit' = commit + 1
          /\ UNCHANGED <<applied, lterm, upTo, lo, gcSeq, segs, cps, manifest, maxTerm>>

Apply(n) == /\ applied[n] < commit
            /\ applied' = [applied EXCEPT ![n] = @ + 1]
            /\ UNCHANGED <<commit, lterm, upTo, lo, gcSeq, segs, cps, manifest, maxTerm>>

\* A new leader reads where the WAL in object storage ends. The old one is
\* not told and keeps acting.
Elect(n) == /\ maxTerm < MaxTerm
            /\ maxTerm' = maxTerm + 1
            /\ lterm' = [lterm EXCEPT ![n] = maxTerm + 1]
            /\ upTo' = [upTo EXCEPT ![n] = MaxCovered]
            /\ gcSeq' = [gcSeq EXCEPT ![n] = -1]
            /\ UNCHANGED <<commit, applied, lo, segs, cps, manifest>>

\* Upload a sealed segment of applied entries, named with the leader's term.
\* Entries below lo[n] are gone from its Raft log (covered by a checkpoint).
Upload(n) == /\ lterm[n] > 0
             /\ LET first == Max(upTo[n], lo[n] - 1) + 1 IN
                \E last \in first..applied[n] :
                   /\ <<lterm[n], first>> \notin {<<g[1], g[2]>> : g \in segs}
                   /\ segs' = segs \cup {<<lterm[n], first, last>>}
                   /\ upTo' = [upTo EXCEPT ![n] = last]
             /\ UNCHANGED <<commit, applied, lterm, lo, gcSeq, cps, manifest, maxTerm>>

\* Checkpoint what n applied, then the conditional manifest write. GC may
\* follow only a manifest write that succeeded.
Checkpoint(n) == /\ lterm[n] > 0
                 /\ applied[n] > 0
                 /\ LET c == <<lterm[n], applied[n]>> IN
                    /\ cps' = cps \cup {c}
                    /\ IF manifest = None \/ Newer(c, manifest)
                       THEN /\ manifest' = c
                            /\ gcSeq' = [gcSeq EXCEPT ![n] = applied[n]]
                       ELSE UNCHANGED <<manifest, gcSeq>>
                 /\ UNCHANGED <<commit, applied, lterm, upTo, lo, segs, maxTerm>>

\* GCSegments with n's checkpoint sequence (or, with range keys, every
\* segment that ends at or below it), and checkpoint GC keeping the
\* two newest and the one manifest/latest names.
GC(n) == /\ gcSeq[n] >= 0
         /\ LET g == gcSeq[n]
                Succ(x) == CHOOSE y \in segs : Less(<<x[1], x[2]>>, <<y[1], y[2]>>)
                              /\ \A z \in segs : Less(<<x[1], x[2]>>, <<z[1], z[2]>>)
                                   => ~Less(<<z[1], z[2]>>, <<y[1], y[2]>>)
                HasSucc(x) == \E y \in segs : Less(<<x[1], x[2]>>, <<y[1], y[2]>>)
                dead == IF Layout = "range" THEN {x \in segs : x[3] <= g}
                        ELSE {x \in segs : HasSucc(x) /\ Succ(x)[2] - 1 <= g}
                oldCps == {c \in cps : c # manifest
                             /\ Cardinality({d \in cps : Less(c, d)}) >= 2}
            IN /\ segs' = segs \ dead
               /\ cps' = cps \ oldCps
         /\ gcSeq' = [gcSeq EXCEPT ![n] = -1]
         /\ UNCHANGED <<commit, applied, lterm, upTo, lo, manifest, maxTerm>>

\* A node drops its Raft log up to a checkpoint in object storage.
Compact(n) == /\ \E c \in cps : /\ c[2] <= applied[n]
                                /\ c[2] + 1 > lo[n]
                                /\ lo' = [lo EXCEPT ![n] = c[2] + 1]
              /\ UNCHANGED <<commit, applied, lterm, upTo, gcSeq, segs, cps, manifest, maxTerm>>

Next == \/ Commit
        \/ \E n \in Nodes : Apply(n) \/ Elect(n) \/ Upload(n) \/ Checkpoint(n)
                            \/ GC(n) \/ Compact(n)

Spec == Init /\ [][Next]_vars

\* Restoring manifest/latest finds its checkpoint, and replay after it meets
\* no hole: every covered sequence above it is reached contiguously.
Restorable == manifest = None \/
              /\ manifest \in cps
              /\ \A s \in (manifest[2] + 1)..N :
                    (\E u \in s..N : Covered(u)) => Covered(s)
=============================================================================
