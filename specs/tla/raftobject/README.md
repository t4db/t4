# Raft mode object-storage model

`RaftObjectStore.tla` models the object-storage jobs of Raft mode
([docs/design/raft-mode.md](../../../docs/design/raft-mode.md)): WAL segment
uploads, checkpoints, `manifest/latest`, garbage collection and Raft log
compaction, run by leaders that overlap.

**What it models:**
- a committed prefix that grows, applied by every node in order;
- elections: a new leader reads where the WAL in object storage ends;
- a deposed leader that never stops (the worst case; `CheckQuorum` bounds it
  in practice);
- conditional manifest writes, and GC only after a successful one;
- Raft log compaction up to a checkpoint in object storage;
- GC and replay as the Go code does them (`GCSegments`, `walTermCutoffs`),
  or with range-named segments.

**What it leaves out:** Raft itself (the library), and entry contents:
committed entries are identical on every node, so a segment is
`<<term, first, last>>`.

**Checked property:** `Restorable`. Restoring `manifest/latest` finds its
checkpoint, and replaying the WAL after it meets no hole.

**Configurations:**

All three use two nodes, three committed entries (`N = 3`) and three terms.

| Config | Layout | Manifest order | Result |
|---|---|---|---|
| `RaftObjectStore.cfg` | range keys, union replay | sequence | `Restorable` holds: 24.3M distinct states, depth 29, about 2 min |
| `RaftObjectStore-term.cfg` | range keys, union replay | term, then sequence | violated at depth 14: a new leader's manifest moves back below WAL a deposed leader already deleted |
| `RaftObjectStore-cutoffs.cfg` | lock mode keys and cutoffs | sequence | violated at depth 15: a deposed leader's late upload cuts an older term's entries a newer leader relied on |

`N = 4` did not finish: over 400M distinct states with the queue still growing.

To run one:

```sh
java -Xmx10g -cp tla2tools.jar tlc2.TLC -deadlock -workers auto -config RaftObjectStore.cfg RaftObjectStore.tla
```
