# Fast takeover model

`FastTakeover.tla` models the lease and takeover rules proposed in
[docs/design/fast-takeover.md](../../../docs/design/fast-takeover.md).

**What it models:**
- heartbeats, and the promises on their answers;
- the list of followers in the lock;
- lock writes that land and are acknowledged, land unacknowledged, or don't
  land;
- step-down;
- the fast and slow takeover rules;
- process restarts.

Messages may be delayed, reordered, duplicated or lost. A node may stop
taking steps at any time, as it does when paused or dead.

**Time:** there is one global clock that every node reads exactly. That
stands for monotonic clocks whose rates differ by less than
`TakeoverAfter - PromiseTTL` over a promise. No node ever compares its clock
with another node's time.

**What it leaves out:**
- **Writes:** the election fence keeps a deposed leader from acknowledging
  them, and the election model (#402) covers the lock's fence checks.
- **Today's known-follower rule:** unlisted followers here only take over by
  the lock's validity (`SlowRule`).

**Checked property:** `ReadSafe`. A node whose `checkLease` would pass holds
the latest term in the lock.

**Configurations:**

| Config | Expect |
|---|---|
| `FastTakeover.cfg` | `ReadSafe` holds |
| `FastTakeover-2n.cfg` | `ReadSafe` holds; 2 nodes, `MaxTerm` 3 (793K distinct states, 4 min) |
| `FastTakeover-3n.cfg` | `ReadSafe` holds; 3 nodes, `MaxTerm` 2 (523M distinct states, depth 39, 6 h) |
| `FastTakeover-unsafe.cfg` | `ReadSafe` violated: `TakeoverAfter < PromiseTTL` |
| `FastTakeover-reach.cfg` | with `-continue`, both invariants violated: a fast takeover happens, and a leader serves while it counts promises |

`FastTakeover.cfg` (3 nodes, `MaxTerm` 3) is too large to finish on a laptop;
the 2n and 3n configs split it.

To run one:

```sh
java -cp tla2tools.jar tlc2.TLC -deadlock -workers auto -config FastTakeover.cfg FastTakeover.tla
```
