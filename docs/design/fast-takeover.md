# Fast takeover: followers vouch for the leader's lease

Status: proposal.

When a leader dies, a follower takes over after about 7 s. This document
proposes cutting that to about 1.5 s without a vote and without a quorum
rule. Object storage stays the only arbiter of who leads, a cluster keeps
accepting writes down to one node, and no node compares its clock with
another's.

## Where the 7 s comes from

A known follower may take over once it has not heard the leader for
`knownTakeoverDelay` and the lock has not been renewed for `fastTTL`
(`mayTakeOver`, `lease.go`):

```
knownTakeoverDelay = 2*silenceTimeout + leaseSafetyMargin + 2*heartbeatInterval
                   = 2*2 s + 2 s + 2*0.5 s = 7 s
```

The wait protects two things:

1. **The old leader's lease.** A leader acknowledges writes, serves
   linearizable reads (its own and the `ForwardGetRevision` reads of its
   followers) and keeps client leases alive only while its lease holds:
   until `leaseSafetyMargin` before the lock's validity ends, and no later
   than 4 s after its last renewal while it does not hear every follower.
   The follower may only take over once that lease has surely ended, on
   clocks that may differ by `leaseSafetyMargin`.
2. **A live leader's priority.** A follower cut off from a leader that is
   otherwise fine should not depose it. The leader notices the silence,
   renews every 2 s, and the follower sees the renewal and backs off.

## Writes are already safe without the wait

The election fence (`lease.go`) already does what an in-sync replica set
would. Before acknowledging a write, the leader makes sure no node that may
lack it can take over: every follower that has not acknowledged it is
behind the fence recorded in the lock, or the leader moves the fence with a
conditional lock write. A follower that stops acknowledging (because it took
over, or for any other reason) forces that lock write, and the write fails
once another node has taken the lock. So a deposed leader cannot acknowledge
a write the new leader lacks, whatever its lease says.

The fence is a position, not a list: a node is in sync while it is not
behind it. It costs one lock write per term and one per follower that leaves
or falls behind.

What the fence does not stop is a deposed leader *reading*: serving a
linearizable read, answering a follower's `ForwardGetRevision`, or renewing
a client lease, from state a new leader has already moved past. The 7 s wait
exists for those, and for the priority rule.

## Design

Replace the clock-based bound on the leader's lease, for followers that are
in sync, with a promise from each of them, and let those followers take over
as soon as their promise has run out.

### Listed followers

The lock records which followers may take over fast:

```go
// InSync lists the followers that promise this leader not to take over
// (see Promises) and may take over once their promise has run out.
InSync []string `json:"in_sync,omitempty"`
```

A follower is listed when it is connected, sends heartbeats with promises,
and has acknowledged everything up to the fence. The leader adds it with a
lock write and removes it with a lock write. Both are conditional on the
ETag, as every lock write is, and removing a follower moves the fence past
it in the same write, as the fence already requires.

The leader's lease depends on the promises of every listed follower (below).
A lock write can land even when it reports an error, so the leader counts a
follower as listed from the moment it attempts the write that adds it. It
stops counting it only after a write that removes it has succeeded. This is
how the `ObjectStoreComplete` flag is handled today.

A node that is not listed (a new node, a restarted one, a follower of an
earlier release) takes over by today's rules, unchanged.

### Promises

Each heartbeat a listed follower sends back carries a promise: it will not
take over within `promiseTTL` of receiving the leader heartbeat it answers.

- **The leader** counts each promise from when *it sent* that heartbeat, on
  its own monotonic clock. The follower received it later, so the promise
  the leader relies on ends no later than the one the follower keeps.
- **The follower** counts from when it received the heartbeat, on its own
  monotonic clock.

Only the rate at which the two clocks run enters the argument, not their
offset.

### The leader's lease

`checkLease` passes while both hold:

- **The lock lease, as today:** it bounds what unlisted nodes may do, and is
  what a leader with no listed followers runs on (single node, or every
  follower removed).
- **Every listed follower's promise is still running.**

When a listed follower goes silent, its promise runs out within `promiseTTL`
of its last answered heartbeat. The leader stops serving reads then, until
it removes that follower from the list. It does that once it has not heard
it for `evictAfter`, with one lock write, which also moves the fence. Writes
already wait for that same write today.

### Takeover by a listed follower

A listed follower may take over when all of these hold, checked on the lock
record its conditional write replaces:

1. It is listed in that record.
2. It has heard that leader since its process started, and not for
   `takeoverAfter` since, which is longer than `promiseTTL`. Promises are
   not kept on disk. A follower that restarts may have promised just
   before it stopped, so it takes over by the slow rules until it hears
   the leader again.
3. The fence does not block it (unchanged).

Rule 1 resolves the race with a live leader. A leader that is alive and can
reach object storage removes the silent follower after `evictAfter`, before
the follower's `takeoverAfter` comes. The removal changes the lock's ETag,
and the record now leaves the follower out, so the follower's takeover
fails. If the follower's write lands first, the leader's removal fails, and
the leader steps down as it does on any failed lock write. Exactly one of
them wins, and in both cases no node serves stale reads: the leader stopped
relying on that promise before the follower could act on its end.

## Timing

| Name | Proposed | Constraint |
|---|---|---|
| `heartbeatInterval` | 250 ms (now 500 ms) | several heartbeats per `promiseTTL` |
| `evictAfter` | 750 ms | below `takeoverAfter` by more than a lock write takes; this is liveness (a live leader keeps priority), not safety |
| `promiseTTL` | 1 s | |
| `takeoverAfter` | 1.5 s | > `promiseTTL` × (1 + drift); safety |

Failover becomes `takeoverAfter`, plus one lock write, plus `becomeLeader`:
about 2 s, against 7 s today.

`TestLeaseTimingInvariants` gets the new inequalities.

## Failure cases

| Case | What happens |
|---|---|
| Leader process dies | Promises run out. After `takeoverAfter` the listed followers race on the lock; one wins and the others follow it. The fence guarantees the winner holds every acknowledged write. |
| Leader and one follower lose each other; the leader reaches object storage | The leader removes the follower after `evictAfter`. The follower's takeover finds itself unlisted and fails. It reconnects, catches up and is listed again. |
| Leader loses every follower; it reaches object storage | The leader removes them all. It runs on the lock lease alone with synchronous uploads (`replicationDegraded`), as a single node does today. |
| Leader loses followers and object storage | It can neither remove followers nor move the fence. Reads stop after `promiseTTL` and writes stall. The followers take over after `takeoverAfter`. |
| Leader loses object storage only | Followers keep promising. The leader serves until its lock lease ends, as today. |
| Leader paused (GC, SIGSTOP) | Promises run out during the pause. When it resumes, its monotonic clock shows them expired, so it refuses reads. A follower may have taken over, and the leader's next lock write fails. A read that passed `checkLease` before the pause returns state that was current at that moment, which is linearizable. |
| Follower paused | Its promise is counted from its own receive time, so a pause only delays its own takeover. |
| Two listed followers race to take over | The conditional write picks one. |
| Delayed heartbeat ack | The leader counts from send time, so a delay shortens the promise it relies on and never extends it. |
| A deposed leader's write | Unchanged: the fence needs the new leader's acknowledgement or a lock write. |
| Client lease keepalives | Covered by `checkLease`, as today. A new leader still treats every lease as renewed at its term start. |

## What gets worse

- **Object storage down and a follower lost:** reads stop after `promiseTTL`,
  where today they continue until the lock lease ends (up to a minute in
  slow mode). That follower may be able to reach object storage when the
  leader cannot, so the leader cannot keep serving.
- **One more lock write per rejoin:** listing a follower that caught up costs
  a write, in addition to today's write when it leaves.
- **Twice the heartbeats:** at 250 ms.
- **Suspended VMs:** Go's monotonic clock on Linux (`CLOCK_MONOTONIC`) stops
  while the machine is suspended. A leader on a VM that is suspended and
  resumed would count less time than has passed, and could rely on an
  expired promise. Today's lease has the same exposure through wall-clock
  jumps. Using `CLOCK_BOOTTIME` for promise accounting closes it on Linux;
  open question below.

## Compatibility

- **Lock record:** `in_sync` is a new optional field. Earlier releases
  ignore it on read and drop it when they write the lock, which unlists
  everyone. That's the safe direction: unlisted nodes take over by the old
  rules.
- **Heartbeats:** a follower advertises promises in its stream greeting, and
  only such followers are listed. During a rolling upgrade, followers of
  earlier releases stay unlisted and the leader keeps today's slow/fast
  renewal modes for them.
- **Wait mode `none`:** it has no fence, so its leader never lists anyone and
  takeover keeps today's timing.
- **Group leadership (#344):** the list and the promises live in the group
  lock, one per group, not per database.

## Verification

- **TLA+:** extend the election model (#402) with promises, the list, removal
  and takeover. Clocks run at bounded relative rates. The checked property:
  no read is served by a node while another node holds a later term.
  - Replay its graph against the Go lock, as #402 does today.
- **Go tests:**
  - the timing invariants;
  - removal racing takeover on the in-memory store;
  - #397's tests, which check that a leader without its lease, or superseded,
    serves no read, kept passing.
- **Jepsen:**
  - a nemesis that pauses the leader (SIGSTOP) for 1–5 s;
  - one that cuts the link between the leader and one follower;
  - failover time reported per run.

## Plan

1. **This document**, then the TLA+ model. No Go until the model passes.
2. **Promises on heartbeats:** the stream greeting and the promise accounting
   on both sides. Followers aren't listed yet, so behaviour is unchanged.
3. **Listing and removal** in the lock, the fence write combined with
   removal, and `checkLease`, which has nothing to check until followers are
   listed.
4. **The takeover rule for listed followers**, then the new timing constants.
5. **Jepsen nemeses and a failover-time metric.**
6. **Docs:** `consistency.md`, `failure-scenarios.md`, `operations.md`.

## Open questions

- **`CLOCK_BOOTTIME`:** worth it for promise accounting on Linux, or
  document suspend as unsupported, as etcd does?
- **When to list a follower that has caught up:** at once, or after a few
  heartbeats, to avoid a lock write per reconnect of a flapping link?
- **Timings on object stores with slow conditional writes:** `evictAfter` vs
  `takeoverAfter`, given GCS at 100–300 ms per write.
