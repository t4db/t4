# Raft mode: commits by a majority, object storage off the write path

Status: proposal.

Today a T4 leader holds a lock in object storage and stops serving once it
can no longer renew it. An object-storage outage therefore stops writes:
after 58 s if every follower was connected (slow renewal, the default
`LeaderWatchInterval` of 20 s), after 4 s otherwise. This document proposes
a second mode, chosen per cluster with `Consensus: "raft"`, in which
[go.etcd.io/raft](https://github.com/etcd-io/raft) elects the leader and
commits writes on a majority of nodes. Object storage keeps every job it
has today except deciding who leads.

What the phases below add up to: a Raft log and transport inside T4, with
T4's WAL, Pebble state, checkpoints and S3 layout downstream of it. The
consensus part is not ours: it is etcd's Raft library, used the way etcd
uses it. Lock mode stays the default and its code paths are untouched.

## What changes for users

| | Lock mode (default) | Raft mode |
|---|---|---|
| Who decides the leader | The lock in object storage | A majority vote |
| A write is committed when | The leader and the follower wait mode agree (`quorum`: half the connected followers), or object storage has it | A majority of the configured members has it on disk |
| Object storage outage | Writes stop after 4–58 s | Writes and reads continue; uploads queue |
| Leader dies | An in-sync follower takes over in ~1.5 s (~1 s at 100 ms heartbeats) | A new leader in ~1–2 election timeouts (default 1 s) |
| Nodes lost | Writes continue down to one node | Writes need a majority: 3 nodes tolerate 1, 5 tolerate 2 |
| Members | Anyone who connects | Automatic: nodes join through object storage, as in lock mode |
| Snapshots for lagging nodes | S3 checkpoint | S3 checkpoint and WAL |

## Design

### Where Raft sits

```
Put/Txn ──► leader: prepare (revision assigned, as today) ──► batch ──► Propose
follower: forward to the leader (HandleForward, as today)

Ready loop:  save entries + HardState to the Raft log (one synced batch)
             send messages over the peer gRPC server
             apply committed entries ──► T4 WAL ──► Pebble ──► answer waiters
```

Everything below "apply" is today's code: the same WAL format, the same
Pebble schema, the same uploader, checkpoints and S3 keys. Because only
committed entries are applied, the T4 WAL, Pebble and object storage never
hold an entry that may be rolled back. In lock mode that guarantee comes
from the fence and the Visible marks; in Raft mode it comes from applying
only what Raft reports committed.

### The Raft log

A separate Pebble instance in `<data-dir>/raft` holds Raft entries and the
HardState and implements `raft.Storage`. Each `Ready` is written as one
synced Pebble batch before its messages are sent, as the library requires.
Pebble gives us suffix truncation (a follower's uncommitted tail replaced by
the leader's), which T4's append-only segment WAL does not have and should
not grow.

A Raft entry carries one T4 batch: the `wal.Entry` list the commit loop
built, in the WAL's own encoding. Empty entries (a new leader's first entry)
and configuration changes carry no T4 entries.

### Revisions and sequences

The leader still assigns revisions when it prepares a write (`writes.go`,
`n.pending`), so conditions, `prevKV` and Txn results are computed exactly
as today and a forwarded write returns the same response. It prepares each
write on what it has applied plus the writes it has in flight, and that
state ends at a known sequence: the entry's **base**. A Raft entry carries
its base, and every node applies it only if its own last applied sequence
equals the base, and skips it otherwise. A skipped entry was prepared on a
state the log never reached:

- a write a deposed leader queued before it learned it was deposed;
- a write queued behind a proposal Raft dropped (`ErrProposalDropped`, for
  example during a leadership transfer).

The decision depends on the log alone, so every node skips the same
entries. Equal bases mean the entry is applied to exactly the state it was
prepared on, so its revisions and conditions hold. Apply still checks that
each revision-consuming entry is `currentRev + 1`, and stops the node
otherwise: that would mean this argument is wrong.

A leader takes writes only once:

- it has applied the empty entry it appended on election. Raft commits that
  entry only with every earlier entry, so its state includes everything
  committed before its term, and a proposal of an earlier term it has not
  seen applied never will be;
- every write it had queued is finished, applied or skipped.

It then prepares from what is applied (`nextRev`, and the next base). It
does the same when one of its own entries is skipped: the writes queued
behind it are skipped too.

Sequences (`wal.Entry.ID`) are assigned at apply, base + 1 onward. They are
the same on every node because every node applies the same entries in the
same order. Pebble records the last applied Raft index in the same batch as
the data, so a restarted node resumes applying where it stopped.

### Losing leadership

When Raft reports that this node is no longer leader, writes it proposed
and has not seen applied fail with `ErrTimeout`: they may still commit
under the next leader, so their outcome is unknown, as for a forwarded write
that timed out today. Writes it had not proposed yet fail with `ErrNoLeader`:
Raft refuses proposals on a follower (proposal forwarding is off, since a
proposal carries what its leader prepared). The node becomes a follower and
forwards writes to the new leader. It does not stop, unlike a lock mode
leader that loses its lock.

### Transport

A `Raft` stream on the existing peer gRPC server carries
marshalled `raftpb.Message`s, with the same listener, TLS and `t4-bin`
codec. Messages are marshalled inside the Ready loop, as the library
requires. A failed send calls `ReportUnreachable`.

### Settings

- `CheckQuorum`: a leader that has not heard a majority for an election
  timeout steps down. This bounds how long a deposed leader believes it
  leads (see object storage below).
- `PreVote`: a node that was partitioned does not disrupt the cluster when
  it returns.
- Tick 100 ms, election timeout 10 ticks, heartbeat 1 tick. Configurable as
  `RaftTick` and `RaftElectionTicks`.
- `ReadOnlySafe`: reads are confirmed by a heartbeat round, not by a clock
  lease.

### Reads

A linearizable read on any node asks Raft for a read index (`ReadIndex`)
and waits until it has applied that far. Concurrent reads share one round;
a read that arrives while a round is out waits for the next, which starts
after it. Writes, compactions and meta writes are all in the log, so the
one wait covers reads of revisions, of past revisions and of the meta
keyspace. This replaces `checkLease`, `ForwardGetRevision` and
`ForwardGetSequence` for reads.

Client lease keepalives and the etcd lease expiry loop run on the Raft
leader, which confirms it still leads with a read index before answering
from its in-memory renewals. A new leader counts every lease as renewed one
election timeout after it starts, as etcd does on promotion: the previous
leader may have acknowledged renewals until `CheckQuorum` made it step
down, at most that long.

### Object storage

The Raft leader runs the object-storage jobs: WAL segment upload,
checkpoints, the manifest, and garbage collection. Commits never wait for
them; during an outage sealed segments queue on the leader's disk, as the
operations guide describes.

A deposed leader can keep running these jobs until `CheckQuorum` stops it,
about one election timeout. The jobs are safe to overlap because of what
T4 already does:

- **Only committed entries are uploaded,** so every segment either leader
  writes has the same bytes for the same sequence.
- **Segments are named by their sequence range,**
  `rwal/<firstSeq>-<lastSeq>`, not by term. Replay takes the union of all
  segments, and an overlap is just a duplicate. Lock mode's layout
  (`wal/<term>/<firstSeq>`) would be wrong here: replay skips a term's
  entries from the first sequence of any later term (`walTermCutoffs`),
  which resolves divergent histories but, with leaders that overlap, makes
  holes. A deposed leader's late upload of `[1..1]` in term 2 cuts term 1's
  `[1..2]` at 1, after the term 3 leader saw 2 covered and started its
  uploads at 3. The model below finds this.
- **`manifest/latest` only moves forward, by sequence.** Lock mode orders
  manifests by term first (`WriteManifest`), because a deposed lock mode
  leader may have applied entries the next leader never saw. In Raft mode
  every applied entry is committed and has the same sequence on every node,
  so the order is the sequence alone. Ordering by term would be wrong here:
  a deposed leader may checkpoint at sequence 900 and delete the WAL below
  it, and the new leader, still applying, may then write a newer-term
  manifest at sequence 800. A node bootstrapping from that manifest would
  find the WAL from 800 to 900 gone.
- **Garbage collection follows a successful manifest write** of the same
  checkpoint (`maybeCheckpoint` skips GC when `runCheckpoint` fails), and
  deletes a segment only when its last sequence is at or below that
  checkpoint. The key carries the last sequence, so GC needs no guess from
  the next key, as `GCSegments` makes today. The leader also confirms it
  still leads with a read index before deleting anything.

A new leader starts uploading from the last sequence in object storage,
which it reads at election. It has every committed entry after that in its
Raft log, because a node compacts its Raft log only up to a checkpoint that
object storage holds.

### Snapshots point at object storage

A follower that has fallen behind the leader's log gets a Raft snapshot of
what the leader has applied: its index, the membership at that index, and
the sequence of its last entry. The follower restores the latest
checkpoint if it is behind it (`restoreManifest`, as a follower resync does
today), replays the WAL segments after it up to exactly that sequence, and
continues from the log. If object storage does not reach that sequence yet,
the follower retries until the leader's uploads do. No node streams its
database to another.

The leader builds the snapshot when it sends one, as etcd does, not when
it compacts: a node added after the last compaction must be in the
snapshot's membership, or Raft refuses it.

Each node compacts its Raft log up to the latest checkpoint whose upload has
finished. The checkpoint records the Raft index it covers, because Pebble
stores the applied index with the data.

### Membership

Membership is automatic, with no member list in the configuration, as in
#448. It is in the Raft log: each change is a Raft membership change, one
at a time, so the policy below only decides what to propose and Raft keeps
every change safe.

- **Founding.** A node with an empty Raft log reads `raft/cluster` in object
  storage. If there is none, it creates it with a conditional write and
  founds the cluster as its only voter; its membership is the first log
  entry, so every node that joins later learns it from the log. If several
  nodes start at once, the conditional write picks one.
- **Joining.** Any other node asks the members the record lists to add it
  (a `Join` call on the peer Raft service; a member that does not lead
  passes it to the leader). The leader adds it as a learner, with its name
  and peer address in the change, and replicates the log to it.
- **Promotion.** The leader promotes a learner whose log holds what was
  committed a tick (5 s) earlier, up to 5 voters.
- **Removal.** The leader removes a member it has not heard from for
  5 minutes, never going below 3 voters. A removed node that comes back
  hears no leader, asks to join again and catches up from its own log.
- **Identity.** A node gets a random Raft ID the first time it starts,
  saved in its Raft log. One that comes back without its log is therefore a
  new member: as the old one it could vote again in a term it already voted
  in, and the leader would believe it holds entries it lost (the Raft
  library panics on that). The leader removes the old incarnation, found by
  its node name, before adding the new one.

The leader rewrites `raft/cluster` after each change: it is only where
joiners find members, and may lag the log. Its presence marks the store as
Raft mode's: a lock mode node refuses to open a store that has it, and a
Raft mode node refuses a store with a `leader-lock` or, without
`raft/cluster`, a checkpoint manifest. Two modes never write the same store.

## What gets worse

- **Availability below a majority.** A 3-node lock mode cluster keeps taking
  writes with one node left; Raft mode needs two. Raft mode suits clusters
  of 3 or 5 that must survive object storage outages; lock mode suits
  clusters that must survive losing all but one node.
- **Two fsyncs per batch on the leader:** the Raft log, then Pebble. The T4
  WAL write after commit needs no fsync, because the Raft log is the durable
  copy. Measured in phase 2 against lock mode.
- **A lagging follower needs object storage** to catch up past the leader's
  compacted log. Up-to-date followers do not.

## Configuration

- `Consensus`: `lock` (default) or `raft`. CLI `--consensus`.
- `ObjectStore` and a unique, stable `NodeID`: required in Raft mode, as for
  lock mode clusters. Nothing lists the members.
- `RaftTick`, `RaftElectionTicks`: tuning.
- Rejected in Raft mode, with an error naming the setting:
  `FollowerWaitMode`, `LeaderWatchInterval`, `HeartbeatInterval`,
  `WALSyncUpload`. They configure the lock.

## Verification

- **The object-storage model**
  ([`specs/tla/raftobject`](../../specs/tla/raftobject/README.md)): leaders
  that overlap forever (the worst case), uploads, checkpoints, manifest
  writes, GC and Raft log compaction. Property: restoring `manifest/latest`
  finds its checkpoint and the WAL after it has no hole. It is the one part
  where T4 code, not the library, carries the argument. It holds with
  range keys and sequence-ordered manifests, and fails with either of lock
  mode's choices (term cutoffs, term-ordered manifests).
- **Go tests,** in-process clusters with `Consensus: "raft"`:
  - **object storage blackholed for 2 minutes:** writes and linearizable reads
    keep succeeding, and uploads catch up afterwards;
  - leader kill: a new leader within ~2 s, no acknowledged write lost;
  - minority partition: the minority refuses writes and linearizable reads;
  - all nodes restart: state comes back from the Raft log and Pebble;
  - a wiped node rejoins from a snapshot (checkpoint and WAL);
  - the `raft.Storage` contract (truncation, `Term(FirstIndex-1)`,
    `ErrCompacted`, restart).
- **Robustness and Jepsen** with a `--consensus raft` flag: every workload
  with kill, partition-halves, partition-s3 and pause-leader. Under
  partition-s3 the expectation changes from "stalls, stays correct" to "no
  stall".
- **etcd conformance, etcddiff and the k8s smoke test** in Raft mode.

## Plan

1. **This document,** then the S3 handoff model.
2. **Raft core:** the Raft log store, transport and Ready loop, proposing
   opaque bytes. Not wired to writes.
3. **Writes:** propose, apply, revisions and sequences, the empty-entry gate,
   losing leadership, forwarding to the Raft leader.
4. **Membership:** founding and joining through `raft/cluster`, promotion,
   removal, the mode guard.
5. **Reads:** read index, lease keepalives, the lease expiry loop.
6. **Object storage:** leader-only jobs, snapshots from object storage,
   Raft log compaction.
7. **Tests in CI:** robustness, Jepsen and conformance in Raft mode, nightly
   first.
8. **Converting a lock mode cluster,** offline, and a t4pg flag. After a
   clean shutdown the last leader has uploaded its whole WAL and released
   the lock, recording how far it committed. `t4 convert-to-raft` rebuilds
   the state from the latest checkpoint and that WAL, checks it reaches
   the lock's record, and writes it as a Raft mode checkpoint at Raft index
   0; then it deletes the lock mode WAL and the lock. Each Raft node starts
   from that checkpoint, replacing its data directory, which may end in a
   tail the lock mode cluster never committed. A manifest records the mode
   that wrote it, and each mode refuses the other's.

## Open questions

- **`ReadOnlyLeaseBased`:** worth offering for read latency, given it brings
  back a clock assumption?
