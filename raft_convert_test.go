package t4

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/t4db/t4/internal/checkpoint"
)

// TestConvertLockClusterToRaft: a lock mode cluster stopped cleanly becomes
// a Raft mode one with the same data, which takes writes, uploads them and
// survives a restart; a node may come back on its lock mode data
// directory, another join later, and lock mode refuses the store
// afterwards.
func TestConvertLockClusterToRaft(t *testing.T) {
	ctx := context.Background()
	c := newEmptyRaftCluster(t)
	c.tune = fastObjectStore
	store := c.store.Mem

	lockDir := t.TempDir()
	lockCfg := Config{ObjectStore: store, DataDir: lockDir, NodeID: "n0", PeerListenAddr: freeAddrLocal(t), Logger: NoopLogger}
	fastObjectStore(&lockCfg)
	lockNode, err := Open(lockCfg)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for i := range 60 {
		k := fmt.Sprint("k", i%20)
		if _, err := lockNode.Put(ctx, k, []byte(fmt.Sprint(i)), 0); err != nil {
			t.Fatal(err)
		}
		want[k] = fmt.Sprint(i)
		if i == 30 {
			time.Sleep(500 * time.Millisecond) // a checkpoint, and WAL after it
		}
	}
	if _, _, err := ConvertToRaft(ctx, store, t.TempDir(), NoopLogger); err == nil || !strings.Contains(err.Error(), "holds the leader lock") {
		t.Fatalf("converted with the lock held: %v", err)
	}
	lastRev := lockNode.CurrentRevision()
	if err := lockNode.Close(); err != nil {
		t.Fatal(err)
	}

	if m, err := checkpoint.New(nil).ReadManifest(ctx, store); err != nil || m == nil || m.Revision >= lastRev {
		t.Fatalf("want a lock mode checkpoint behind revision %d: %+v %v", lastRev, m, err)
	}
	if keys, err := store.List(ctx, "wal/"); err != nil || len(keys) == 0 {
		t.Fatalf("want lock mode WAL in object storage: %v %v", keys, err)
	}
	rev, _, err := ConvertToRaft(ctx, store, t.TempDir(), NoopLogger)
	if err != nil {
		t.Fatal(err)
	}
	if rev != lastRev {
		t.Fatalf("converted at revision %d, the lock mode cluster was at %d", rev, lastRev)
	}
	if _, err := Open(lockCfg); err == nil || !strings.Contains(err.Error(), "Raft mode cluster") {
		t.Fatalf("lock mode opened a converted store: %v", err)
	}

	// n0 keeps its lock mode data directory; n1 and n2 start empty.
	c.addrs["n0"], c.dirs["n0"] = freeAddrLocal(t), lockDir
	c.open("n0")
	c.add("n1")
	c.add("n2")
	c.waitVoters(3)
	c.converge(rev, want)

	lead := c.leader()
	rev = c.put(lead, "after", "raft")
	want["after"] = "raft"
	c.converge(rev, want)
	c.waitCovered(c.leader())

	for _, id := range []string{"n0", "n1", "n2"} {
		c.close(id)
	}
	for _, id := range []string{"n0", "n1", "n2"} {
		c.open(id)
	}
	rev = c.put(c.leader(), "restarted", "yes")
	want["restarted"] = "yes"
	c.converge(rev, want)
	sameState(t, c.restoreFromObjectStore(c.waitCovered(c.leader())), c.nodes[c.leader()])

	// A member that joins later starts from the latest checkpoint.
	c.add("n3")
	c.waitVoters(4)
	rev = c.put(c.leader(), "joined", "n3")
	want["joined"] = "n3"
	c.converge(rev, want)
}
