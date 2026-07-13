package routing

import (
	"testing"
	"time"
)

func TestNewSessionValidation(t *testing.T) {
	now := time.Unix(0, 0)
	cases := []struct {
		name    string
		u       UserID
		d       DeviceID
		s       SocketID
		n       NodeID
		e       Epoch
		wantErr error
	}{
		{"ok", "u", "d", "s", "n", 1, nil},
		{"empty user", "", "d", "s", "n", 1, ErrInvalidUserID},
		{"pipe in id", "u|x", "d", "s", "n", 1, ErrInvalidUserID},
		{"empty socket", "u", "d", "", "n", 1, ErrInvalidSocketID},
		{"zero epoch", "u", "d", "s", "n", 0, ErrInvalidEpoch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := NewSession(c.u, c.d, c.s, c.n, c.e, now, nil)
			if err != c.wantErr {
				t.Fatalf("err = %v, want %v", err, c.wantErr)
			}
		})
	}
}

func TestShardForStableAndBounded(t *testing.T) {
	const k = 4
	got := ShardFor("sock-abc", k)
	if got < 0 || got >= k {
		t.Fatalf("shard %d out of range", got)
	}
	if ShardFor("sock-abc", k) != got {
		t.Fatal("ShardFor not stable")
	}
	if ShardFor("x", 1) != 0 || ShardFor("x", 0) != 0 {
		t.Fatal("k<=1 must collapse to shard 0")
	}
}

func TestBuildRoutingTableDedupAndGroup(t *testing.T) {
	now := time.Unix(0, 0)
	mk := func(u, d, s, n string, e Epoch) Session {
		sess, err := NewSession(UserID(u), DeviceID(d), SocketID(s), NodeID(n), e, now, nil)
		if err != nil {
			t.Fatal(err)
		}
		return sess
	}
	sessions := []Session{
		mk("u", "d1", "s1", "nodeA", 1),
		mk("u", "d1", "s1", "nodeA", 1), // duplicate socket -> deduped
		mk("u", "d2", "s2", "nodeA", 1),
		mk("u", "d3", "s3", "nodeB", 1),
	}
	table := BuildRoutingTable(sessions, 2)
	if table.Len() != 3 {
		t.Fatalf("distinct targets = %d, want 3", table.Len())
	}
	buckets := table.Buckets()
	// Every socket appears exactly once across buckets, grouped by its node.
	seen := map[SocketID]NodeID{}
	total := 0
	for _, b := range buckets {
		for _, s := range b.SocketIDs {
			if prev, dup := seen[s]; dup {
				t.Fatalf("socket %s in two buckets (%s, %s)", s, prev, b.NodeID)
			}
			seen[s] = b.NodeID
			total++
		}
	}
	if total != 3 {
		t.Fatalf("total routed sockets = %d, want 3", total)
	}
	if seen["s1"] != "nodeA" || seen["s3"] != "nodeB" {
		t.Fatalf("wrong node grouping: %+v", seen)
	}
}

func TestFencePredicates(t *testing.T) {
	// register: wins iff incoming >= stored (or no stored)
	if !ShouldRegister(1, 0, false) {
		t.Fatal("first register must win")
	}
	if !ShouldRegister(2, 1, true) {
		t.Fatal("higher epoch must win")
	}
	if ShouldRegister(1, 2, true) {
		t.Fatal("lower epoch must lose")
	}
	// deregister: only exact socket+epoch
	if !ShouldDeregister(2, 2, "s", "s") {
		t.Fatal("matching epoch+socket must deregister")
	}
	if ShouldDeregister(1, 2, "s", "s") {
		t.Fatal("stale epoch must not deregister")
	}
	if ShouldDeregister(2, 2, "s", "other") {
		t.Fatal("different socket must not deregister")
	}
	// reap: only same dead node and not re-asserted higher
	if !ShouldReap("A", "A", 1, 1) {
		t.Fatal("dead-node session at member epoch must reap")
	}
	if ShouldReap("A", "A", 2, 1) {
		t.Fatal("re-asserted higher epoch must survive reap")
	}
	if ShouldReap("B", "A", 1, 1) {
		t.Fatal("session owned by another node must not be reaped")
	}
}
