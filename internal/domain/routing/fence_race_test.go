package routing_test

import (
	"sync"
	"testing"
	"time"

	"socket-gateway-service/internal/domain/routing"
)

var testTime = time.Unix(0, 0)

// fakeRegistry is an in-memory model whose Register/Deregister/Reap invoke the
// DOMAIN fence predicates (routing.Should*) under a single mutex — mirroring
// Dragonfly's atomic Lua execution. The integration test (build tag
// "integration") runs the SAME three assertions against real Dragonfly Lua.
type fakeRegistry struct {
	mu   sync.Mutex
	sess map[routing.SocketID]routing.Session
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{sess: map[routing.SocketID]routing.Session{}}
}

func (r *fakeRegistry) Register(s routing.Session) (won bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.sess[s.SocketID]
	if routing.ShouldRegister(s.Epoch, cur.Epoch, ok) {
		r.sess[s.SocketID] = s
		return true
	}
	return false
}

func (r *fakeRegistry) Deregister(socketID routing.SocketID, epoch routing.Epoch) (removed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.sess[socketID]
	if !ok {
		return false
	}
	if routing.ShouldDeregister(epoch, cur.Epoch, socketID, cur.SocketID) {
		delete(r.sess, socketID)
		return true
	}
	return false
}

func (r *fakeRegistry) Reap(socketID routing.SocketID, deadNode routing.NodeID, memberEpoch routing.Epoch) (reaped bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.sess[socketID]
	if !ok {
		return false
	}
	if routing.ShouldReap(cur.NodeID, deadNode, cur.Epoch, memberEpoch) {
		delete(r.sess, socketID)
		return true
	}
	return false
}

func (r *fakeRegistry) get(socketID routing.SocketID) (routing.Session, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sess[socketID]
	return s, ok
}

func mustSession(t *testing.T, u, d, s, n string, e routing.Epoch) routing.Session {
	t.Helper()
	sess, err := routing.NewSession(routing.UserID(u), routing.DeviceID(d), routing.SocketID(s), routing.NodeID(n), e, testTime, nil)
	if err != nil {
		t.Fatal(err)
	}
	return sess
}

const raceIterations = 2000

// A. Cross-session reconnect: cleanup of an OLD session (different socketId)
// must NEVER remove the NEW session — under any interleaving.
func TestReconnect_DifferentSocket_NotClobbered(t *testing.T) {
	for i := range raceIterations {
		r := newFakeRegistry()
		if !r.Register(mustSession(t, "U", "D", "S_old", "A", 1)) {
			t.Fatal("precondition")
		}
		neu := mustSession(t, "U", "D", "S_new", "B", 1)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); r.Register(neu) }()
		go func() { defer wg.Done(); r.Deregister("S_old", 1) }()
		wg.Wait()
		if _, ok := r.get("S_new"); !ok {
			t.Fatalf("iter %d: NEW session clobbered by OLD cleanup", i)
		}
	}
}

// B. Same-socket stale deregister must NEVER remove a session re-registered
// with a HIGHER epoch. Final state must always contain the epoch-2 session.
func TestStaleDeregister_DoesNotRemoveHigherEpoch(t *testing.T) {
	for i := range raceIterations {
		r := newFakeRegistry()
		if !r.Register(mustSession(t, "U", "D", "S", "A", 1)) {
			t.Fatal("precondition")
		}
		reassert := mustSession(t, "U", "D", "S", "A", 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); r.Register(reassert) }()
		go func() { defer wg.Done(); r.Deregister("S", 1) }()
		wg.Wait()
		got, ok := r.get("S")
		if !ok || got.Epoch != 2 {
			t.Fatalf("iter %d: expected live epoch-2 session, got ok=%v epoch=%d", i, ok, got.Epoch)
		}
	}
}

// C. Reaping a dead node must NEVER destroy a session re-asserted with a
// higher epoch (slow-node recovery). Final state must contain epoch-2.
func TestReap_DoesNotRemoveReassertedSession(t *testing.T) {
	for i := range raceIterations {
		r := newFakeRegistry()
		if !r.Register(mustSession(t, "U", "D", "S", "A", 1)) {
			t.Fatal("precondition")
		}
		reassert := mustSession(t, "U", "D", "S", "A", 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); r.Reap("S", "A", 1) }()
		go func() { defer wg.Done(); r.Register(reassert) }()
		wg.Wait()
		got, ok := r.get("S")
		if !ok || got.Epoch != 2 {
			t.Fatalf("iter %d: reaper destroyed re-asserted session; ok=%v epoch=%d", i, ok, got.Epoch)
		}
	}
}
