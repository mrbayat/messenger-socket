package dragonfly

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	appport "socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/routing"
)

func socketsOf(ss []routing.Session) []routing.SocketID {
	out := make([]routing.SocketID, len(ss))
	for i, s := range ss {
		out[i] = s.SocketID
	}
	return out
}

func isMember(t *testing.T, st *testStore, u routing.UserID, sid routing.SocketID) bool {
	t.Helper()
	ok, err := st.mr.SIsMember(userKey(u), string(sid))
	if err != nil {
		return false // key gone: SREM removed the last member
	}
	return ok
}

func TestLookupByUsers_ReturnsLiveSessionsPerUser(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	users := usersN(3)
	seedLive(t, r, users, 2)

	got, err := r.LookupByUsers(traced(context.Background()),
		[]routing.UserID{users[0], users[1], users[0], users[2], "nobody"})
	require.NoError(t, err)

	require.Len(t, got, 3, "unknown user absent, duplicate collapsed")
	for _, u := range users {
		require.ElementsMatch(t, []routing.SocketID{socketID(u, 0), socketID(u, 1)}, socketsOf(got[u]))
		for _, s := range got[u] {
			require.Equal(t, u, s.UserID)
			require.Equal(t, routing.NodeID("node-a"), s.NodeID)
			require.Equal(t, routing.Epoch(1), s.Epoch)
		}
	}
}

func TestLookupByUsers_RoundTripsIndependentOfUserCount(t *testing.T) {
	// 600 users x 2 sessions = 1200 keys, past the MGET chunk size.
	for _, n := range []int{1, 10, 100, 600} {
		st := newTestStore(t, 0)
		r := newRegistry(t, st)
		users := usersN(n)
		seedLive(t, r, users, 2)
		addDeadMembers(t, st, users)

		got, err := r.LookupByUsers(traced(context.Background()), users)
		require.NoError(t, err)
		require.Len(t, got, n)
		require.EqualValues(t, 2, st.hook.trips.Load(), "users=%d", n)
	}
}

func TestLookupByUsers_NoMembersCostsOneRoundTrip(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)

	got, err := r.LookupByUsers(traced(context.Background()), nil)
	require.NoError(t, err)
	require.Empty(t, got)
	require.Zero(t, st.hook.trips.Load())

	got, err = r.LookupByUsers(traced(context.Background()), usersN(5))
	require.NoError(t, err)
	require.Empty(t, got)
	require.EqualValues(t, 1, st.hook.trips.Load())
}

func TestLookupByUsers_DeadMembersSkippedThenPrunedInBackground(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	users := usersN(4)
	seedLive(t, r, users[:2], 1)
	deadAll := addDeadMembers(t, st, users) // users[2:] have only a dead member

	got, err := r.LookupByUsers(traced(context.Background()), users)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, []routing.SocketID{socketID(users[0], 0)}, socketsOf(got[users[0]]))
	require.Equal(t, []routing.SocketID{socketID(users[1], 0)}, socketsOf(got[users[1]]))
	require.EqualValues(t, 2, st.hook.trips.Load(), "prune is not on the caller's path")

	require.Eventually(t, func() bool {
		for i, u := range users {
			if isMember(t, st, u, deadAll[i]) {
				return false
			}
		}
		return true
	}, 2*time.Second, 5*time.Millisecond)
	require.True(t, isMember(t, st, users[0], socketID(users[0], 0)), "live member kept")
	require.False(t, st.mr.Exists(userKey(users[3])), "SREM of the last member drops the SET")
}

func TestLookupByUsers_CorruptRecordSkippedNotPruned(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	u := userID(0)
	seedLive(t, r, []routing.UserID{u}, 1)
	bad := routing.SocketID("u0-bad")
	require.NoError(t, st.mr.Set(sessKey(bad), "{not json"))
	_, err := st.mr.SAdd(userKey(u), string(bad))
	require.NoError(t, err)

	got, err := r.LookupByUsers(context.Background(), []routing.UserID{u})
	require.NoError(t, err)
	require.Equal(t, []routing.SocketID{socketID(u, 0)}, socketsOf(got[u]))

	r.Close() // flush any queued prune
	require.True(t, isMember(t, st, u, bad), "record exists, so the member is not dead")
}

func TestPruner_KeepsMemberWhoseSessionReturned(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	u := userID(0)
	seedLive(t, r, []routing.UserID{u}, 1) // socketID(u,0) has a live record
	dead := addDeadMembers(t, st, []routing.UserID{u})[0]

	// A stale target for a socket that re-registered after the lookup.
	r.pruner.enqueue([]pruneTarget{{user: u, socket: socketID(u, 0)}, {user: u, socket: dead}})
	r.Close()

	require.True(t, isMember(t, st, u, socketID(u, 0)))
	require.False(t, isMember(t, st, u, dead))
}

func TestPruner_CloseFlushesAndIsIdempotent(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	users := usersN(50)
	dead := addDeadMembers(t, st, users)

	targets := make([]pruneTarget, len(users))
	for i, u := range users {
		targets[i] = pruneTarget{user: u, socket: dead[i]}
	}
	r.pruner.enqueue(targets)
	r.Close()
	r.Close()
	r.pruner.enqueue(targets) // after Close: dropped silently, no panic

	for _, u := range users {
		require.False(t, st.mr.Exists(userKey(u)))
	}
}

// gatedCache blocks EvalBatch until release is closed.
type gatedCache struct {
	appport.Cache
	entered chan struct{}
	release chan struct{}
	err     error
}

func (g *gatedCache) EvalBatch(ctx context.Context, script string, calls []appport.EvalCall) ([]appport.EvalResult, error) {
	g.entered <- struct{}{}
	<-g.release
	if g.err != nil {
		return nil, g.err
	}
	return g.Cache.EvalBatch(ctx, script, calls)
}

func TestPruner_FullQueueDropsWithoutBlockingAndDedups(t *testing.T) {
	st := newTestStore(t, 0)
	gc := &gatedCache{Cache: st.cache, entered: make(chan struct{}, 8), release: make(chan struct{})}
	log := &recLogger{}
	p := newPruner(gc, log, pruneConfig{queueSize: 2, batchMax: 1, timeout: time.Second})

	a := pruneTarget{user: "u0", socket: "a"}
	p.enqueue([]pruneTarget{a})
	<-gc.entered // worker holds a, blocked

	done := make(chan struct{})
	go func() {
		p.enqueue([]pruneTarget{a}) // in flight: deduped
		p.enqueue([]pruneTarget{{"u1", "b"}, {"u2", "c"}, {"u3", "d"}, {"u4", "e"}})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("enqueue blocked on a full queue")
	}
	require.Len(t, p.queue, 2)
	require.EqualValues(t, 2, p.dropped.Load())

	close(gc.release)
	p.Close()
	require.Contains(t, log.warned(), "dragonfly: prune queue full, members dropped")
	require.Empty(t, p.pending)
}

func TestPruner_BatchErrorIsLogged(t *testing.T) {
	st := newTestStore(t, 0)
	gc := &gatedCache{Cache: st.cache, entered: make(chan struct{}, 8), release: make(chan struct{}),
		err: errors.New("boom")}
	close(gc.release)
	log := &recLogger{}
	p := newPruner(gc, log, defaultPruneConfig)

	p.enqueue([]pruneTarget{{user: "u0", socket: "a"}})
	p.Close()
	require.Equal(t, []string{"dragonfly: prune batch failed"}, log.warned())
}

func TestPruner_BatchesUpToBatchMax(t *testing.T) {
	st := newTestStore(t, 0)
	gc := &gatedCache{Cache: st.cache, entered: make(chan struct{}, 64), release: make(chan struct{})}
	p := newPruner(gc, &recLogger{}, pruneConfig{queueSize: 64, batchMax: 4, timeout: time.Second})

	p.enqueue([]pruneTarget{{user: "u0", socket: "first"}})
	<-gc.entered
	targets := make([]pruneTarget, 10)
	for i := range targets {
		targets[i] = pruneTarget{user: userID(i), socket: socketID(userID(i), 0)}
	}
	p.enqueue(targets)
	close(gc.release)
	p.Close()

	require.Len(t, gc.entered, 3, "10 queued targets with batchMax=4 -> 3 batches")
}
