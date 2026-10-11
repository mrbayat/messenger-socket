package dragonfly

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	appport "socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/domain/routing"
)

func session(t *testing.T, u, sid string, node routing.NodeID, epoch routing.Epoch) routing.Session {
	t.Helper()
	s, err := routing.NewSession(routing.UserID(u), "d0", routing.SocketID(sid), node, epoch, time.Unix(1_700_000_000, 0), nil)
	require.NoError(t, err)
	return s
}

func register(t *testing.T, r *Registry, s routing.Session) {
	t.Helper()
	won, err := r.Register(context.Background(), s, time.Hour)
	require.NoError(t, err)
	require.True(t, won)
}

// registryIntact reports whether s's record, user member and node field all exist.
func registryIntact(t *testing.T, st *testStore, s routing.Session) bool {
	t.Helper()
	return st.mr.Exists(sessKey(s.SocketID)) && isMember(t, st, s.UserID, s.SocketID) &&
		st.mr.HGet(nodeKey(s.NodeID), string(s.SocketID)) != ""
}

func reapOne(t *testing.T, r *Registry, s routing.Session) port.ReapResult {
	t.Helper()
	res := r.ReapBatch(context.Background(), []routing.Session{s})
	require.Len(t, res, 1)
	require.NoError(t, res[0].Err)
	return res[0]
}

func TestReapScript_LeaseAliveTouchesNothing(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	s := session(t, "u1", "s1", "node-a", 1)
	register(t, r, s)
	require.NoError(t, st.mr.Set(leaseKey("node-a"), "x"))

	require.Equal(t, port.ReapLeaseAlive, reapOne(t, r, s).Outcome)
	reaped, err := r.Reap(context.Background(), s, s.Epoch)
	require.NoError(t, err)
	require.False(t, reaped)
	require.True(t, registryIntact(t, st, s))
}

func TestReapScript_MovedSessionOnlyDropsDeadNodeField(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	live := session(t, "u1", "s1", "node-b", 5)
	register(t, r, live)
	st.mr.HSet(nodeKey("node-a"), "s1", "u1|d0|1") // stale entry left on the dead node

	stale := session(t, "u1", "s1", "node-a", 1)
	require.Equal(t, port.ReapMovedNode, reapOne(t, r, stale).Outcome)
	require.True(t, registryIntact(t, st, live), "current record, user member and owner hash untouched")
	require.False(t, st.mr.Exists(nodeKey("node-a")), "dead node's stale field removed")
}

func TestReapScript_EpochFenceProtectsNewerSession(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	s := session(t, "u1", "s1", "node-a", 3)
	register(t, r, s)

	older := s.WithEpoch(2)
	require.Equal(t, port.ReapNewerEpoch, reapOne(t, r, older).Outcome)
	require.True(t, registryIntact(t, st, s))

	require.Equal(t, port.ReapRemoved, reapOne(t, r, s).Outcome)
	require.False(t, st.mr.Exists(sessKey("s1")))
	require.False(t, isMember(t, st, "u1", "s1"))
	require.False(t, st.mr.Exists(nodeKey("node-a")))
}

func TestReapScript_AlreadyGoneAndUnreadable(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	gone := session(t, "u1", "s1", "node-a", 1)
	_, err := st.mr.SAdd(userKey("u1"), "s1")
	require.NoError(t, err)
	st.mr.HSet(nodeKey("node-a"), "s1", "u1|d0|1")
	require.Equal(t, port.ReapAlreadyGone, reapOne(t, r, gone).Outcome)
	require.False(t, isMember(t, st, "u1", "s1"))
	require.Equal(t, "", st.mr.HGet(nodeKey("node-a"), "s1"))

	bad := session(t, "u2", "s2", "node-a", 1)
	require.NoError(t, st.mr.Set(sessKey("s2"), "{not json"))
	st.mr.HSet(nodeKey("node-a"), "s2", "u2|d0|1")
	require.Equal(t, port.ReapUnreadable, reapOne(t, r, bad).Outcome)
	require.Equal(t, "u2|d0|1", st.mr.HGet(nodeKey("node-a"), "s2"), "kept for a later scan")
}

func TestRegisterBatch_FencesPerSession(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	register(t, r, session(t, "u1", "s1", "node-a", 5))

	res := r.RegisterBatch(context.Background(), []routing.Session{
		session(t, "u1", "s1", "node-a", 4), // older than stored
		session(t, "u2", "s2", "node-a", 1),
		session(t, "u1", "s1", "node-a", 6),
	}, time.Hour)
	require.Equal(t, []port.RegisterResult{{Won: false}, {Won: true}, {Won: true}}, res)
	got, err := r.LookupByUsers(context.Background(), []routing.UserID{"u1"})
	require.NoError(t, err)
	require.Equal(t, routing.Epoch(6), got["u1"][0].Epoch)
}

func TestRegisterBatch_SplitsIntoBoundedPipelines(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistry(t, st)
	ss := make([]routing.Session, batchMax*2+1)
	for i := range ss {
		ss[i] = session(t, "u"+strconv.Itoa(i), "s"+strconv.Itoa(i), "node-a", 1)
	}
	ctx := traced(context.Background())
	_ = r.RegisterBatch(ctx, ss[:1], time.Hour) // load the script
	st.hook.trips.Store(0)

	for _, res := range r.RegisterBatch(ctx, ss, time.Hour) {
		require.Equal(t, port.RegisterResult{Won: true}, res)
	}
	require.EqualValues(t, 3, st.hook.trips.Load())
}

func TestRenewLease_ReportsContinuity(t *testing.T) {
	st := newTestStore(t, 0)
	ls := NewLeaseStore(st.cache, time.Now, time.Minute)
	ctx := context.Background()
	require.NoError(t, st.mr.Set(candidateKey("node-a"), "1"))

	cont, err := ls.RenewLease(ctx, "node-a", time.Second)
	require.NoError(t, err)
	require.False(t, cont, "no prior lease")
	require.False(t, st.mr.Exists(candidateKey("node-a")), "own candidacy cleared")
	ok, _ := st.mr.SIsMember(nodeRegistryKey, "node-a")
	require.True(t, ok)

	cont, err = ls.RenewLease(ctx, "node-a", time.Second)
	require.NoError(t, err)
	require.True(t, cont)

	st.mr.FastForward(2 * time.Second) // lease expires silently
	cont, err = ls.RenewLease(ctx, "node-a", time.Second)
	require.NoError(t, err)
	require.False(t, cont, "silent expiry detected")

	other := NewLeaseStore(st.cache, time.Now, time.Minute) // same node id, other process
	cont, err = other.RenewLease(ctx, "node-a", time.Second)
	require.NoError(t, err)
	require.False(t, cont, "another incarnation's lease is not continuity")
	cont, err = ls.RenewLease(ctx, "node-a", time.Second)
	require.NoError(t, err)
	require.False(t, cont)
}

func TestReapLock_OnlyOwnerRenewsOrReleases(t *testing.T) {
	st := newTestStore(t, 0)
	ls := NewLeaseStore(st.cache, time.Now, time.Minute)
	ctx := context.Background()

	tokA, ok, err := ls.AcquireReapLock(ctx, "dead", time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = ls.AcquireReapLock(ctx, "dead", time.Second)
	require.NoError(t, err)
	require.False(t, ok, "held")

	st.mr.FastForward(2 * time.Second) // A's lock expires
	tokB, ok, err := ls.AcquireReapLock(ctx, "dead", time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEqual(t, tokA, tokB)

	renewed, err := ls.RenewReapLock(ctx, "dead", tokA, time.Minute)
	require.NoError(t, err)
	require.False(t, renewed)
	released, err := ls.ReleaseReapLock(ctx, "dead", tokA)
	require.NoError(t, err)
	require.False(t, released)
	v, err := st.mr.Get(reapLockKey("dead"))
	require.NoError(t, err)
	require.Equal(t, tokB, v, "B's lock untouched by A")
	require.LessOrEqual(t, st.mr.TTL(reapLockKey("dead")), time.Second)

	renewed, err = ls.RenewReapLock(ctx, "dead", tokB, time.Minute)
	require.NoError(t, err)
	require.True(t, renewed)
	require.Greater(t, st.mr.TTL(reapLockKey("dead")), time.Second)
	released, err = ls.ReleaseReapLock(ctx, "dead", tokB)
	require.NoError(t, err)
	require.True(t, released)
	require.False(t, st.mr.Exists(reapLockKey("dead")))
}

func TestFinalizeReap_RequiresEmptyHashNoLeaseAndOwnedLock(t *testing.T) {
	st := newTestStore(t, 0)
	ls := NewLeaseStore(st.cache, time.Now, time.Minute)
	ctx := context.Background()
	_, err := st.mr.SAdd(nodeRegistryKey, "dead")
	require.NoError(t, err)
	require.NoError(t, st.mr.Set(candidateKey("dead"), "1"))
	tok, ok, err := ls.AcquireReapLock(ctx, "dead", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	retained := func() {
		t.Helper()
		member, _ := st.mr.SIsMember(nodeRegistryKey, "dead")
		require.True(t, member)
		require.True(t, st.mr.Exists(candidateKey("dead")))
	}

	st.mr.HSet(nodeKey("dead"), "s1", "u1|d0|1")
	out, err := ls.FinalizeReap(ctx, "dead", tok)
	require.NoError(t, err)
	require.Equal(t, port.FinalizeNodeNotEmpty, out)
	retained()
	st.mr.HDel(nodeKey("dead"), "s1")

	require.NoError(t, st.mr.Set(leaseKey("dead"), "x"))
	out, err = ls.FinalizeReap(ctx, "dead", tok)
	require.NoError(t, err)
	require.Equal(t, port.FinalizeLeaseAlive, out)
	retained()
	st.mr.Del(leaseKey("dead"))

	out, err = ls.FinalizeReap(ctx, "dead", "not-the-owner")
	require.NoError(t, err)
	require.Equal(t, port.FinalizeLockLost, out)
	retained()
	require.True(t, st.mr.Exists(reapLockKey("dead")))

	out, err = ls.FinalizeReap(ctx, "dead", tok)
	require.NoError(t, err)
	require.Equal(t, port.FinalizeDone, out)
	member, _ := st.mr.SIsMember(nodeRegistryKey, "dead")
	require.False(t, member)
	require.False(t, st.mr.Exists(candidateKey("dead")))
	require.False(t, st.mr.Exists(reapLockKey("dead")))
}

// failingReapCache fails the per-call result at index failAt of every reap
// batch while failures > 0, simulating a partial pipeline failure.
type failingReapCache struct {
	appport.Cache
	failAt   int
	failures atomic.Int64
}

func (c *failingReapCache) EvalBatch(ctx context.Context, script string, calls []appport.EvalCall) ([]appport.EvalResult, error) {
	if script != reapScript || c.failures.Load() == 0 {
		return c.Cache.EvalBatch(ctx, script, calls)
	}
	c.failures.Add(-1)
	rest := make([]appport.EvalCall, 0, len(calls))
	rest = append(rest, calls[:c.failAt]...)
	rest = append(rest, calls[c.failAt+1:]...)
	res, err := c.Cache.EvalBatch(ctx, script, rest)
	if err != nil {
		return nil, err
	}
	out := make([]appport.EvalResult, 0, len(calls))
	out = append(out, res[:c.failAt]...)
	out = append(out, appport.EvalResult{Err: errors.New("i/o timeout")})
	return append(out, res[c.failAt:]...), nil
}

func seedReapable(t *testing.T, st *testStore, r *Registry, node routing.NodeID, n int) []routing.Session {
	t.Helper()
	out := make([]routing.Session, n)
	for i := range out {
		out[i] = session(t, "u"+strconv.Itoa(i), "s"+strconv.Itoa(i), node, 1)
		register(t, r, out[i])
	}
	_, err := st.mr.SAdd(nodeRegistryKey, string(node))
	require.NoError(t, err)
	require.NoError(t, st.mr.Set(candidateKey(node), strconv.FormatInt(time.Now().Add(-time.Hour).Unix(), 10)))
	return out
}

func TestReapE2E_PartialBatchFailureKeepsNodeThenRetrySucceeds(t *testing.T) {
	st := newTestStore(t, 0)
	fc := &failingReapCache{Cache: st.cache, failAt: 1}
	fc.failures.Store(1)
	r := newRegistryWith(fc, &recLogger{}, defaultPruneConfig)
	t.Cleanup(r.Close)
	ls := NewLeaseStore(fc, time.Now, time.Hour)
	uc := usecase.NewReapDeadNodes(ls, r, port.NoopMetrics{}, &recLogger{}, time.Second, 20*time.Second)
	sessions := seedReapable(t, st, r, "dead", 3)

	n, err := uc.Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, n)
	member, _ := st.mr.SIsMember(nodeRegistryKey, "dead")
	require.True(t, member, "not finalized after a failed reap")
	require.True(t, st.mr.Exists(candidateKey("dead")))
	require.False(t, st.mr.Exists(reapLockKey("dead")), "own lock released for the next scan")
	left, err := st.mr.HKeys(nodeKey("dead"))
	require.NoError(t, err)
	require.Len(t, left, 1, "the failed session's field stays for the retry")

	n, err = uc.Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	member, _ = st.mr.SIsMember(nodeRegistryKey, "dead")
	require.False(t, member)
	require.False(t, st.mr.Exists(nodeKey("dead")))
	for _, s := range sessions {
		require.False(t, st.mr.Exists(sessKey(s.SocketID)))
	}
}

func TestReapE2E_LiveLeaseBlocksReapAndFinalize(t *testing.T) {
	st := newTestStore(t, 0)
	sessions := seedReapable(t, st, newRegistry(t, st), "node-a", 2)
	// The node's lease comes back after the reaper's LeaseAlive re-check,
	// right before reap.lua runs.
	r := newRegistryWith(&leaseOnReap{Cache: st.cache, mr: st}, &recLogger{}, defaultPruneConfig)
	t.Cleanup(r.Close)
	ls := NewLeaseStore(st.cache, time.Now, time.Hour)
	uc := usecase.NewReapDeadNodes(ls, r, port.NoopMetrics{}, &recLogger{}, time.Second, 20*time.Second)

	n, err := uc.Run(context.Background())
	require.NoError(t, err)
	require.Zero(t, n)
	for _, s := range sessions {
		require.True(t, registryIntact(t, st, s))
	}
	member, _ := st.mr.SIsMember(nodeRegistryKey, "node-a")
	require.True(t, member)
	require.False(t, st.mr.Exists(reapLockKey("node-a")), "own lock released")
}

// leaseOnReap recreates node-a's lease right before the first reap batch.
type leaseOnReap struct {
	appport.Cache
	mr *testStore
}

func (c *leaseOnReap) EvalBatch(ctx context.Context, script string, calls []appport.EvalCall) ([]appport.EvalResult, error) {
	if script == reapScript {
		_ = c.mr.mr.Set(leaseKey("node-a"), "x")
	}
	return c.Cache.EvalBatch(ctx, script, calls)
}

func TestDeregister_EmptyNodeDropsLeaseAndMembership(t *testing.T) {
	st := newTestStore(t, 0)
	ctx := context.Background()
	ls := NewLeaseStore(st.cache, nil, time.Minute)
	_, err := ls.RenewLease(ctx, "node-a", 15*time.Second)
	require.NoError(t, err)
	require.NoError(t, st.mr.Set(candidateKey("node-a"), "1"))

	require.NoError(t, ls.Deregister(ctx, "node-a"))
	require.False(t, st.mr.Exists(leaseKey("node-a")))
	require.False(t, st.mr.Exists(candidateKey("node-a")))
	member, _ := st.mr.SIsMember(nodeRegistryKey, "node-a")
	require.False(t, member)
}

func TestDeregister_LeftoverSessionsStayReapable(t *testing.T) {
	st := newTestStore(t, 0)
	ctx := context.Background()
	r := newRegistry(t, st)
	ls := NewLeaseStore(st.cache, nil, time.Minute)
	_, err := ls.RenewLease(ctx, "node-a", 15*time.Second)
	require.NoError(t, err)
	s := session(t, "u1", "s1", "node-a", 1)
	register(t, r, s)

	require.NoError(t, ls.Deregister(ctx, "node-a"))
	require.False(t, st.mr.Exists(leaseKey("node-a")), "own lease released")
	member, _ := st.mr.SIsMember(nodeRegistryKey, "node-a")
	require.True(t, member, "kept so the reaper can find the leftover")

	reaper := NewLeaseStore(st.cache, nil, time.Minute)
	uc := usecase.NewReapDeadNodes(reaper, r, port.NoopMetrics{}, &recLogger{}, 0, 20*time.Second)
	_, err = uc.Run(ctx) // first observation starts the grace window
	require.NoError(t, err)
	n, err := uc.Run(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.False(t, registryIntact(t, st, s))
	member, _ = st.mr.SIsMember(nodeRegistryKey, "node-a")
	require.False(t, member, "finalized once empty")
}

func TestDeregister_LeaseOfAnotherIncarnationUntouched(t *testing.T) {
	st := newTestStore(t, 0)
	ctx := context.Background()
	old := NewLeaseStore(st.cache, nil, time.Minute)
	cur := NewLeaseStore(st.cache, nil, time.Minute)
	_, err := cur.RenewLease(ctx, "node-a", 15*time.Second)
	require.NoError(t, err)

	require.NoError(t, old.Deregister(ctx, "node-a"))
	v, err := st.mr.Get(leaseKey("node-a"))
	require.NoError(t, err)
	require.Equal(t, cur.incarnation, v)
	member, _ := st.mr.SIsMember(nodeRegistryKey, "node-a")
	require.True(t, member)
	continuous, err := cur.RenewLease(ctx, "node-a", 15*time.Second)
	require.NoError(t, err)
	require.True(t, continuous, "the live incarnation never saw a lapse")
}

// shortEvalCache drops the last result of every EvalBatch reply, breaking
// the positional contract.
type shortEvalCache struct{ appport.Cache }

func (c shortEvalCache) EvalBatch(ctx context.Context, script string, calls []appport.EvalCall) ([]appport.EvalResult, error) {
	res, err := c.Cache.EvalBatch(ctx, script, calls)
	if len(res) > 0 {
		res = res[:len(res)-1]
	}
	return res, err
}

func TestBatches_ShortEvalReplyFailsEverySessionWithoutPanic(t *testing.T) {
	st := newTestStore(t, 0)
	r := newRegistryWith(shortEvalCache{st.cache}, &recLogger{}, defaultPruneConfig)
	t.Cleanup(r.Close)
	ss := []routing.Session{session(t, "u1", "s1", "dead", 1), session(t, "u2", "s2", "dead", 1)}

	for _, res := range r.RegisterBatch(context.Background(), ss, time.Hour) {
		require.ErrorContains(t, res.Err, "2 calls")
		require.False(t, res.Won)
	}
	for _, res := range r.ReapBatch(context.Background(), ss) {
		require.ErrorContains(t, res.Err, "2 calls")
	}
}
