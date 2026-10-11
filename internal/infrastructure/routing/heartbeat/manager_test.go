package heartbeat

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/state"
	"socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/internal/infrastructure/routing/epoch"
)

const waitFor = 5 * time.Second

// hbLeases scripts RenewLease: each call takes the next value from cont
// (continuous=true once exhausted) and reports itself on renewed.
type hbLeases struct {
	mu      sync.Mutex
	cont    []bool
	errs    []error
	renewed chan struct{}
}

func (l *hbLeases) RenewLease(context.Context, routing.NodeID, time.Duration) (bool, error) {
	l.mu.Lock()
	c, err := true, error(nil)
	if len(l.cont) > 0 {
		c, l.cont = l.cont[0], l.cont[1:]
	}
	if len(l.errs) > 0 {
		err, l.errs = l.errs[0], l.errs[1:]
	}
	l.mu.Unlock()
	l.renewed <- struct{}{}
	return c, err
}
func (l *hbLeases) Deregister(context.Context, routing.NodeID) error { return nil }
func (l *hbLeases) CandidateDeadNodes(context.Context, time.Duration) ([]routing.NodeID, error) {
	return nil, nil
}
func (l *hbLeases) LeaseAlive(context.Context, routing.NodeID) (bool, error) { return false, nil }
func (l *hbLeases) AcquireReapLock(context.Context, routing.NodeID, time.Duration) (string, bool, error) {
	return "", false, nil
}
func (l *hbLeases) RenewReapLock(context.Context, routing.NodeID, string, time.Duration) (bool, error) {
	return false, nil
}
func (l *hbLeases) ReleaseReapLock(context.Context, routing.NodeID, string) (bool, error) {
	return false, nil
}
func (l *hbLeases) FinalizeReap(context.Context, routing.NodeID, string) (port.FinalizeOutcome, error) {
	return 0, nil
}

// hbRegistry records RegisterBatch calls. Each call reports on entered and,
// when gate is non-nil, waits for gate (or ctx) before answering via fn.
type hbRegistry struct {
	port.ConnectionRegistry
	entered chan []routing.Session
	gate    chan struct{}
	fn      func([]routing.Session) []port.RegisterResult

	inFlight, maxInFlight, calls atomic.Int64
	mu                           sync.Mutex
	deregistered                 []routing.Session
}

func (r *hbRegistry) RegisterBatch(ctx context.Context, ss []routing.Session, _ time.Duration) []port.RegisterResult {
	n := r.inFlight.Add(1)
	defer r.inFlight.Add(-1)
	for {
		m := r.maxInFlight.Load()
		if n <= m || r.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	r.calls.Add(1)
	r.entered <- append([]routing.Session(nil), ss...)
	if r.gate != nil {
		select {
		case <-r.gate:
		case <-ctx.Done():
		}
	}
	if r.fn != nil {
		return r.fn(ss)
	}
	out := make([]port.RegisterResult, len(ss))
	for i := range out {
		out[i] = port.RegisterResult{Won: true}
	}
	return out
}

func (r *hbRegistry) Deregister(_ context.Context, s routing.Session) (bool, error) {
	r.mu.Lock()
	r.deregistered = append(r.deregistered, s)
	r.mu.Unlock()
	return true, nil
}

type nopLog struct{}

func (nopLog) Info(string, ...any)  {}
func (nopLog) Warn(string, ...any)  {}
func (nopLog) Error(string, ...any) {}

type nodeID string

func (n nodeID) NodeID() routing.NodeID { return routing.NodeID(n) }
func (nodeID) ShardCount() int          { return 1 }
func (nodeID) InboxChannel(int) string  { return "" }
func (nodeID) InboxChannels() []string  { return nil }

type harness struct {
	m      *Manager
	leases *hbLeases
	reg    *hbRegistry
	table  *state.SessionTable
	tick   chan time.Time
	clock  atomic.Int64 // unix nanos
	cancel context.CancelFunc
}

const leaseTTL = 15 * time.Second

func newHarness(t *testing.T, sessions int) *harness {
	t.Helper()
	h := &harness{
		leases: &hbLeases{renewed: make(chan struct{}, 64)},
		reg:    &hbRegistry{entered: make(chan []routing.Session, 64)},
		table:  state.NewSessionTable(0),
		tick:   make(chan time.Time),
	}
	epochs := epoch.NewAllocator(1)
	for i := range sessions {
		id := routing.SocketID("s" + string(rune('a'+i)))
		s, err := routing.NewSession(routing.UserID("u"+string(rune('a'+i))), "d", id, "node-a",
			epochs.Next(id), time.Unix(1, 0), nil)
		require.NoError(t, err)
		h.table.Put(s)
	}
	reaper := usecase.NewReapDeadNodes(h.leases, h.reg, port.NoopMetrics{}, nopLog{}, time.Second, time.Second)
	h.m = NewManager(nodeID("node-a"), h.leases, h.reg, epochs, h.table, reaper,
		port.NoopMetrics{}, nopLog{}, Config{
			LeaseTTL: leaseTTL, LeaseRenew: time.Second, ConnTTL: time.Minute,
			ConnRefresh: 2 * time.Second, ReapScan: 3 * time.Second,
		})
	h.clock.Store(time.Unix(1_700_000_000, 0).UnixNano())
	h.m.now = func() time.Time { return time.Unix(0, h.clock.Load()) }
	h.m.newTicker = func(d time.Duration) (<-chan time.Time, func()) {
		if d == time.Second {
			return h.tick, func() {}
		}
		return nil, func() {} // flush/reap never fire
	}
	return h
}

func (h *harness) start(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	require.NoError(t, h.m.Start(ctx))
	h.awaitRenew(t) // initial renewal
	t.Cleanup(func() { h.stop(t) })
}

// stop cancels and waits for every loop; failing to return is a leak.
func (h *harness) stop(t *testing.T) {
	t.Helper()
	h.cancel()
	done := make(chan struct{})
	go func() { h.m.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(waitFor):
		t.Fatal("manager goroutines did not stop")
	}
}

func (h *harness) advance(d time.Duration) { h.clock.Add(int64(d)) }

// renew fires one lease tick and waits until RenewLease was called.
func (h *harness) renew(t *testing.T) {
	t.Helper()
	select {
	case h.tick <- time.Time{}:
	case <-time.After(waitFor):
		t.Fatal("lease loop not receiving ticks (blocked?)")
	}
	h.awaitRenew(t)
}

func (h *harness) awaitRenew(t *testing.T) {
	t.Helper()
	select {
	case <-h.leases.renewed:
	case <-time.After(waitFor):
		t.Fatal("no lease renewal")
	}
}

func (h *harness) awaitBatch(t *testing.T) []routing.Session {
	t.Helper()
	select {
	case ss := <-h.reg.entered:
		return ss
	case <-time.After(waitFor):
		t.Fatal("no re-assert batch")
		return nil
	}
}

func TestLease_SilentLapseTriggersReassert(t *testing.T) {
	h := newHarness(t, 2)
	h.leases.cont = []bool{true, false} // initial ok; first tick finds the lease gone
	h.start(t)

	h.renew(t)
	batch := h.awaitBatch(t)
	require.Len(t, batch, 2)
	for _, s := range batch {
		require.Equal(t, routing.Epoch(2), s.Epoch, "epoch bumped past the registered one")
		cur, ok := h.table.Get(s.SocketID)
		require.True(t, ok)
		require.Equal(t, s.Epoch, cur.Epoch, "local table carries the re-asserted epoch")
	}
}

func TestLease_StartWithoutContinuityReasserts(t *testing.T) {
	h := newHarness(t, 1)
	h.leases.cont = []bool{false} // fresh incarnation: lease was absent or someone else's
	h.start(t)

	h.renew(t) // continuous now, but the startup lapse is still owed
	h.awaitBatch(t)
}

func TestLease_RenewalGapBeyondTTLTriggersReassert(t *testing.T) {
	h := newHarness(t, 1)
	h.start(t)

	h.advance(leaseTTL + time.Second) // renewal stalled past the TTL
	h.renew(t)                        // the store still says "continuous"
	h.awaitBatch(t)
}

func TestLease_ContinuousRenewalDoesNotReassert(t *testing.T) {
	h := newHarness(t, 1)
	h.start(t)
	for range 3 {
		h.advance(time.Second)
		h.renew(t)
	}
	h.stop(t)
	require.Zero(t, h.reg.calls.Load())
	require.Empty(t, h.m.reassertReq)
}

func TestLease_RenewErrorThenRecoveryReasserts(t *testing.T) {
	h := newHarness(t, 1)
	h.leases.errs = []error{nil, errors.New("timeout")}
	h.start(t)

	h.renew(t) // fails
	require.Zero(t, h.reg.calls.Load())
	h.renew(t) // recovers
	h.awaitBatch(t)
}

func TestLease_RenewalContinuesWhileReassertRuns(t *testing.T) {
	h := newHarness(t, 1)
	h.reg.gate = make(chan struct{})
	h.leases.cont = []bool{true, false}
	h.start(t)

	h.renew(t)
	h.awaitBatch(t) // re-assert is now blocked in RegisterBatch
	for range 5 {
		h.advance(time.Second)
		h.renew(t) // would time out if the lease loop waited on re-assert
	}
	close(h.reg.gate)
}

func TestReassert_SingleFlightCoalescesTriggers(t *testing.T) {
	h := newHarness(t, 1)
	h.reg.gate = make(chan struct{})
	h.leases.cont = []bool{true, false, false, false, false}
	h.start(t)

	h.renew(t)
	h.awaitBatch(t) // run 1 blocked
	for range 3 {
		h.renew(t) // more lapses while run 1 is in progress
	}
	close(h.reg.gate)
	h.awaitBatch(t) // run 2: the coalesced request
	h.stop(t)

	require.EqualValues(t, 2, h.reg.calls.Load(), "one running + one coalesced, never more")
	require.EqualValues(t, 1, h.reg.maxInFlight.Load(), "never two re-asserts at once")
}

func TestReassert_DoesNotResurrectClosedSocket(t *testing.T) {
	h := newHarness(t, 2)
	gone, _ := h.table.Get("sa")
	h.reg.fn = func(ss []routing.Session) []port.RegisterResult {
		h.table.Remove("sb") // sb disconnects while its registration is in flight
		out := make([]port.RegisterResult, len(ss))
		for i := range out {
			out[i] = port.RegisterResult{Won: true}
		}
		return out
	}
	h.table.Remove(gone.SocketID) // sa disconnected before the run

	st := h.m.reassertAll(context.Background())
	batch := h.awaitBatch(t)
	require.Len(t, batch, 1)
	require.Equal(t, routing.SocketID("sb"), batch[0].SocketID)
	_, ok := h.table.Get("sa")
	require.False(t, ok, "not put back into the local table")
	require.Equal(t, 1, st.compensated)
	require.Len(t, h.reg.deregistered, 1)
	require.Equal(t, batch[0], h.reg.deregistered[0], "withdrawn with exactly the epoch written")
}

func TestReassert_FailuresRetryAfterNextRenewal(t *testing.T) {
	h := newHarness(t, 1)
	var fail atomic.Bool
	fail.Store(true)
	h.reg.fn = func(ss []routing.Session) []port.RegisterResult {
		out := make([]port.RegisterResult, len(ss))
		for i := range out {
			if fail.Swap(false) {
				out[i] = port.RegisterResult{Err: errors.New("timeout")}
			} else {
				out[i] = port.RegisterResult{Won: true}
			}
		}
		return out
	}
	h.leases.cont = []bool{true, false}
	h.start(t)

	h.renew(t)
	h.awaitBatch(t) // fails
	require.Eventually(t, h.m.retryReassert.Load, waitFor, time.Millisecond)
	h.renew(t) // continuous, but a retry is owed
	h.awaitBatch(t)
}

func TestManager_ShutdownStopsReassertMidRun(t *testing.T) {
	h := newHarness(t, 1)
	h.reg.gate = make(chan struct{}) // never opened
	h.leases.cont = []bool{true, false}
	h.start(t)

	h.renew(t)
	h.awaitBatch(t)
	h.stop(t) // RegisterBatch unblocks on ctx; every loop must exit
	assert.EqualValues(t, 1, h.reg.calls.Load())
}
