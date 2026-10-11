package usecase

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/state"
	"socket-gateway-service/internal/domain/routing"
)

// ---------------------------------------------------------------------------
// Hand-written fakes/stubs (structs with function fields + call recorders).
// ---------------------------------------------------------------------------

type registerCall struct {
	session routing.Session
	ttl     time.Duration
}

type reapCall struct {
	session     routing.Session
	memberEpoch routing.Epoch
}

// fakeRegistry is a hand-written port.ConnectionRegistry. Behaviour is
// configured via function fields; every call is recorded for assertions.
type fakeRegistry struct {
	mu sync.Mutex

	registerFn       func(routing.Session, time.Duration) (bool, error)
	deregisterFn     func(routing.Session) (bool, error)
	sessionsOfNodeFn func(routing.NodeID) ([]routing.Session, error)
	reapFn           func(routing.Session, routing.Epoch) (bool, error)
	reapBatchFn      func(context.Context, []routing.Session) []port.ReapResult

	registerCalls   []registerCall
	deregisterCalls []routing.Session
	sessionsOfNode  []routing.NodeID
	reapCalls       []reapCall
	reapBatches     []int
}

func (f *fakeRegistry) Register(_ context.Context, s routing.Session, ttl time.Duration) (bool, error) {
	f.mu.Lock()
	f.registerCalls = append(f.registerCalls, registerCall{s, ttl})
	f.mu.Unlock()
	if f.registerFn != nil {
		return f.registerFn(s, ttl)
	}
	return true, nil
}

func (f *fakeRegistry) Deregister(_ context.Context, s routing.Session) (bool, error) {
	f.mu.Lock()
	f.deregisterCalls = append(f.deregisterCalls, s)
	f.mu.Unlock()
	if f.deregisterFn != nil {
		return f.deregisterFn(s)
	}
	return true, nil
}

func (f *fakeRegistry) LookupByUsers(context.Context, []routing.UserID) (map[routing.UserID][]routing.Session, error) {
	return nil, nil
}

func (f *fakeRegistry) SessionsOfNode(_ context.Context, n routing.NodeID) ([]routing.Session, error) {
	f.mu.Lock()
	f.sessionsOfNode = append(f.sessionsOfNode, n)
	f.mu.Unlock()
	if f.sessionsOfNodeFn != nil {
		return f.sessionsOfNodeFn(n)
	}
	return nil, nil
}

func (f *fakeRegistry) Reap(_ context.Context, s routing.Session, memberEpoch routing.Epoch) (bool, error) {
	f.mu.Lock()
	f.reapCalls = append(f.reapCalls, reapCall{s, memberEpoch})
	f.mu.Unlock()
	if f.reapFn != nil {
		return f.reapFn(s, memberEpoch)
	}
	return true, nil
}

func (f *fakeRegistry) RegisterBatch(ctx context.Context, ss []routing.Session, ttl time.Duration) []port.RegisterResult {
	out := make([]port.RegisterResult, len(ss))
	for i, s := range ss {
		won, err := f.Register(ctx, s, ttl)
		out[i] = port.RegisterResult{Won: won, Err: err}
	}
	return out
}

// ReapBatch maps reapFn per session: true -> removed, false -> newer epoch
// kept, error -> per-session error. reapBatchFn, if set, replaces it.
func (f *fakeRegistry) ReapBatch(ctx context.Context, ss []routing.Session) []port.ReapResult {
	f.mu.Lock()
	f.reapBatches = append(f.reapBatches, len(ss))
	f.mu.Unlock()
	if f.reapBatchFn != nil {
		for _, s := range ss {
			f.mu.Lock()
			f.reapCalls = append(f.reapCalls, reapCall{s, s.Epoch})
			f.mu.Unlock()
		}
		return f.reapBatchFn(ctx, ss)
	}
	out := make([]port.ReapResult, len(ss))
	for i, s := range ss {
		ok, err := f.Reap(ctx, s, s.Epoch)
		switch {
		case err != nil:
			out[i] = port.ReapResult{Err: err}
		case ok:
			out[i] = port.ReapResult{Outcome: port.ReapRemoved}
		default:
			out[i] = port.ReapResult{Outcome: port.ReapNewerEpoch}
		}
	}
	return out
}

func (f *fakeRegistry) RefreshTTL(context.Context, []routing.Session, time.Duration) error {
	return nil
}
func (f *fakeRegistry) HealthCheck(context.Context) error { return nil }

// fakeEpochs is a hand-written port.EpochAllocator.
type fakeEpochs struct {
	mu          sync.Mutex
	next        routing.Epoch
	forgetCalls []routing.SocketID
}

func (f *fakeEpochs) Next(routing.SocketID) routing.Epoch {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next++
	return f.next
}

func (f *fakeEpochs) Forget(id routing.SocketID) {
	f.mu.Lock()
	f.forgetCalls = append(f.forgetCalls, id)
	f.mu.Unlock()
}

// fakeIdentity is a hand-written port.NodeIdentity.
type fakeIdentity struct {
	node   routing.NodeID
	shards int
}

func (f fakeIdentity) NodeID() routing.NodeID  { return f.node }
func (f fakeIdentity) ShardCount() int         { return f.shards }
func (f fakeIdentity) InboxChannel(int) string { return "" }
func (f fakeIdentity) InboxChannels() []string { return nil }

// fakeResolver is a hand-written port.ConnectionResolver.
type fakeResolver struct {
	res port.ResolveResult
	err error
}

func (f fakeResolver) Resolve(context.Context, routing.OutboundMessage) (port.ResolveResult, error) {
	return f.res, f.err
}

type recordedPublish struct {
	node  routing.NodeID
	shard int
	env   port.InboxEnvelope
}

// fakePublisher is a hand-written port.RoutingPublisher.
type fakePublisher struct {
	mu        sync.Mutex
	calls     []recordedPublish
	receivers int
	err       error
	// per-node override lets a test fail exactly one destination bucket.
	receiversByNode map[routing.NodeID]int
}

func (f *fakePublisher) PublishToNode(_ context.Context, node routing.NodeID, shard int, env port.InboxEnvelope) (int, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedPublish{node, shard, env})
	f.mu.Unlock()
	if f.receiversByNode != nil {
		if r, ok := f.receiversByNode[node]; ok {
			return r, f.err
		}
	}
	return f.receivers, f.err
}

// fakeMiss is a hand-written port.MissReporter that records every miss.
type fakeMiss struct {
	mu     sync.Mutex
	misses []routing.DeliveryMiss
}

func (f *fakeMiss) ReportMiss(_ context.Context, m routing.DeliveryMiss) {
	f.mu.Lock()
	f.misses = append(f.misses, m)
	f.mu.Unlock()
}

func (f *fakeMiss) count(r routing.MissReason) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, m := range f.misses {
		if m.Reason == r {
			n++
		}
	}
	return n
}

func (f *fakeMiss) all() []routing.DeliveryMiss {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]routing.DeliveryMiss(nil), f.misses...)
}

// fakeLocalDispatcher is a hand-written port.LocalSocketDispatcher.
type fakeLocalDispatcher struct {
	mu      sync.Mutex
	present map[routing.SocketID]bool
	emits   map[routing.SocketID]int
	err     error
	// capture the user id propagated via delivery context.
	seenUserIDs []string
	seenEvents  []string
}

func (f *fakeLocalDispatcher) EmitLocal(ctx context.Context, id routing.SocketID, eventName string, _ []byte) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seenUserIDs = append(f.seenUserIDs, port.DeliveryUserIDFromContext(ctx))
	f.seenEvents = append(f.seenEvents, eventName)
	if f.err != nil {
		return false, f.err
	}
	if !f.present[id] {
		return false, nil
	}
	if f.emits == nil {
		f.emits = map[routing.SocketID]int{}
	}
	f.emits[id]++
	return true, nil
}

// memDedup is a hand-written Deduper: first sight of a key returns false.
type memDedup struct {
	mu   sync.Mutex
	seen map[string]bool
}

func newMemDedup() *memDedup { return &memDedup{seen: map[string]bool{}} }

func (d *memDedup) Seen(k string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.seen[k] {
		return true
	}
	d.seen[k] = true
	return false
}

// fakeLeases is a hand-written port.NodeLeaseStore. The reap lock is
// granted under token "tok-<node>".
type fakeLeases struct {
	mu sync.Mutex

	candidatesFn func() ([]routing.NodeID, error)
	acquireFn    func(routing.NodeID) (bool, error)
	aliveFn      func(routing.NodeID) (bool, error)
	finalizeFn   func(routing.NodeID) (port.FinalizeOutcome, error)
	renewLockFn  func(routing.NodeID, string) (bool, error)

	acquireCalls   []routing.NodeID
	finalizeCalls  []routing.NodeID
	renewLockCalls []string
	releaseCalls   []string
}

func (f *fakeLeases) RenewLease(context.Context, routing.NodeID, time.Duration) (bool, error) {
	return true, nil
}
func (f *fakeLeases) Deregister(context.Context, routing.NodeID) error { return nil }

func (f *fakeLeases) RenewReapLock(_ context.Context, n routing.NodeID, token string, _ time.Duration) (bool, error) {
	f.mu.Lock()
	f.renewLockCalls = append(f.renewLockCalls, token)
	f.mu.Unlock()
	if f.renewLockFn != nil {
		return f.renewLockFn(n, token)
	}
	return token == "tok-"+string(n), nil
}

func (f *fakeLeases) ReleaseReapLock(_ context.Context, _ routing.NodeID, token string) (bool, error) {
	f.mu.Lock()
	f.releaseCalls = append(f.releaseCalls, token)
	f.mu.Unlock()
	return true, nil
}

func (f *fakeLeases) CandidateDeadNodes(context.Context, time.Duration) ([]routing.NodeID, error) {
	if f.candidatesFn != nil {
		return f.candidatesFn()
	}
	return nil, nil
}

func (f *fakeLeases) LeaseAlive(_ context.Context, n routing.NodeID) (bool, error) {
	if f.aliveFn != nil {
		return f.aliveFn(n)
	}
	return false, nil
}

func (f *fakeLeases) AcquireReapLock(_ context.Context, n routing.NodeID, _ time.Duration) (string, bool, error) {
	f.mu.Lock()
	f.acquireCalls = append(f.acquireCalls, n)
	f.mu.Unlock()
	got := true
	var err error
	if f.acquireFn != nil {
		got, err = f.acquireFn(n)
	}
	if err != nil || !got {
		return "", false, err
	}
	return "tok-" + string(n), true, nil
}

func (f *fakeLeases) FinalizeReap(_ context.Context, n routing.NodeID, _ string) (port.FinalizeOutcome, error) {
	f.mu.Lock()
	f.finalizeCalls = append(f.finalizeCalls, n)
	f.mu.Unlock()
	if f.finalizeFn != nil {
		return f.finalizeFn(n)
	}
	return port.FinalizeDone, nil
}

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

type noopLog struct{}

func (noopLog) Info(string, ...any)  {}
func (noopLog) Warn(string, ...any)  {}
func (noopLog) Error(string, ...any) {}

func sess(t *testing.T, u, d, s, n string) routing.Session {
	t.Helper()
	x, err := routing.NewSession(routing.UserID(u), routing.DeviceID(d), routing.SocketID(s), routing.NodeID(n), 1, time.Unix(0, 0), nil)
	require.NoError(t, err)
	return x
}

// ---------------------------------------------------------------------------
// RegisterConnection
// ---------------------------------------------------------------------------

func TestRegister_Success(t *testing.T) {
	reg := &fakeRegistry{}
	epochs := &fakeEpochs{}
	table := state.NewSessionTable(8)
	uc := NewRegisterConnection(reg, epochs, fakeIdentity{node: "nodeA", shards: 4},
		table, fixedClock{time.Unix(10, 0)}, port.NoopMetrics{}, noopLog{}, time.Minute)

	got, err := uc.Handle(context.Background(), RegisterParams{
		UserID: "u1", DeviceID: "d1", SocketID: "s1", Meta: map[string]string{"k": "v"},
	})
	require.NoError(t, err)

	// The session carries the node's identity + an allocated epoch.
	assert.Equal(t, routing.NodeID("nodeA"), got.NodeID)
	assert.Equal(t, routing.Epoch(1), got.Epoch)
	assert.Equal(t, time.Unix(10, 0), got.ConnectedAt)

	// Local table is authoritative-first: the session is present.
	stored, ok := table.Get("s1")
	require.True(t, ok)
	assert.Equal(t, got, stored)

	// Registry.Register was called exactly once with the TTL + session.
	require.Len(t, reg.registerCalls, 1)
	assert.Equal(t, time.Minute, reg.registerCalls[0].ttl)
	assert.Equal(t, got, reg.registerCalls[0].session)

	// A winning registration never forgets the epoch.
	assert.Empty(t, epochs.forgetCalls)
}

func TestRegister_InvalidSessionShortCircuits(t *testing.T) {
	reg := &fakeRegistry{}
	table := state.NewSessionTable(8)
	uc := NewRegisterConnection(reg, &fakeEpochs{}, fakeIdentity{node: "nodeA"},
		table, fixedClock{time.Unix(0, 0)}, port.NoopMetrics{}, noopLog{}, time.Minute)

	// Empty user id fails domain validation before any registry I/O.
	_, err := uc.Handle(context.Background(), RegisterParams{UserID: "", DeviceID: "d1", SocketID: "s1"})
	require.Error(t, err)
	assert.Equal(t, 0, table.Len())
	assert.Empty(t, reg.registerCalls, "registry must not be touched on invalid input")
}

func TestRegister_SoftFailureKeepsLocalEntry(t *testing.T) {
	boom := errors.New("registry down")
	reg := &fakeRegistry{registerFn: func(routing.Session, time.Duration) (bool, error) {
		return false, boom
	}}
	epochs := &fakeEpochs{}
	table := state.NewSessionTable(8)
	uc := NewRegisterConnection(reg, epochs, fakeIdentity{node: "nodeA"},
		table, fixedClock{time.Unix(0, 0)}, port.NoopMetrics{}, noopLog{}, time.Minute)

	sess, err := uc.Handle(context.Background(), RegisterParams{UserID: "u1", DeviceID: "d1", SocketID: "s1"})
	require.ErrorIs(t, err, boom)

	// Soft failure -> local entry KEPT for re-assert; epoch NOT forgotten.
	_, ok := table.Get("s1")
	assert.True(t, ok)
	assert.Equal(t, routing.SocketID("s1"), sess.SocketID)
	assert.Empty(t, epochs.forgetCalls)
}

func TestRegister_LostCompareBeforeWriteIsStale(t *testing.T) {
	reg := &fakeRegistry{registerFn: func(routing.Session, time.Duration) (bool, error) {
		return false, nil // won=false, no error => a newer epoch owns it
	}}
	epochs := &fakeEpochs{}
	table := state.NewSessionTable(8)
	uc := NewRegisterConnection(reg, epochs, fakeIdentity{node: "nodeA"},
		table, fixedClock{time.Unix(0, 0)}, port.NoopMetrics{}, noopLog{}, time.Minute)

	_, err := uc.Handle(context.Background(), RegisterParams{UserID: "u1", DeviceID: "d1", SocketID: "s1"})
	require.ErrorIs(t, err, ErrStaleRegistration)

	// Stale -> local entry removed + epoch forgotten.
	_, ok := table.Get("s1")
	assert.False(t, ok)
	assert.Equal(t, []routing.SocketID{"s1"}, epochs.forgetCalls)
}

// ---------------------------------------------------------------------------
// DeregisterConnection
// ---------------------------------------------------------------------------

func TestDeregister_Success(t *testing.T) {
	reg := &fakeRegistry{}
	epochs := &fakeEpochs{}
	table := state.NewSessionTable(8)
	s := sess(t, "u1", "d1", "s1", "nodeA")
	table.Put(s)

	uc := NewDeregisterConnection(reg, epochs, table, port.NoopMetrics{}, noopLog{})
	uc.Handle(context.Background(), "s1")

	_, ok := table.Get("s1")
	assert.False(t, ok, "local entry removed")
	assert.Equal(t, []routing.SocketID{"s1"}, epochs.forgetCalls)
	require.Len(t, reg.deregisterCalls, 1)
	assert.Equal(t, s, reg.deregisterCalls[0])
}

func TestDeregister_UnknownSocketIsNoop(t *testing.T) {
	reg := &fakeRegistry{}
	epochs := &fakeEpochs{}
	table := state.NewSessionTable(8)

	uc := NewDeregisterConnection(reg, epochs, table, port.NoopMetrics{}, noopLog{})
	uc.Handle(context.Background(), "never-registered")

	assert.Empty(t, reg.deregisterCalls, "registry untouched for unknown socket")
	assert.Empty(t, epochs.forgetCalls)
}

func TestDeregister_RegistryErrorSwallowed(t *testing.T) {
	reg := &fakeRegistry{deregisterFn: func(routing.Session) (bool, error) {
		return false, errors.New("registry down")
	}}
	epochs := &fakeEpochs{}
	table := state.NewSessionTable(8)
	table.Put(sess(t, "u1", "d1", "s1", "nodeA"))

	uc := NewDeregisterConnection(reg, epochs, table, port.NoopMetrics{}, noopLog{})
	// Must not panic / propagate — errors are logged only.
	assert.NotPanics(t, func() { uc.Handle(context.Background(), "s1") })
	_, ok := table.Get("s1")
	assert.False(t, ok, "local entry still removed despite registry error")
}

// ---------------------------------------------------------------------------
// DeliverMessage (MessageRouter)
// ---------------------------------------------------------------------------

func newDeliver(res port.ResolveResult, resErr error, pub *fakePublisher, miss *fakeMiss) *DeliverMessage {
	return NewDeliverMessage(fakeResolver{res: res, err: resErr}, pub, miss,
		fixedClock{time.Unix(1, 0)}, port.NoopMetrics{}, noopLog{})
}

func TestRoute_InvalidMessageReturnsError(t *testing.T) {
	pub := &fakePublisher{receivers: 1}
	miss := &fakeMiss{}
	uc := newDeliver(port.ResolveResult{}, nil, pub, miss)

	_, err := uc.Route(context.Background(), routing.OutboundMessage{MessageID: "", Recipients: nil})
	require.Error(t, err)
	assert.Empty(t, pub.calls, "no publish for an invalid message")
}

func TestRoute_OnePublishPerDestinationNode(t *testing.T) {
	s1 := sess(t, "U1", "D1", "s1", "A")
	s2 := sess(t, "U2", "D2", "s2", "B")
	res := port.ResolveResult{
		Table: routing.BuildRoutingTable([]routing.Session{s1, s2}, 4),
		Identity: map[routing.SocketID]routing.Recipient{
			"s1": {UserID: "U1", DeviceID: "D1"},
			"s2": {UserID: "U2", DeviceID: "D2"},
		},
	}
	pub := &fakePublisher{receivers: 1}
	miss := &fakeMiss{}
	uc := newDeliver(res, nil, pub, miss)

	out, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Payload: []byte(`{"x":1}`),
		Recipients: []routing.Recipient{{UserID: "U1"}, {UserID: "U2"}},
	})
	require.NoError(t, err)

	assert.Len(t, pub.calls, 2, "exactly one publish per destination node")
	nodes := map[routing.NodeID]bool{}
	for _, c := range pub.calls {
		nodes[c.node] = true
		assert.Len(t, c.env.Targets, 1)
		assert.Equal(t, "m1", c.env.MessageID)
	}
	assert.True(t, nodes["A"] && nodes["B"])
	assert.Equal(t, 2, out.Published)
	assert.Equal(t, 2, out.Targets)
	assert.Empty(t, out.Misses)
}

func TestRoute_CopiesEventNameIntoEveryEnvelope(t *testing.T) {
	s1 := sess(t, "U1", "D1", "s1", "A")
	s2 := sess(t, "U2", "D2", "s2", "B")
	res := port.ResolveResult{
		Table: routing.BuildRoutingTable([]routing.Session{s1, s2}, 4),
		Identity: map[routing.SocketID]routing.Recipient{
			"s1": {UserID: "U1", DeviceID: "D1"},
			"s2": {UserID: "U2", DeviceID: "D2"},
		},
	}
	pub := &fakePublisher{receivers: 1}
	uc := newDeliver(res, nil, pub, &fakeMiss{})

	payload := []byte(`{"event":"DIRECT_MESSAGE_SENT"}`)
	_, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Payload: payload, Event: "DIRECT_MESSAGE_SENT",
		Recipients: []routing.Recipient{{UserID: "U1"}, {UserID: "U2"}},
	})
	require.NoError(t, err)
	require.Len(t, pub.calls, 2)
	for _, c := range pub.calls {
		assert.Equal(t, "DIRECT_MESSAGE_SENT", c.env.Event)
		assert.Equal(t, payload, c.env.Payload, "payload bytes unchanged")
	}
}

func TestRoute_ReportsResolveMissesAndContinues(t *testing.T) {
	s1 := sess(t, "U1", "D1", "s1", "A")
	res := port.ResolveResult{
		Table:    routing.BuildRoutingTable([]routing.Session{s1}, 4),
		Identity: map[routing.SocketID]routing.Recipient{"s1": {UserID: "U1", DeviceID: "D1"}},
		Misses: []routing.DeliveryMiss{
			{MessageID: "m1", UserID: "U3", Reason: routing.MissNoConnection},
		},
	}
	pub := &fakePublisher{receivers: 1}
	miss := &fakeMiss{}
	uc := newDeliver(res, nil, pub, miss)

	out, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Payload: []byte("x"),
		Recipients: []routing.Recipient{{UserID: "U1"}, {UserID: "U3"}},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, miss.count(routing.MissNoConnection))
	assert.Equal(t, 1, out.Published)
	// Resolve miss appears in the outcome too.
	assert.Equal(t, 1, len(out.Misses))
}

func TestRoute_ResolveErrorStillReportsMisses(t *testing.T) {
	res := port.ResolveResult{
		Misses: []routing.DeliveryMiss{
			{MessageID: "m1", UserID: "U9", Reason: routing.MissRegistryUnavailable},
		},
	}
	boom := errors.New("registry unavailable")
	pub := &fakePublisher{receivers: 1}
	miss := &fakeMiss{}
	uc := newDeliver(res, boom, pub, miss)

	out, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Recipients: []routing.Recipient{{UserID: "U9"}},
	})
	require.ErrorIs(t, err, boom)
	assert.Empty(t, pub.calls, "resolve error means nothing is published")
	assert.Equal(t, 1, miss.count(routing.MissRegistryUnavailable))
	assert.Len(t, out.Misses, 1)
}

func TestRoute_PublishZeroReceiversReportsPublishFailed(t *testing.T) {
	s1 := sess(t, "U1", "D1", "s1", "A")
	res := port.ResolveResult{
		Table:    routing.BuildRoutingTable([]routing.Session{s1}, 4),
		Identity: map[routing.SocketID]routing.Recipient{"s1": {UserID: "U1", DeviceID: "D1"}},
	}
	pub := &fakePublisher{receivers: 0} // resubscribe gap / node down
	miss := &fakeMiss{}
	uc := newDeliver(res, nil, pub, miss)

	out, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Recipients: []routing.Recipient{{UserID: "U1"}},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, miss.count(routing.MissPublishFailed))
	assert.Equal(t, 0, out.Published)
	// The reported miss carries the target's identity.
	all := miss.all()
	require.Len(t, all, 1)
	assert.Equal(t, routing.UserID("U1"), all[0].UserID)
	assert.Equal(t, routing.DeviceID("D1"), all[0].DeviceID)
}

func TestRoute_PublishErrorReportsPublishFailed(t *testing.T) {
	s1 := sess(t, "U1", "D1", "s1", "A")
	res := port.ResolveResult{
		Table:    routing.BuildRoutingTable([]routing.Session{s1}, 4),
		Identity: map[routing.SocketID]routing.Recipient{"s1": {UserID: "U1", DeviceID: "D1"}},
	}
	pub := &fakePublisher{receivers: 5, err: errors.New("publish boom")}
	miss := &fakeMiss{}
	uc := newDeliver(res, nil, pub, miss)

	out, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Recipients: []routing.Recipient{{UserID: "U1"}},
	})
	require.NoError(t, err, "publish error is reported as a miss, not returned")
	assert.Equal(t, 1, miss.count(routing.MissPublishFailed))
	assert.Equal(t, 0, out.Published)
}

func TestRoute_PartialBucketFailure(t *testing.T) {
	s1 := sess(t, "U1", "D1", "s1", "A")
	s2 := sess(t, "U2", "D2", "s2", "B")
	res := port.ResolveResult{
		Table: routing.BuildRoutingTable([]routing.Session{s1, s2}, 4),
		Identity: map[routing.SocketID]routing.Recipient{
			"s1": {UserID: "U1", DeviceID: "D1"},
			"s2": {UserID: "U2", DeviceID: "D2"},
		},
	}
	// Node A delivers; node B has zero subscribers.
	pub := &fakePublisher{receiversByNode: map[routing.NodeID]int{"A": 1, "B": 0}}
	miss := &fakeMiss{}
	uc := newDeliver(res, nil, pub, miss)

	out, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Recipients: []routing.Recipient{{UserID: "U1"}, {UserID: "U2"}},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, out.Published, "only node A published")
	assert.Equal(t, 1, miss.count(routing.MissPublishFailed))
}

// ---------------------------------------------------------------------------
// DispatchInbound
// ---------------------------------------------------------------------------

func newDispatch(local *fakeLocalDispatcher, dedup Deduper, miss *fakeMiss) *DispatchInbound {
	return NewDispatchInbound(local, dedup, miss, fixedClock{time.Unix(1, 0)}, port.NoopMetrics{}, noopLog{})
}

func TestDispatch_EmitsToLocalSocket(t *testing.T) {
	local := &fakeLocalDispatcher{present: map[routing.SocketID]bool{"s1": true}}
	miss := &fakeMiss{}
	uc := newDispatch(local, newMemDedup(), miss)

	uc.Handle(context.Background(), port.InboxEnvelope{
		MessageID: "m1",
		Payload:   []byte("x"),
		Targets:   []port.InboxTarget{{SocketID: "s1", UserID: "U1", DeviceID: "D1"}},
	})
	assert.Equal(t, 1, local.emits["s1"])
	assert.Equal(t, 0, miss.count(routing.MissSocketGone))
	// The recipient user id is propagated to the emit context.
	assert.Contains(t, local.seenUserIDs, "U1")
}

func TestDispatch_ForwardsEnvelopeEventToEveryTarget(t *testing.T) {
	local := &fakeLocalDispatcher{present: map[routing.SocketID]bool{"s1": true, "s2": true}}
	uc := newDispatch(local, newMemDedup(), &fakeMiss{})

	uc.Handle(context.Background(), port.InboxEnvelope{
		MessageID: "m1", Payload: []byte("x"), Event: "CHAT_JOIN_ACK",
		Targets: []port.InboxTarget{{SocketID: "s1", UserID: "U1"}, {SocketID: "s2", UserID: "U2"}},
	})
	assert.Equal(t, []string{"CHAT_JOIN_ACK", "CHAT_JOIN_ACK"}, local.seenEvents)
}

func TestDispatch_LegacyEnvelopeForwardsEmptyEvent(t *testing.T) {
	local := &fakeLocalDispatcher{present: map[routing.SocketID]bool{"s1": true}}
	uc := newDispatch(local, newMemDedup(), &fakeMiss{})

	uc.Handle(context.Background(), port.InboxEnvelope{
		MessageID: "m1", Payload: []byte("x"),
		Targets: []port.InboxTarget{{SocketID: "s1", UserID: "U1"}},
	})
	assert.Equal(t, []string{""}, local.seenEvents, "empty name lets the local dispatcher fall back")
}

func TestDispatch_DedupPreventsDoubleEmit(t *testing.T) {
	local := &fakeLocalDispatcher{present: map[routing.SocketID]bool{"s1": true}}
	miss := &fakeMiss{}
	uc := newDispatch(local, newMemDedup(), miss)

	env := port.InboxEnvelope{
		MessageID: "m1", Payload: []byte("x"),
		Targets: []port.InboxTarget{{SocketID: "s1", UserID: "U1", DeviceID: "D1"}},
	}
	uc.Handle(context.Background(), env)
	uc.Handle(context.Background(), env) // duplicate publish

	assert.Equal(t, 1, local.emits["s1"], "each (msg,socket) emitted at most once")
}

func TestDispatch_SocketGoneReportsMiss(t *testing.T) {
	local := &fakeLocalDispatcher{present: map[routing.SocketID]bool{"s1": true}}
	miss := &fakeMiss{}
	uc := newDispatch(local, newMemDedup(), miss)

	uc.Handle(context.Background(), port.InboxEnvelope{
		MessageID: "m1", Payload: []byte("x"),
		Targets: []port.InboxTarget{
			{SocketID: "s1", UserID: "U1", DeviceID: "D1"}, // present
			{SocketID: "s2", UserID: "U2", DeviceID: "D2"}, // gone
		},
	})
	assert.Equal(t, 1, local.emits["s1"])
	assert.Equal(t, 1, miss.count(routing.MissSocketGone))
	all := miss.all()
	require.Len(t, all, 1)
	assert.Equal(t, routing.UserID("U2"), all[0].UserID)
	assert.Equal(t, "m1", all[0].MessageID)
}

func TestDispatch_EmitErrorStillReportsGoneWhenNotFound(t *testing.T) {
	// EmitLocal returns (false, err): treated as not found -> SocketGone miss.
	local := &fakeLocalDispatcher{present: map[routing.SocketID]bool{}, err: errors.New("emit boom")}
	miss := &fakeMiss{}
	uc := newDispatch(local, newMemDedup(), miss)

	uc.Handle(context.Background(), port.InboxEnvelope{
		MessageID: "m1", Payload: []byte("x"),
		Targets: []port.InboxTarget{{SocketID: "s1", UserID: "U1", DeviceID: "D1"}},
	})
	assert.Equal(t, 1, miss.count(routing.MissSocketGone))
}

// ---------------------------------------------------------------------------
// ReapDeadNodes
// ---------------------------------------------------------------------------

func newReap(leases *fakeLeases, reg *fakeRegistry) *ReapDeadNodes {
	return NewReapDeadNodes(leases, reg, port.NoopMetrics{}, noopLog{}, 30*time.Second, 10*time.Second)
}

func TestReap_NoCandidatesIsNoop(t *testing.T) {
	leases := &fakeLeases{candidatesFn: func() ([]routing.NodeID, error) { return nil, nil }}
	reg := &fakeRegistry{}
	n, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	assert.Empty(t, leases.acquireCalls)
}

func TestReap_CandidateError(t *testing.T) {
	boom := errors.New("scan failed")
	leases := &fakeLeases{candidatesFn: func() ([]routing.NodeID, error) { return nil, boom }}
	n, err := newReap(leases, &fakeRegistry{}).Run(context.Background())
	require.ErrorIs(t, err, boom)
	assert.Equal(t, 0, n)
}

func TestReap_ReapsSessionsOfDeadNode(t *testing.T) {
	deadSessions := []routing.Session{
		sess(t, "u1", "d1", "s1", "deadNode"),
		sess(t, "u2", "d2", "s2", "deadNode"),
	}
	leases := &fakeLeases{
		candidatesFn: func() ([]routing.NodeID, error) { return []routing.NodeID{"deadNode"}, nil },
		acquireFn:    func(routing.NodeID) (bool, error) { return true, nil },
		aliveFn:      func(routing.NodeID) (bool, error) { return false, nil },
	}
	reg := &fakeRegistry{
		sessionsOfNodeFn: func(routing.NodeID) ([]routing.Session, error) { return deadSessions, nil },
		reapFn:           func(routing.Session, routing.Epoch) (bool, error) { return true, nil },
	}
	n, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Len(t, reg.reapCalls, 2)
	// memberEpoch is the session's snapshot epoch.
	for _, c := range reg.reapCalls {
		assert.Equal(t, c.session.Epoch, c.memberEpoch)
	}
	assert.Equal(t, []routing.NodeID{"deadNode"}, leases.finalizeCalls)
}

func TestReap_LockNotAcquiredSkipsNode(t *testing.T) {
	leases := &fakeLeases{
		candidatesFn: func() ([]routing.NodeID, error) { return []routing.NodeID{"deadNode"}, nil },
		acquireFn:    func(routing.NodeID) (bool, error) { return false, nil }, // another node reaping
	}
	reg := &fakeRegistry{}
	n, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	assert.Empty(t, reg.sessionsOfNode, "no listing when the lock is lost")
	assert.Empty(t, leases.finalizeCalls)
}

func TestReap_NodeRevivedAfterLockSkips(t *testing.T) {
	leases := &fakeLeases{
		candidatesFn: func() ([]routing.NodeID, error) { return []routing.NodeID{"deadNode"}, nil },
		acquireFn:    func(routing.NodeID) (bool, error) { return true, nil },
		aliveFn:      func(routing.NodeID) (bool, error) { return true, nil }, // came back alive
	}
	reg := &fakeRegistry{}
	n, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	assert.Empty(t, reg.sessionsOfNode, "revived node is not reaped")
}

func TestReap_SessionsListErrorSkipsNodeButContinues(t *testing.T) {
	leases := &fakeLeases{
		candidatesFn: func() ([]routing.NodeID, error) { return []routing.NodeID{"n1", "n2"}, nil },
		acquireFn:    func(routing.NodeID) (bool, error) { return true, nil },
		aliveFn:      func(routing.NodeID) (bool, error) { return false, nil },
	}
	reg := &fakeRegistry{
		sessionsOfNodeFn: func(n routing.NodeID) ([]routing.Session, error) {
			if n == "n1" {
				return nil, errors.New("list failed")
			}
			return []routing.Session{sess(t, "u", "d", "s", "n2")}, nil
		},
		reapFn: func(routing.Session, routing.Epoch) (bool, error) { return true, nil },
	}
	n, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n, "n1 skipped on list error; n2 still reaped")
	// n1 had no successful listing -> no finalize; n2 finalized.
	assert.Equal(t, []routing.NodeID{"n2"}, leases.finalizeCalls)
}

func TestReap_ReapFencedOutSessionNotCounted(t *testing.T) {
	leases := &fakeLeases{
		candidatesFn: func() ([]routing.NodeID, error) { return []routing.NodeID{"deadNode"}, nil },
		acquireFn:    func(routing.NodeID) (bool, error) { return true, nil },
		aliveFn:      func(routing.NodeID) (bool, error) { return false, nil },
	}
	reg := &fakeRegistry{
		sessionsOfNodeFn: func(routing.NodeID) ([]routing.Session, error) {
			return []routing.Session{
				sess(t, "u1", "d1", "s1", "deadNode"),
				sess(t, "u2", "d2", "s2", "deadNode"),
			}, nil
		},
		reapFn: func(s routing.Session, _ routing.Epoch) (bool, error) {
			// s2 lost the fence (a newer live epoch re-asserted).
			return s.SocketID == "s1", nil
		},
	}
	n, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n, "only the truly-reaped session is counted")
}

func deadNodeLeases() *fakeLeases {
	return &fakeLeases{
		candidatesFn: func() ([]routing.NodeID, error) { return []routing.NodeID{"deadNode"}, nil },
		aliveFn:      func(routing.NodeID) (bool, error) { return false, nil },
	}
}

func deadSessions(t *testing.T, n int) func(routing.NodeID) ([]routing.Session, error) {
	out := make([]routing.Session, n)
	for i := range out {
		id := string(rune('a' + i))
		out[i] = sess(t, "u"+id, "d", "s"+id, "deadNode")
	}
	return func(routing.NodeID) ([]routing.Session, error) { return out, nil }
}

func TestReap_FailedSessionPreventsFinalizeAndReleasesLock(t *testing.T) {
	leases := deadNodeLeases()
	reg := &fakeRegistry{
		sessionsOfNodeFn: deadSessions(t, 3),
		reapFn: func(s routing.Session, _ routing.Epoch) (bool, error) {
			if s.SocketID == "sb" {
				return false, errors.New("i/o timeout")
			}
			return true, nil
		},
	}
	n, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Empty(t, leases.finalizeCalls, "never finalize after a failed reap")
	assert.Equal(t, []string{"tok-deadNode"}, leases.releaseCalls, "own lock released so a later scan retries")
}

func TestReap_RenewsLockBetweenBatches(t *testing.T) {
	leases := deadNodeLeases()
	reg := &fakeRegistry{sessionsOfNodeFn: deadSessions(t, 5)}
	uc := newReap(leases, reg)
	uc.batch = 2

	n, err := uc.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, []int{2, 2, 1}, reg.reapBatches)
	assert.Equal(t, []string{"tok-deadNode", "tok-deadNode"}, leases.renewLockCalls)
	assert.Equal(t, []routing.NodeID{"deadNode"}, leases.finalizeCalls)
	assert.Empty(t, leases.releaseCalls, "finalize removed the lock")
}

func TestReap_LostLockStopsWithoutFinalizeOrRelease(t *testing.T) {
	leases := deadNodeLeases()
	leases.renewLockFn = func(routing.NodeID, string) (bool, error) { return false, nil } // another reaper took over
	reg := &fakeRegistry{sessionsOfNodeFn: deadSessions(t, 5)}
	uc := newReap(leases, reg)
	uc.batch = 2

	n, err := uc.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Equal(t, []int{2}, reg.reapBatches, "no batch after ownership is lost")
	assert.Empty(t, leases.finalizeCalls)
	assert.Empty(t, leases.releaseCalls, "never touch a lock we no longer own")
}

func TestReap_LockRenewErrorStopsAndReleases(t *testing.T) {
	leases := deadNodeLeases()
	leases.renewLockFn = func(routing.NodeID, string) (bool, error) { return false, errors.New("timeout") }
	reg := &fakeRegistry{sessionsOfNodeFn: deadSessions(t, 3)}
	uc := newReap(leases, reg)
	uc.batch = 2

	_, err := uc.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []int{2}, reg.reapBatches)
	assert.Empty(t, leases.finalizeCalls)
	assert.Equal(t, []string{"tok-deadNode"}, leases.releaseCalls, "compare-and-delete is safe when ownership is unknown")
}

func TestReap_LeaseAliveOutcomeStopsNode(t *testing.T) {
	leases := deadNodeLeases()
	reg := &fakeRegistry{
		sessionsOfNodeFn: deadSessions(t, 4),
		reapBatchFn: func(_ context.Context, ss []routing.Session) []port.ReapResult {
			out := make([]port.ReapResult, len(ss))
			for i := range out {
				out[i] = port.ReapResult{Outcome: port.ReapLeaseAlive}
			}
			return out
		},
	}
	uc := newReap(leases, reg)
	uc.batch = 2

	n, err := uc.Run(context.Background())
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, []int{2}, reg.reapBatches)
	assert.Empty(t, leases.finalizeCalls)
	assert.Equal(t, []string{"tok-deadNode"}, leases.releaseCalls)
}

func TestReap_FinalizeOutcomes(t *testing.T) {
	for _, tc := range []struct {
		outcome port.FinalizeOutcome
		release bool
	}{
		{port.FinalizeDone, false},
		{port.FinalizeNodeNotEmpty, true},
		{port.FinalizeLeaseAlive, true},
		{port.FinalizeLockLost, false},
	} {
		leases := deadNodeLeases()
		leases.finalizeFn = func(routing.NodeID) (port.FinalizeOutcome, error) { return tc.outcome, nil }
		reg := &fakeRegistry{sessionsOfNodeFn: deadSessions(t, 1)}
		_, err := newReap(leases, reg).Run(context.Background())
		require.NoError(t, err)
		assert.Len(t, leases.finalizeCalls, 1)
		assert.Equal(t, tc.release, len(leases.releaseCalls) == 1, "outcome %d", tc.outcome)
	}
}

func TestReap_CancelledRunReleasesLockAndSkipsFinalize(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	leases := deadNodeLeases()
	reg := &fakeRegistry{
		sessionsOfNodeFn: deadSessions(t, 4),
		reapBatchFn: func(ctx context.Context, ss []routing.Session) []port.ReapResult {
			cancel() // shutdown arrives mid-batch
			out := make([]port.ReapResult, len(ss))
			for i := range out {
				out[i] = port.ReapResult{Err: ctx.Err()}
			}
			return out
		},
	}
	uc := newReap(leases, reg)
	uc.batch = 2

	_, err := uc.Run(ctx)
	require.NoError(t, err)
	assert.Equal(t, []int{2}, reg.reapBatches)
	assert.Empty(t, leases.finalizeCalls)
	assert.Equal(t, []string{"tok-deadNode"}, leases.releaseCalls, "lock released despite cancellation")
}

func TestReap_RunDeadlineShorterThanLockTTL(t *testing.T) {
	leases := deadNodeLeases()
	var remaining time.Duration
	reg := &fakeRegistry{
		sessionsOfNodeFn: deadSessions(t, 1),
		reapBatchFn: func(ctx context.Context, ss []routing.Session) []port.ReapResult {
			dl, ok := ctx.Deadline()
			require.True(t, ok)
			remaining = time.Until(dl)
			return []port.ReapResult{{Outcome: port.ReapRemoved}}
		},
	}
	_, err := newReap(leases, reg).Run(context.Background())
	require.NoError(t, err)
	assert.Positive(t, remaining)
	assert.LessOrEqual(t, remaining, 10*time.Second*3/4, "lock TTL is 10s in newReap")
}
