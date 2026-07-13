package usecase

import (
	"context"
	"sync"
	"testing"
	"time"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// --- fakes ---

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

type fakePublisher struct {
	mu        sync.Mutex
	calls     []recordedPublish
	receivers int
	err       error
}

func (f *fakePublisher) PublishToNode(_ context.Context, node routing.NodeID, shard int, env port.InboxEnvelope) (int, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedPublish{node, shard, env})
	f.mu.Unlock()
	return f.receivers, f.err
}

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

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

type noopLog struct{}

func (noopLog) Info(string, ...any)  {}
func (noopLog) Warn(string, ...any)  {}
func (noopLog) Error(string, ...any) {}

func sess(t *testing.T, u, d, s, n string) routing.Session {
	t.Helper()
	x, err := routing.NewSession(routing.UserID(u), routing.DeviceID(d), routing.SocketID(s), routing.NodeID(n), 1, time.Unix(0, 0), nil)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

// --- router tests ---

func TestRoute_DirectedOnePublishPerDestinationNode(t *testing.T) {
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
	uc := NewDeliverMessage(fakeResolver{res: res}, pub, miss, fixedClock{time.Unix(1, 0)}, port.NoopMetrics{}, noopLog{})

	out, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Payload: []byte(`{"x":1}`),
		Recipients: []routing.Recipient{{UserID: "U1"}, {UserID: "U2"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Two destination nodes -> exactly two publishes (no broadcast, O(dest nodes)).
	if len(pub.calls) != 2 {
		t.Fatalf("expected 2 publishes (one per node), got %d", len(pub.calls))
	}
	nodes := map[routing.NodeID]bool{}
	for _, c := range pub.calls {
		nodes[c.node] = true
		if len(c.env.Targets) != 1 {
			t.Fatalf("expected 1 target per node bucket, got %d", len(c.env.Targets))
		}
	}
	if !nodes["A"] || !nodes["B"] {
		t.Fatalf("expected publishes to A and B, got %v", nodes)
	}
	if out.Published != 2 || out.Targets != 2 {
		t.Fatalf("outcome published=%d targets=%d, want 2/2", out.Published, out.Targets)
	}
}

func TestRoute_ReportsNoConnectionAndPublishFailedMisses(t *testing.T) {
	s1 := sess(t, "U1", "D1", "s1", "A")
	res := port.ResolveResult{
		Table:    routing.BuildRoutingTable([]routing.Session{s1}, 4),
		Identity: map[routing.SocketID]routing.Recipient{"s1": {UserID: "U1", DeviceID: "D1"}},
		Misses: []routing.DeliveryMiss{
			{MessageID: "m1", UserID: "U3", Reason: routing.MissNoConnection},
		},
	}
	pub := &fakePublisher{receivers: 0} // simulate resubscribe gap / node down
	miss := &fakeMiss{}
	uc := NewDeliverMessage(fakeResolver{res: res}, pub, miss, fixedClock{time.Unix(1, 0)}, port.NoopMetrics{}, noopLog{})

	_, err := uc.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m1", Payload: []byte("x"),
		Recipients: []routing.Recipient{{UserID: "U1"}, {UserID: "U3"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if miss.count(routing.MissNoConnection) != 1 {
		t.Fatalf("expected 1 NoConnection miss, got %d", miss.count(routing.MissNoConnection))
	}
	if miss.count(routing.MissPublishFailed) != 1 {
		t.Fatalf("expected 1 PublishFailed miss (0 receivers), got %d", miss.count(routing.MissPublishFailed))
	}
}

// --- dispatch tests ---

type fakeLocal struct {
	mu      sync.Mutex
	present map[routing.SocketID]bool
	emits   map[routing.SocketID]int
}

func (f *fakeLocal) EmitLocal(_ context.Context, id routing.SocketID, _ []byte) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.present[id] {
		return false, nil
	}
	f.emits[id]++
	return true, nil
}

type memDedup struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (d *memDedup) Seen(k string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.seen[k] {
		return true
	}
	d.seen[k] = true
	return false
}

func TestDispatch_DedupAndSocketGone(t *testing.T) {
	local := &fakeLocal{present: map[routing.SocketID]bool{"s1": true}, emits: map[routing.SocketID]int{}}
	dedup := &memDedup{seen: map[string]bool{}}
	miss := &fakeMiss{}
	uc := NewDispatchInbound(local, dedup, miss, fixedClock{time.Unix(1, 0)}, port.NoopMetrics{}, noopLog{})

	env := port.InboxEnvelope{
		MessageID: "m1",
		Payload:   []byte("x"),
		Targets: []port.InboxTarget{
			{SocketID: "s1", UserID: "U1", DeviceID: "D1"}, // present
			{SocketID: "s2", UserID: "U2", DeviceID: "D2"}, // gone
		},
	}
	uc.Handle(context.Background(), env)
	uc.Handle(context.Background(), env) // duplicate publish

	if local.emits["s1"] != 1 {
		t.Fatalf("expected s1 emitted exactly once (dedup), got %d", local.emits["s1"])
	}
	if miss.count(routing.MissSocketGone) != 1 {
		t.Fatalf("expected 1 SocketGone miss for s2, got %d", miss.count(routing.MissSocketGone))
	}
}
