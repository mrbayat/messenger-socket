package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"socket-gateway-service/internal/domain/routing"
)

// --- mocks ---

type recordedRoute struct {
	msg routing.OutboundMessage
}

type fakeRouter struct {
	mu      sync.Mutex
	calls   []recordedRoute
	outcome routing.DeliveryOutcome
	err     error
}

func (f *fakeRouter) Route(_ context.Context, m routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedRoute{msg: m})
	f.mu.Unlock()
	return f.outcome, f.err
}

type recordedLocal struct {
	socketID routing.SocketID
	payload  []byte
}

type fakeLocal struct {
	mu     sync.Mutex
	calls  []recordedLocal
	found  bool
	err    error
}

func (f *fakeLocal) EmitLocal(_ context.Context, socketID routing.SocketID, payload []byte) (bool, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedLocal{socketID: socketID, payload: append([]byte(nil), payload...)})
	f.mu.Unlock()
	return f.found, f.err
}

type seqIDs struct {
	n int
}

func (s *seqIDs) NewMessageID() string {
	s.n++
	return "msg-" + itoa(s.n)
}
func (s *seqIDs) NewTraceID() string {
	return "trace-" + itoa(s.n)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

func newFacade(r *fakeRouter, l *fakeLocal) *Facade {
	return New(r, l, &seqIDs{}, fixedClock{t: time.Unix(100, 0)})
}

// --- tests ---

func TestEmitLocal_MarshalsAndDelegates(t *testing.T) {
	local := &fakeLocal{found: true}
	f := newFacade(&fakeRouter{}, local)

	payload := map[string]any{"event": "ACK", "ok": true}
	if err := f.EmitLocal(context.Background(), "sock-1", payload); err != nil {
		t.Fatal(err)
	}
	if len(local.calls) != 1 {
		t.Fatalf("expected 1 local emit, got %d", len(local.calls))
	}
	if local.calls[0].socketID != "sock-1" {
		t.Fatalf("socketID=%s, want sock-1", local.calls[0].socketID)
	}
	var got map[string]any
	if err := json.Unmarshal(local.calls[0].payload, &got); err != nil {
		t.Fatal(err)
	}
	if got["event"] != "ACK" {
		t.Fatalf("payload=%v", got)
	}
}

func TestEmitLocal_PassesThroughBytes(t *testing.T) {
	local := &fakeLocal{found: true}
	f := newFacade(&fakeRouter{}, local)
	raw := []byte(`{"already":"json"}`)
	if err := f.EmitLocal(context.Background(), "s", raw); err != nil {
		t.Fatal(err)
	}
	if string(local.calls[0].payload) != string(raw) {
		t.Fatalf("want zero-copy bytes, got %s", local.calls[0].payload)
	}
}

func TestEmitLocal_NotFoundIsNoop(t *testing.T) {
	local := &fakeLocal{found: false}
	f := newFacade(&fakeRouter{}, local)
	if err := f.EmitLocal(context.Background(), "gone", map[string]string{"a": "b"}); err != nil {
		t.Fatalf("expected nil on !found, got %v", err)
	}
}

func TestEmitLocal_EmptySocketID(t *testing.T) {
	f := newFacade(&fakeRouter{}, &fakeLocal{})
	if err := f.EmitLocal(context.Background(), "", "x"); err == nil {
		t.Fatal("expected error for empty socket id")
	}
}

func TestEmitLocal_PropagatesEmitError(t *testing.T) {
	local := &fakeLocal{found: true, err: errors.New("boom")}
	f := newFacade(&fakeRouter{}, local)
	if err := f.EmitLocal(context.Background(), "s", map[string]int{"n": 1}); err == nil {
		t.Fatal("expected error")
	}
}

func TestRouteToUser_BuildsRecipientAndMessageID(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})
	if err := f.RouteToUser(context.Background(), "U1", map[string]string{"k": "v"}); err != nil {
		t.Fatal(err)
	}
	if len(router.calls) != 1 {
		t.Fatalf("expected 1 route, got %d", len(router.calls))
	}
	m := router.calls[0].msg
	if m.MessageID != "msg-1" {
		t.Fatalf("MessageID=%s, want msg-1", m.MessageID)
	}
	if m.TraceID != "trace-1" {
		t.Fatalf("TraceID=%s, want trace-1", m.TraceID)
	}
	if !m.CreatedAt.Equal(time.Unix(100, 0)) {
		t.Fatalf("CreatedAt=%v", m.CreatedAt)
	}
	if len(m.Recipients) != 1 || m.Recipients[0].UserID != "U1" || m.Recipients[0].DeviceID != "" {
		t.Fatalf("recipients=%v", m.Recipients)
	}
	var got map[string]string
	if err := json.Unmarshal(m.Payload, &got); err != nil || got["k"] != "v" {
		t.Fatalf("payload=%s err=%v", m.Payload, err)
	}
}

func TestRouteToUsers_EmptyIsNoop(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})
	if err := f.RouteToUsers(context.Background(), nil, "x"); err != nil {
		t.Fatal(err)
	}
	if len(router.calls) != 0 {
		t.Fatalf("expected no route on empty userIDs, got %d", len(router.calls))
	}
}

func TestRouteToUsers_OneRecipientPerUser(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})
	if err := f.RouteToUsers(context.Background(), []string{"U1", "U2"}, []byte(`{"e":1}`)); err != nil {
		t.Fatal(err)
	}
	m := router.calls[0].msg
	if len(m.Recipients) != 2 {
		t.Fatalf("recipients=%v", m.Recipients)
	}
	if m.Recipients[0].UserID != "U1" || m.Recipients[1].UserID != "U2" {
		t.Fatalf("recipients=%v", m.Recipients)
	}
	if string(m.Payload) != `{"e":1}` {
		t.Fatalf("payload=%s", m.Payload)
	}
}

func TestRouteToDevice_RequiresUserAndDevice(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})
	if err := f.RouteToDevice(context.Background(), "", "D1", "x"); err == nil {
		t.Fatal("expected empty user error")
	}
	if err := f.RouteToDevice(context.Background(), "U1", "", "x"); err == nil {
		t.Fatal("expected empty device error")
	}
	if err := f.RouteToDevice(context.Background(), "U1", "D1", map[string]int{"n": 2}); err != nil {
		t.Fatal(err)
	}
	r := router.calls[0].msg.Recipients[0]
	if r.UserID != "U1" || r.DeviceID != "D1" {
		t.Fatalf("recipient=%v", r)
	}
}

func TestRoute_Passthrough(t *testing.T) {
	want := routing.DeliveryOutcome{Published: 3, Targets: 3}
	router := &fakeRouter{outcome: want}
	f := newFacade(router, &fakeLocal{})
	msg := routing.OutboundMessage{
		MessageID:  "caller-id",
		Payload:    []byte("raw"),
		Recipients: []routing.Recipient{{UserID: "U"}},
	}
	out, err := f.Route(context.Background(), msg)
	if err != nil {
		t.Fatal(err)
	}
	if out.Published != 3 {
		t.Fatalf("outcome=%+v", out)
	}
	if router.calls[0].msg.MessageID != "caller-id" {
		t.Fatalf("MessageID mutated: %s", router.calls[0].msg.MessageID)
	}
}

func TestRouteToUser_PropagatesRouterError(t *testing.T) {
	router := &fakeRouter{err: errors.New("registry down")}
	f := newFacade(router, &fakeLocal{})
	if err := f.RouteToUser(context.Background(), "U1", map[string]string{"a": "b"}); err == nil {
		t.Fatal("expected router error")
	}
}
