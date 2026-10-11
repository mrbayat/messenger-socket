package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	appresponse "socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

// ---------------------------------------------------------------------------
// Hand-written fakes.
// ---------------------------------------------------------------------------

type fakeRouter struct {
	mu      sync.Mutex
	calls   []routing.OutboundMessage
	outcome routing.DeliveryOutcome
	err     error
}

func (f *fakeRouter) Route(_ context.Context, m routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	f.mu.Lock()
	f.calls = append(f.calls, m)
	f.mu.Unlock()
	return f.outcome, f.err
}

type recordedLocal struct {
	socketID  routing.SocketID
	eventName string
	payload   []byte
}

type fakeLocal struct {
	mu    sync.Mutex
	calls []recordedLocal
	found bool
	err   error
}

func (f *fakeLocal) EmitLocal(_ context.Context, socketID routing.SocketID, eventName string, payload []byte) (bool, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedLocal{socketID, eventName, append([]byte(nil), payload...)})
	f.mu.Unlock()
	return f.found, f.err
}

// seqIDs issues deterministic, monotonically-increasing ids.
type seqIDs struct {
	mu sync.Mutex
	n  int
}

func (s *seqIDs) NewMessageID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n++
	return "msg-" + strconv.Itoa(s.n)
}
func (s *seqIDs) NewTraceID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return "trace-" + strconv.Itoa(s.n)
}

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

func newFacade(r *fakeRouter, l *fakeLocal) *Facade {
	return New(r, l, &seqIDs{}, fixedClock{t: time.Unix(100, 0)})
}

// ---------------------------------------------------------------------------
// EmitLocal
// ---------------------------------------------------------------------------

func TestEmitLocal_MarshalsAndDelegates(t *testing.T) {
	local := &fakeLocal{found: true}
	f := newFacade(&fakeRouter{}, local)

	err := f.EmitLocal(context.Background(), "sock-1", map[string]any{"event": "ACK", "ok": true})
	require.NoError(t, err)

	require.Len(t, local.calls, 1)
	assert.Equal(t, routing.SocketID("sock-1"), local.calls[0].socketID)

	var got map[string]any
	require.NoError(t, json.Unmarshal(local.calls[0].payload, &got))
	assert.Equal(t, "ACK", got["event"])
	assert.Equal(t, true, got["ok"])
}

func TestEmitLocal_PassesThroughBytesZeroCopy(t *testing.T) {
	local := &fakeLocal{found: true}
	f := newFacade(&fakeRouter{}, local)
	raw := []byte(`{"already":"json"}`)

	require.NoError(t, f.EmitLocal(context.Background(), "s", raw))
	assert.Equal(t, string(raw), string(local.calls[0].payload))
}

func TestEmitLocal_PassesThroughRawMessage(t *testing.T) {
	local := &fakeLocal{found: true}
	f := newFacade(&fakeRouter{}, local)
	raw := json.RawMessage(`{"raw":1}`)

	require.NoError(t, f.EmitLocal(context.Background(), "s", raw))
	assert.Equal(t, `{"raw":1}`, string(local.calls[0].payload))
}

func TestEmitLocal_NotFoundIsNoop(t *testing.T) {
	local := &fakeLocal{found: false}
	f := newFacade(&fakeRouter{}, local)
	// !found is a best-effort drop (ack to a gone socket): no error.
	assert.NoError(t, f.EmitLocal(context.Background(), "gone", map[string]string{"a": "b"}))
}

func TestEmitLocal_EmptySocketID(t *testing.T) {
	local := &fakeLocal{}
	f := newFacade(&fakeRouter{}, local)
	assert.Error(t, f.EmitLocal(context.Background(), "", "x"))
	assert.Empty(t, local.calls, "no emit attempted for empty socket id")
}

func TestEmitLocal_NilPayloadErrors(t *testing.T) {
	f := newFacade(&fakeRouter{}, &fakeLocal{found: true})
	assert.Error(t, f.EmitLocal(context.Background(), "s", nil))
}

func TestEmitLocal_PropagatesEmitError(t *testing.T) {
	local := &fakeLocal{found: true, err: errors.New("boom")}
	f := newFacade(&fakeRouter{}, local)
	assert.Error(t, f.EmitLocal(context.Background(), "s", map[string]int{"n": 1}))
}

func TestEmitLocal_UnmarshalablestPayloadErrors(t *testing.T) {
	f := newFacade(&fakeRouter{}, &fakeLocal{found: true})
	// channels are not JSON-marshalable.
	assert.Error(t, f.EmitLocal(context.Background(), "s", make(chan int)))
}

// ---------------------------------------------------------------------------
// RouteToUser / RouteToUsers / RouteToDevice
// ---------------------------------------------------------------------------

func TestRouteToUser_BuildsRecipientMessageTraceAndClock(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})

	require.NoError(t, f.RouteToUser(context.Background(), "U1", map[string]string{"k": "v"}))

	require.Len(t, router.calls, 1)
	m := router.calls[0]
	assert.Equal(t, "msg-1", m.MessageID)
	assert.Equal(t, "trace-1", m.TraceID)
	assert.Equal(t, time.Unix(100, 0), m.CreatedAt)
	require.Len(t, m.Recipients, 1)
	assert.Equal(t, routing.UserID("U1"), m.Recipients[0].UserID)
	assert.Equal(t, routing.DeviceID(""), m.Recipients[0].DeviceID)

	var got map[string]string
	require.NoError(t, json.Unmarshal(m.Payload, &got))
	assert.Equal(t, "v", got["k"])
}

func TestRouteToUser_EmptyUserErrors(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})
	assert.Error(t, f.RouteToUser(context.Background(), "", "x"))
	assert.Empty(t, router.calls)
}

func TestRouteToUser_PropagatesRouterError(t *testing.T) {
	router := &fakeRouter{err: errors.New("registry down")}
	f := newFacade(router, &fakeLocal{})
	assert.Error(t, f.RouteToUser(context.Background(), "U1", map[string]string{"a": "b"}))
}

func TestRouteToUsers_EmptyIsNoop(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})
	require.NoError(t, f.RouteToUsers(context.Background(), nil, "x"))
	assert.Empty(t, router.calls)
}

func TestRouteToUsers_OneRecipientPerUser(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})

	require.NoError(t, f.RouteToUsers(context.Background(), []string{"U1", "U2"}, []byte(`{"e":1}`)))
	require.Len(t, router.calls, 1)
	m := router.calls[0]
	require.Len(t, m.Recipients, 2)
	assert.Equal(t, routing.UserID("U1"), m.Recipients[0].UserID)
	assert.Equal(t, routing.UserID("U2"), m.Recipients[1].UserID)
	assert.Equal(t, `{"e":1}`, string(m.Payload))
}

func TestRouteToUsers_EmptyUserInListErrors(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})
	assert.Error(t, f.RouteToUsers(context.Background(), []string{"U1", ""}, "x"))
	assert.Empty(t, router.calls, "reject the whole batch before routing")
}

func TestRouteToDevice_RequiresUserAndDevice(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})

	assert.Error(t, f.RouteToDevice(context.Background(), "", "D1", "x"))
	assert.Error(t, f.RouteToDevice(context.Background(), "U1", "", "x"))
	assert.Empty(t, router.calls)

	require.NoError(t, f.RouteToDevice(context.Background(), "U1", "D1", map[string]int{"n": 2}))
	require.Len(t, router.calls, 1)
	r := router.calls[0].Recipients[0]
	assert.Equal(t, routing.UserID("U1"), r.UserID)
	assert.Equal(t, routing.DeviceID("D1"), r.DeviceID)
}

func TestRouteToDevice_PropagatesRouterError(t *testing.T) {
	router := &fakeRouter{err: errors.New("boom")}
	f := newFacade(router, &fakeLocal{})
	assert.Error(t, f.RouteToDevice(context.Background(), "U1", "D1", map[string]int{"n": 1}))
}

// ---------------------------------------------------------------------------
// Route passthrough
// ---------------------------------------------------------------------------

func TestRoute_PassthroughDoesNotMutate(t *testing.T) {
	want := routing.DeliveryOutcome{Published: 3, Targets: 3}
	router := &fakeRouter{outcome: want}
	f := newFacade(router, &fakeLocal{})

	msg := routing.OutboundMessage{
		MessageID:  "caller-id",
		Payload:    []byte(`"raw"`),
		Recipients: []routing.Recipient{{UserID: "U"}},
	}
	out, err := f.Route(context.Background(), msg)
	require.NoError(t, err)
	assert.Equal(t, want, out)
	require.Len(t, router.calls, 1)
	assert.Equal(t, "caller-id", router.calls[0].MessageID, "caller MessageID must be preserved")
}

func TestRoute_MessageIDsAreUniquePerCall(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})

	require.NoError(t, f.RouteToUser(context.Background(), "U1", "a"))
	require.NoError(t, f.RouteToUser(context.Background(), "U2", "b"))
	require.Len(t, router.calls, 2)
	assert.NotEqual(t, router.calls[0].MessageID, router.calls[1].MessageID)
}

// ---------------------------------------------------------------------------
// Event name propagation
// ---------------------------------------------------------------------------

type ackEnvelope struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

type namedEnvelope struct {
	Event string `json:"event"`
	Note  string `json:"note"`
}

func (n namedEnvelope) EventName() string { return n.Event }

func TestMarshalPayload_EventName(t *testing.T) {
	typed := appresponse.Success("CHAT_JOIN_ACK", map[string]int{"n": 1})
	typedJSON, err := json.Marshal(typed)
	require.NoError(t, err)

	cases := []struct {
		name      string
		payload   any
		wantBytes string
		wantEvent string
	}{
		{"typed ResponsePayload", typed, string(typedJSON), "CHAT_JOIN_ACK"},
		{"typed pointer", &typed, string(typedJSON), "CHAT_JOIN_ACK"},
		{"typed empty event falls back to channel", response.ResponsePayload[struct{}]{Status: response.StatusSuccess},
			`{"event":"","status":"success","data":{}}`, event.MessageChannel},
		{"nil typed pointer", (*response.ResponsePayload[int])(nil), `null`, event.MessageChannel},
		{"custom EventName struct", namedEnvelope{Event: "CUSTOM", Note: "x"}, `{"event":"CUSTOM","note":"x"}`, "CUSTOM"},
		{"bytes", []byte(`{"event":"RAW_BYTES","x":1}`), `{"event":"RAW_BYTES","x":1}`, "RAW_BYTES"},
		{"raw message", json.RawMessage(`{"event":"RAW_MSG"}`), `{"event":"RAW_MSG"}`, "RAW_MSG"},
		{"custom struct without EventName", ackEnvelope{Event: "SEEN_ACK", Data: 1}, `{"event":"SEEN_ACK","data":1}`, "SEEN_ACK"},
		{"array bytes", []byte(`[1,{"event":"X"}]`), `[1,{"event":"X"}]`, event.MessageChannel},
		{"string bytes", []byte(`"سلام"`), `"سلام"`, event.MessageChannel},
		{"number bytes", json.RawMessage(`-1.5e3`), `-1.5e3`, event.MessageChannel},
		{"bool bytes", []byte(`true`), `true`, event.MessageChannel},
		{"null bytes", json.RawMessage(`null`), `null`, event.MessageChannel},
		{"missing event", map[string]int{"n": 1}, `{"n":1}`, event.MessageChannel},
		{"empty event", []byte(`{"event":""}`), `{"event":""}`, event.MessageChannel},
		{"non-object", "plain", `"plain"`, event.MessageChannel},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, name, err := marshalPayload(tc.payload)
			require.NoError(t, err)
			assert.Equal(t, tc.wantBytes, string(raw))
			assert.Equal(t, tc.wantEvent, name)
		})
	}
}

func TestMarshalPayload_TypedBytesMatchPlainMarshal(t *testing.T) {
	p := appresponse.Success("X", map[string]string{"k": "v"})
	want, err := json.Marshal(p)
	require.NoError(t, err)
	raw, _, err := marshalPayload(p)
	require.NoError(t, err)
	assert.Equal(t, want, raw, "EventName must not change the encoded frame")
}

func TestMarshalPayload_BytesStayZeroCopy(t *testing.T) {
	in := []byte(`{"event":"A"}`)
	raw, _, err := marshalPayload(in)
	require.NoError(t, err)
	assert.Same(t, &in[0], &raw[0])
}

func TestEmitLocal_ForwardsEventName(t *testing.T) {
	local := &fakeLocal{found: true}
	f := newFacade(&fakeRouter{}, local)

	require.NoError(t, f.EmitLocal(context.Background(), "s", appresponse.SuccessEmpty("HEARTBEAT_ACK")))
	require.NoError(t, f.EmitLocal(context.Background(), "s", ackEnvelope{Event: "SEEN_ACK"}))
	require.Len(t, local.calls, 2)
	assert.Equal(t, "HEARTBEAT_ACK", local.calls[0].eventName)
	assert.Equal(t, "SEEN_ACK", local.calls[1].eventName)
}

func TestRouteToUser_SetsEventName(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})

	require.NoError(t, f.RouteToUser(context.Background(), "U1", appresponse.Success("DIRECT_MESSAGE_SENT", 1)))
	require.NoError(t, f.RouteToUser(context.Background(), "U1", map[string]int{"n": 1}))
	require.Len(t, router.calls, 2)
	assert.Equal(t, "DIRECT_MESSAGE_SENT", router.calls[0].Event)
	assert.Equal(t, event.MessageChannel, router.calls[1].Event)
}

func TestRoute_PassthroughKeepsCallerEvent(t *testing.T) {
	router := &fakeRouter{}
	f := newFacade(router, &fakeLocal{})

	_, err := f.Route(context.Background(), routing.OutboundMessage{
		MessageID: "m", Payload: []byte(`"raw"`), Recipients: []routing.Recipient{{UserID: "U"}},
	})
	require.NoError(t, err)
	assert.Empty(t, router.calls[0].Event, "escape hatch leaves the name to the destination fallback")
}

func TestNewWithSystemClock_StampsCreatedAt(t *testing.T) {
	router := &fakeRouter{}
	f := NewWithSystemClock(router, &fakeLocal{}, &seqIDs{})
	before := time.Now()
	require.NoError(t, f.RouteToUser(context.Background(), "U1", "x"))
	require.Len(t, router.calls, 1)
	assert.False(t, router.calls[0].CreatedAt.Before(before))
}

func TestMarshalPayload_RejectsInvalidPreSerializedJSON(t *testing.T) {
	for _, p := range []any{
		[]byte(`{"event":`), []byte("raw"), []byte{}, json.RawMessage(`{"a":1}x`), json.RawMessage(nil),
	} {
		_, _, err := marshalPayload(p)
		require.ErrorIs(t, err, errInvalidJSON, "%q", p)
	}
}

func TestInvalidPreSerializedPayloadIsRejectedAtTheSender(t *testing.T) {
	router := &fakeRouter{}
	local := &fakeLocal{found: true}
	f := newFacade(router, local)
	ctx := context.Background()
	bad := []byte(`{"event":"X"`)

	require.ErrorIs(t, f.RouteToUser(ctx, "U1", bad), errInvalidJSON)
	require.ErrorIs(t, f.RouteToUsers(ctx, []string{"U1"}, json.RawMessage(bad)), errInvalidJSON)
	require.ErrorIs(t, f.RouteToDevice(ctx, "U1", "D1", bad), errInvalidJSON)
	require.ErrorIs(t, f.EmitLocal(ctx, "s", bad), errInvalidJSON)
	_, err := f.Route(ctx, routing.OutboundMessage{
		MessageID: "m", Payload: bad, Recipients: []routing.Recipient{{UserID: "U"}},
	})
	require.ErrorIs(t, err, errInvalidJSON)
	assert.Empty(t, router.calls, "nothing routed")
	assert.Empty(t, local.calls, "nothing emitted")
}
