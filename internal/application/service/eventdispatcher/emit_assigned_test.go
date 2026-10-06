package eventdispatcher_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/routing"
)

type routed struct {
	userID, deviceID string
	payload          any
}

type fakeRouter struct {
	mu     sync.Mutex
	routes []routed
}

func (f *fakeRouter) EmitLocal(context.Context, string, any) error      { return nil }
func (f *fakeRouter) RouteToUser(context.Context, string, any) error    { return nil }
func (f *fakeRouter) RouteToUsers(context.Context, []string, any) error { return nil }
func (f *fakeRouter) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}
func (f *fakeRouter) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes = append(f.routes, routed{userID: userID, deviceID: deviceID, payload: payload})
	return nil
}

func (f *fakeRouter) byDevice() map[string]routed {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]routed, len(f.routes))
	for _, r := range f.routes {
		out[r.deviceID] = r
	}
	return out
}

type testPayload struct {
	Text string `json:"text"`
}

// newService builds the dispatcher from the router alone: with no
// cache or publisher dependency, EmitAssigned cannot INCR or publish.
func newService() (*eventdispatcher.Service, *fakeRouter) {
	router := &fakeRouter{}
	return eventdispatcher.NewService(router), router
}

func TestEmitAssigned_UsesGivenSeq(t *testing.T) {
	svc, router := newService()

	transformer := func(env deviceevent.DeviceEvent) any {
		return response.Success("TEST_EVENT", map[string]any{
			"deviceEventSeq": env.DeviceSeq,
			"text":           env.Payload.(testPayload).Text,
		})
	}

	svc.EmitAssigned(context.Background(),
		[]string{"d1", "d2"},
		deviceevent.EventType("TEST_EVENT"),
		map[string]int64{"d1": 41, "d2": 7},
		map[string]eventdispatcher.PayloadBuilder{
			"d1": func() any { return testPayload{Text: "one"} },
			"d2": func() any { return testPayload{Text: "two"} },
		},
		&eventdispatcher.DispatchOptions{
			Transformer:   transformer,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs([]string{"d1", "d2"}, "u1"),
		},
	)

	got := router.byDevice()
	require.Len(t, got, 2)
	for deviceID, want := range map[string]struct {
		seq  float64
		text string
	}{"d1": {41, "one"}, "d2": {7, "two"}} {
		r := got[deviceID]
		assert.Equal(t, "u1", r.userID)
		b, err := json.Marshal(r.payload)
		require.NoError(t, err)
		var wire map[string]any
		require.NoError(t, json.Unmarshal(b, &wire))
		data := wire["data"].(map[string]any)
		assert.Equal(t, want.seq, data["deviceEventSeq"], deviceID)
		assert.Equal(t, want.text, data["text"], deviceID)
	}
}

func TestEmitAssigned_DefaultWrapCarriesSeqOnEnvelope(t *testing.T) {
	svc, router := newService()

	svc.EmitAssigned(context.Background(),
		[]string{"d1"},
		deviceevent.EventType("TEST_EVENT"),
		map[string]int64{"d1": 99},
		map[string]eventdispatcher.PayloadBuilder{"d1": func() any { return testPayload{Text: "x"} }},
		&eventdispatcher.DispatchOptions{DeviceUserIDs: map[string]string{"d1": "u1"}},
	)

	r := router.byDevice()["d1"]
	b, err := json.Marshal(r.payload)
	require.NoError(t, err)
	var wire struct {
		Data deviceevent.DeviceEvent `json:"data"`
	}
	require.NoError(t, json.Unmarshal(b, &wire))
	assert.Equal(t, int64(99), wire.Data.DeviceSeq)
}

func TestEmitAssigned_SkipsDevicesWithoutSeqBuilderOrUser(t *testing.T) {
	svc, router := newService()
	build := func() any { return testPayload{} }

	svc.EmitAssigned(context.Background(),
		[]string{"no-seq", "no-builder", "no-user", "ok"},
		deviceevent.EventType("TEST_EVENT"),
		map[string]int64{"no-builder": 1, "no-user": 2, "ok": 3},
		map[string]eventdispatcher.PayloadBuilder{"no-seq": build, "no-user": build, "ok": build},
		&eventdispatcher.DispatchOptions{DeviceUserIDs: map[string]string{"no-seq": "u", "no-builder": "u", "ok": "u"}},
	)

	got := router.byDevice()
	assert.Len(t, got, 1)
	assert.Contains(t, got, "ok")
}

func TestEmitAssigned_EmptyDeviceList_NoOp(t *testing.T) {
	svc, router := newService()

	svc.EmitAssigned(context.Background(), nil, deviceevent.EventType("TEST_EVENT"), nil, nil, nil)

	assert.Empty(t, router.byDevice())
}

func TestEmitAssignedTargets_PerDeviceSeqAndPayload_UniformUser(t *testing.T) {
	svc, router := newService()

	transformer := func(env deviceevent.DeviceEvent) any {
		return map[string]any{
			"eventType": string(env.EventType),
			"seq":       env.DeviceSeq,
			"text":      env.Payload.(testPayload).Text,
		}
	}

	svc.EmitAssignedTargets(context.Background(), "u1", deviceevent.EventType("TEST_EVENT"),
		[]eventdispatcher.AssignedTarget{
			{DeviceID: "d1", Seq: 41, Payload: testPayload{Text: "one"}},
			{DeviceID: "d2", Seq: 7, Payload: testPayload{Text: "two"}},
			{DeviceID: "d3", Seq: 12, Payload: testPayload{Text: "three"}},
		},
		transformer,
	)

	got := router.byDevice()
	require.Len(t, got, 3)
	for deviceID, want := range map[string]struct {
		seq  int64
		text string
	}{"d1": {41, "one"}, "d2": {7, "two"}, "d3": {12, "three"}} {
		r := got[deviceID]
		assert.Equal(t, "u1", r.userID, deviceID)
		assert.Equal(t, map[string]any{"eventType": "TEST_EVENT", "seq": want.seq, "text": want.text}, r.payload, deviceID)
	}
}

func TestEmitAssignedTargets_Empty_NoOp(t *testing.T) {
	svc, router := newService()

	svc.EmitAssignedTargets(context.Background(), "u1", deviceevent.EventType("TEST_EVENT"), nil, nil)

	assert.Empty(t, router.byDevice())
}
