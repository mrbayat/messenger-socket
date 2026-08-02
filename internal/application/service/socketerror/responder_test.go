package socketerror

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/routing"
)

type emitCall struct {
	socketID string
	payload  any
}

type stubDispatcher struct {
	mu    sync.Mutex
	calls []emitCall
	err   error
}

func (d *stubDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	d.mu.Lock()
	d.calls = append(d.calls, emitCall{socketID, payload})
	d.mu.Unlock()
	return d.err
}
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error           { return nil }
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error        { return nil }
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

func marshalJSON(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

func TestSocketError_EachMethodEmitsCanonicalEnvelope(t *testing.T) {
	tests := []struct {
		name      string
		call      func(s *Service, ctx context.Context, sid string) error
		wantEvent string
	}{
		{"bad request", (*Service).EmitBadRequest, event.BadRequest},
		{"internal error", (*Service).EmitInternalError, event.InternalServerError},
		{"not found", (*Service).EmitNotFound, event.NotFound},
		{"access denied", (*Service).EmitAccessDenied, event.AccessDenied},
		{"token expired", (*Service).EmitAccessTokenExpired, event.AccessTokenExpired},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := &stubDispatcher{}
			s := NewService(d)

			require.NoError(t, tt.call(s, context.Background(), "sock-1"))
			require.Len(t, d.calls, 1)
			assert.Equal(t, "sock-1", d.calls[0].socketID)

			body := marshalJSON(t, d.calls[0].payload)
			assert.Equal(t, tt.wantEvent, body["event"])
			assert.Equal(t, "error", body["status"], "error envelopes carry status=error")
			data := body["data"].(map[string]any)
			assert.NotEmpty(t, data["code"], "typed ErrorPayload carries a code")
		})
	}
}

func TestSocketError_PropagatesDispatchError(t *testing.T) {
	d := &stubDispatcher{err: errors.New("emit boom")}
	s := NewService(d)
	assert.Error(t, s.EmitBadRequest(context.Background(), "sock-1"))
}
