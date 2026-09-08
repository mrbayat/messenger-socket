package userdeviceschanged_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/userdeviceschanged"
	"socket-gateway-service/internal/domain/messaging"
)

type stubFanOut struct {
	calls []string
}

func (s *stubFanOut) FanOut(_ context.Context, userID string) {
	s.calls = append(s.calls, userID)
}

func devicesChangedEnvelope(userID string) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":     "evt-1",
		"action": "user-devices-changed",
		"data":   map[string]any{"userId": userID},
	})
	return raw
}

func TestHandler_Topic(t *testing.T) {
	h := userdeviceschanged.NewHandler(&stubFanOut{})
	assert.Equal(t, messaging.TopicUserDevicesChanged, h.Topic())
}

func TestHandler_Handle_ValidUserID_DelegatesToFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userdeviceschanged.NewHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), devicesChangedEnvelope("owner")))
	assert.Equal(t, []string{"owner"}, fanOut.calls)
}

func TestHandler_Handle_MissingUserID_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userdeviceschanged.NewHandler(fanOut)
	err := h.Handle(context.Background(), devicesChangedEnvelope(""))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing userId")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_MalformedJSON_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userdeviceschanged.NewHandler(fanOut)
	err := h.Handle(context.Background(), []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
	assert.Empty(t, fanOut.calls)
}
