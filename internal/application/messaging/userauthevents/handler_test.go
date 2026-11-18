package userauthevents_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/userauthevents"
	"socket-gateway-service/internal/domain/messaging"
)

type stubFanOut struct {
	userIDs []string
	devices [][]string
	err     error
}

func (s *stubFanOut) FanOut(_ context.Context, userID string, devices []string) error {
	s.userIDs = append(s.userIDs, userID)
	s.devices = append(s.devices, devices)
	return s.err
}

func outboxLogoutEnvelope(userID, deviceID string) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":     "018f0000-0000-7000-8000-0000000000aa",
		"action": messaging.ActionUserSessionLogoutRequested,
		"data": map[string]any{
			"userId":   userID,
			"deviceId": deviceID,
		},
		"timestamp": "2024-06-01T12:00:00Z",
		"metadata": map[string]any{
			"aggregateType": "user",
			"aggregateId":   userID,
			"eventVersion":  1,
			"source":        "user-auth-service",
		},
	})
	return raw
}

func outboxOtherActionEnvelope() []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":     "evt-other",
		"action": "user.created",
		"data": map[string]any{
			"userId": "u1",
		},
		"timestamp": "2024-06-01T12:00:00Z",
		"metadata": map[string]any{
			"aggregateType": "user",
			"eventVersion":  1,
			"source":        "user-auth-service",
		},
	})
	return raw
}

func TestHandler_Topic(t *testing.T) {
	h := userauthevents.NewHandler(&stubFanOut{})
	assert.Equal(t, messaging.TopicUserAuthEvents, h.Topic())
}

func TestHandler_Handle_LogoutRequested_DelegatesSingleDevice(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userauthevents.NewHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), outboxLogoutEnvelope("owner", "web-1")))
	assert.Equal(t, []string{"owner"}, fanOut.userIDs)
	assert.Equal(t, [][]string{{"web-1"}}, fanOut.devices)
}

func TestHandler_Handle_OutboxMetadata_DoesNotBreakDecode(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userauthevents.NewHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), outboxLogoutEnvelope("u1", "d1")))
	require.Len(t, fanOut.userIDs, 1)
}

func TestHandler_Handle_UnknownAction_SkipsWithoutFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userauthevents.NewHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), outboxOtherActionEnvelope()))
	assert.Empty(t, fanOut.userIDs)
}

func TestHandler_Handle_MissingDeviceID_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userauthevents.NewHandler(fanOut)
	err := h.Handle(context.Background(), outboxLogoutEnvelope("owner", ""))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing deviceId")
	assert.Empty(t, fanOut.userIDs)
}

func TestHandler_Handle_MissingUserID_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userauthevents.NewHandler(fanOut)
	err := h.Handle(context.Background(), outboxLogoutEnvelope("", "d1"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing userId")
	assert.Empty(t, fanOut.userIDs)
}

func TestHandler_Handle_FanOutError_Propagates(t *testing.T) {
	fanOut := &stubFanOut{err: assert.AnError}
	h := userauthevents.NewHandler(fanOut)
	err := h.Handle(context.Background(), outboxLogoutEnvelope("owner", "d1"))
	require.Error(t, err)
	assert.ErrorIs(t, err, assert.AnError)
	assert.Contains(t, err.Error(), "user-auth.events")
}

func TestHandler_Handle_MalformedJSON_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := userauthevents.NewHandler(fanOut)
	err := h.Handle(context.Background(), []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
	assert.Empty(t, fanOut.userIDs)
}

func TestNormalizeSingleDeviceLogout(t *testing.T) {
	userID, devices, err := messaging.NormalizeSingleDeviceLogout("  u1  ", "  d1  ")
	require.NoError(t, err)
	assert.Equal(t, "u1", userID)
	assert.Equal(t, []string{"d1"}, devices)
}
