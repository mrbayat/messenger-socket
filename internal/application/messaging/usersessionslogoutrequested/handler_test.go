package usersessionslogoutrequested_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/usersessionslogoutrequested"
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

func logoutEnvelope(userID string, devices []string) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":     "evt-1",
		"action": "logout-requested",
		"data": map[string]any{
			"userId":  userID,
			"devices": devices,
		},
	})
	return raw
}

func TestHandler_Topic(t *testing.T) {
	h := usersessionslogoutrequested.NewHandler(&stubFanOut{})
	assert.Equal(t, messaging.TopicUserSessionsLogoutRequested, h.Topic())
}

func TestHandler_Handle_Valid_DelegatesToFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := usersessionslogoutrequested.NewHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), logoutEnvelope("owner", []string{"d1", "d2"})))
	assert.Equal(t, []string{"owner"}, fanOut.userIDs)
	assert.Equal(t, [][]string{{"d1", "d2"}}, fanOut.devices)
}

func TestHandler_Handle_FanOutError_Propagates(t *testing.T) {
	fanOut := &stubFanOut{err: assert.AnError}
	h := usersessionslogoutrequested.NewHandler(fanOut)
	err := h.Handle(context.Background(), logoutEnvelope("owner", []string{"d1"}))
	require.Error(t, err)
	assert.ErrorIs(t, err, assert.AnError)
	assert.Contains(t, err.Error(), "user.sessions.logout_requested")
	assert.Equal(t, []string{"owner"}, fanOut.userIDs)
}

func TestHandler_Handle_MissingUserID_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := usersessionslogoutrequested.NewHandler(fanOut)
	err := h.Handle(context.Background(), logoutEnvelope("", []string{"d1"}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing userId")
	assert.Empty(t, fanOut.userIDs)
}

func TestHandler_Handle_EmptyDevices_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := usersessionslogoutrequested.NewHandler(fanOut)
	err := h.Handle(context.Background(), logoutEnvelope("owner", []string{}))
	require.Error(t, err)
	assert.Empty(t, fanOut.userIDs)
}

func TestHandler_Handle_MalformedJSON_DoesNotFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := usersessionslogoutrequested.NewHandler(fanOut)
	err := h.Handle(context.Background(), []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
	assert.Empty(t, fanOut.userIDs)
}
