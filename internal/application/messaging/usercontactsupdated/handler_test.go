package usercontactsupdated_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/usercontactsupdated"
	"socket-gateway-service/internal/domain/messaging"
)

type stubFanOut struct {
	calls []messaging.UserContactsUpdatedData
	err   error
}

func (s *stubFanOut) FanOut(_ context.Context, data messaging.UserContactsUpdatedData) error {
	s.calls = append(s.calls, data)
	return s.err
}

func envelope(t *testing.T, data map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"id":        "e1",
		"action":    "user-contacts-updated",
		"data":      data,
		"timestamp": "2026-01-01T00:00:00Z",
		"metadata":  map[string]any{"service": "contacts"},
	})
	require.NoError(t, err)
	return raw
}

func validData() map[string]any {
	return map[string]any{
		"userId":   "u1",
		"deviceId": "dev-origin",
		"newContacts": []map[string]any{
			{"contactUserId": "c1", "directChatId": "chat1", "contactPhone": "+1", "contactDisplayName": "Ada"},
		},
		"removeContacts": []string{"c9", "c8"},
		"changeType":     "sync",
	}
}

func TestHandle_DelegatesToFanOutWithOriginExcluded(t *testing.T) {
	f := &stubFanOut{}
	h := usercontactsupdated.NewHandler(f)

	require.NoError(t, h.Handle(context.Background(), envelope(t, validData())))

	require.Len(t, f.calls, 1)
	assert.Equal(t, messaging.UserContactsUpdatedData{
		UserID:   "u1",
		DeviceID: "dev-origin",
		NewContacts: []messaging.ContactData{
			{ContactUserID: "c1", DirectChatID: "chat1", ContactPhone: "+1", ContactDisplayName: "Ada"},
		},
		RemoveContacts: []string{"c9", "c8"},
		ChangeType:     "sync",
	}, f.calls[0])
}

func TestHandle_MissingRemoveContactsAndChangeType_PassZeroValues(t *testing.T) {
	data := validData()
	delete(data, "removeContacts")
	delete(data, "changeType")
	f := &stubFanOut{}
	h := usercontactsupdated.NewHandler(f)

	require.NoError(t, h.Handle(context.Background(), envelope(t, data)))
	require.Len(t, f.calls, 1)
	assert.Nil(t, f.calls[0].RemoveContacts)
	assert.Empty(t, f.calls[0].ChangeType)
}

func TestHandle_MissingDeviceID_PassesEmptyExclusion(t *testing.T) {
	data := validData()
	delete(data, "deviceId")
	f := &stubFanOut{}
	h := usercontactsupdated.NewHandler(f)

	require.NoError(t, h.Handle(context.Background(), envelope(t, data)))
	require.Len(t, f.calls, 1)
	assert.Equal(t, "", f.calls[0].DeviceID)
}

func TestHandle_FanOutError_Propagates(t *testing.T) {
	h := usercontactsupdated.NewHandler(&stubFanOut{err: errors.New("redis down")})
	require.Error(t, h.Handle(context.Background(), envelope(t, validData())))
}

func TestHandle_MissingUserID_Errors(t *testing.T) {
	data := validData()
	delete(data, "userId")
	f := &stubFanOut{}
	h := usercontactsupdated.NewHandler(f)

	require.Error(t, h.Handle(context.Background(), envelope(t, data)))
	assert.Empty(t, f.calls, "no fan-out without userId")
}

func TestHandle_BadJSON_Errors(t *testing.T) {
	f := &stubFanOut{}
	h := usercontactsupdated.NewHandler(f)
	require.Error(t, h.Handle(context.Background(), []byte("not-json")))
	assert.Empty(t, f.calls)
}
