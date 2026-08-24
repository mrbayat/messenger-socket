package syncdevicebootstrapacceptedvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/syncdevicebootstrapacceptedvalidator"
)

const validSessionID = "018f1234-5678-7890-abcd-ef1234567890"

func chatsCount(n int) *int { return &n }

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	svc := syncdevicebootstrapacceptedvalidator.NewService()

	err := svc.Validate(syncdevicebootstrapacceptedvalidator.Payload{
		SessionID:      validSessionID,
		TargetDeviceID: "web-device-1",
		ChatsCount:     chatsCount(0),
	})
	assert.NoError(t, err)
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := syncdevicebootstrapacceptedvalidator.NewService()

	cases := []struct {
		name     string
		payload  syncdevicebootstrapacceptedvalidator.Payload
		contains []string
	}{
		{
			name: "missing_session_id",
			payload: syncdevicebootstrapacceptedvalidator.Payload{
				TargetDeviceID: "web-device-1",
				ChatsCount:     chatsCount(1),
			},
			contains: []string{"sessionId: required"},
		},
		{
			name: "invalid_session_id",
			payload: syncdevicebootstrapacceptedvalidator.Payload{
				SessionID:      "not-uuid",
				TargetDeviceID: "web-device-1",
				ChatsCount:     chatsCount(1),
			},
			contains: []string{"sessionId: must be a valid uuidv7"},
		},
		{
			name: "missing_target_device_id",
			payload: syncdevicebootstrapacceptedvalidator.Payload{
				SessionID:  validSessionID,
				ChatsCount: chatsCount(1),
			},
			contains: []string{"targetDeviceId: required"},
		},
		{
			name: "missing_chats_count",
			payload: syncdevicebootstrapacceptedvalidator.Payload{
				SessionID:      validSessionID,
				TargetDeviceID: "web-device-1",
			},
			contains: []string{"chatsCount: required"},
		},
		{
			name: "negative_chats_count",
			payload: syncdevicebootstrapacceptedvalidator.Payload{
				SessionID:      validSessionID,
				TargetDeviceID: "web-device-1",
				ChatsCount:     chatsCount(-1),
			},
			contains: []string{"chatsCount: must be non-negative"},
		},
		{
			name: "multiple_violations",
			payload: syncdevicebootstrapacceptedvalidator.Payload{
				SessionID: "bad",
			},
			contains: []string{
				"sessionId: must be a valid uuidv7",
				"targetDeviceId: required",
				"chatsCount: required",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.payload)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
