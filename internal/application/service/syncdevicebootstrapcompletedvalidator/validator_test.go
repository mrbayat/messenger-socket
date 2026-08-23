package syncdevicebootstrapcompletedvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/syncdevicebootstrapcompletedvalidator"
)

const validSessionID = "018f1234-5678-7890-abcd-ef1234567890"

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	svc := syncdevicebootstrapcompletedvalidator.NewService()
	err := svc.Validate(syncdevicebootstrapcompletedvalidator.Payload{SessionID: validSessionID})
	assert.NoError(t, err)
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := syncdevicebootstrapcompletedvalidator.NewService()

	cases := []struct {
		name     string
		payload  syncdevicebootstrapcompletedvalidator.Payload
		contains string
	}{
		{
			name:     "missing_session_id",
			payload:  syncdevicebootstrapcompletedvalidator.Payload{},
			contains: "sessionId: required",
		},
		{
			name:     "invalid_session_id",
			payload:  syncdevicebootstrapcompletedvalidator.Payload{SessionID: "not-uuid"},
			contains: "sessionId: must be a valid uuidv7",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.payload)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
