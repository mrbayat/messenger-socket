package syncdevicebootstrapgetconversionsvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/syncdevicebootstrapgetconversionsvalidator"
)

const validSessionID = "018f1234-5678-7890-abcd-ef1234567890"

func batchIndex(n int) *int { return &n }

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	svc := syncdevicebootstrapgetconversionsvalidator.NewService()
	err := svc.Validate(syncdevicebootstrapgetconversionsvalidator.Payload{
		SessionID:  validSessionID,
		BatchIndex: batchIndex(1),
	})
	assert.NoError(t, err)
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := syncdevicebootstrapgetconversionsvalidator.NewService()

	cases := []struct {
		name     string
		payload  syncdevicebootstrapgetconversionsvalidator.Payload
		contains []string
	}{
		{
			name:     "missing_session_id",
			payload:  syncdevicebootstrapgetconversionsvalidator.Payload{BatchIndex: batchIndex(1)},
			contains: []string{"sessionId: required"},
		},
		{
			name: "invalid_session_id",
			payload: syncdevicebootstrapgetconversionsvalidator.Payload{
				SessionID:  "not-uuid",
				BatchIndex: batchIndex(1),
			},
			contains: []string{"sessionId: must be a valid uuidv7"},
		},
		{
			name:     "missing_batch_index",
			payload:  syncdevicebootstrapgetconversionsvalidator.Payload{SessionID: validSessionID},
			contains: []string{"batchIndex: required"},
		},
		{
			name: "negative_batch_index",
			payload: syncdevicebootstrapgetconversionsvalidator.Payload{
				SessionID:  validSessionID,
				BatchIndex: batchIndex(-1),
			},
			contains: []string{"batchIndex: must be non-negative"},
		},
		{
			name: "multiple_violations",
			payload: syncdevicebootstrapgetconversionsvalidator.Payload{
				SessionID: "bad",
			},
			contains: []string{
				"sessionId: must be a valid uuidv7",
				"batchIndex: required",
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
