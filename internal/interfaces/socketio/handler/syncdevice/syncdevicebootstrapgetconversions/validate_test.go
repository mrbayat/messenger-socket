package syncdevicebootstrapgetconversions

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const validSessionID = "018f1234-5678-7890-abcd-ef1234567890"

func batchIndex(n int) *int { return &n }

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	err := (getConversionsPayload{
		SessionID:  validSessionID,
		BatchIndex: batchIndex(1),
	}).validate()
	assert.NoError(t, err)
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		payload  getConversionsPayload
		contains []string
	}{
		{
			name:     "missing_session_id",
			payload:  getConversionsPayload{BatchIndex: batchIndex(1)},
			contains: []string{"sessionId: required"},
		},
		{
			name: "invalid_session_id",
			payload: getConversionsPayload{
				SessionID:  "not-uuid",
				BatchIndex: batchIndex(1),
			},
			contains: []string{"sessionId: must be a valid uuidv7"},
		},
		{
			name:     "missing_batch_index",
			payload:  getConversionsPayload{SessionID: validSessionID},
			contains: []string{"batchIndex: required"},
		},
		{
			name: "negative_batch_index",
			payload: getConversionsPayload{
				SessionID:  validSessionID,
				BatchIndex: batchIndex(-1),
			},
			contains: []string{"batchIndex: must be non-negative"},
		},
		{
			name: "batch_index_over_int32",
			payload: getConversionsPayload{
				SessionID:  validSessionID,
				BatchIndex: batchIndex(math.MaxInt32 + 1),
			},
			contains: []string{"batchIndex: exceeds int32"},
		},
		{
			name: "multiple_violations",
			payload: getConversionsPayload{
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
			err := tc.payload.validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
