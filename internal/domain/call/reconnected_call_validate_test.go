package call_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomIDReconnectedCall = "018f1234-5678-7890-abcd-ef1234567890"

// Only the canonical lowercase form matches the stored call room key.
func TestReconnectedCall_Unit_UppercaseCallRoomID_Rejected(t *testing.T) {
	err := (call.ReconnectedCallPayload{CallRoomID: "018F1234-5678-7890-ABCD-EF1234567890"}).Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestReconnectedCall_Unit_ValidPayloads_ReturnNil(t *testing.T) {

	for _, tc := range []struct {
		name    string
		payload call.ReconnectedCallPayload
	}{
		{"baseline", call.ReconnectedCallPayload{CallRoomID: validCallRoomIDReconnectedCall}},
		{"padded_whitespace", call.ReconnectedCallPayload{CallRoomID: "  " + validCallRoomIDReconnectedCall + "  "}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, tc.payload.Validate())
		})
	}
}

func TestReconnectedCall_Unit_InvalidPayloads_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		payload  call.ReconnectedCallPayload
		contains []string
	}{
		{
			name:     "missing_call_room_id",
			payload:  call.ReconnectedCallPayload{},
			contains: []string{"callRoomId: required"},
		},
		{
			name:     "whitespace_only_call_room_id",
			payload:  call.ReconnectedCallPayload{CallRoomID: "   "},
			contains: []string{"callRoomId: required"},
		},
		{
			name:     "invalid_call_room_id",
			payload:  call.ReconnectedCallPayload{CallRoomID: "not-uuid"},
			contains: []string{"callRoomId: must be a valid uuidv7"},
		},
		{
			name:     "uuid_v4_rejected",
			payload:  call.ReconnectedCallPayload{CallRoomID: "550e8400-e29b-41d4-a716-446655440000"},
			contains: []string{"callRoomId: must be a valid uuidv7"},
		},
		{
			name:     "legacy_opaque_room_id_rejected",
			payload:  call.ReconnectedCallPayload{CallRoomID: "room-1"},
			contains: []string{"callRoomId: must be a valid uuidv7"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.payload.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
