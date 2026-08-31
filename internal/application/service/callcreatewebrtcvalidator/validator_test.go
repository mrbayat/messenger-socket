package callcreatewebrtcvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callcreatewebrtcvalidator"
	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomID = "018f1234-5678-7890-abcd-ef1234567890"

func validPayload() call.CreateWebRtcPayload {
	return call.CreateWebRtcPayload{
		CallRoomID: validCallRoomID,
		Direction:  call.CallDirectionSend,
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callcreatewebrtcvalidator.NewService()

	cases := []struct {
		name    string
		payload call.CreateWebRtcPayload
	}{
		{"direction_send", validPayload()},
		{
			name: "direction_recv",
			payload: func() call.CreateWebRtcPayload {
				p := validPayload()
				p.Direction = call.CallDirectionRecv
				return p
			}(),
		},
		{
			name: "uppercase_hex_room_id",
			payload: func() call.CreateWebRtcPayload {
				p := validPayload()
				p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
				return p
			}(),
		},
		{
			name: "padded_whitespace_room_id",
			payload: func() call.CreateWebRtcPayload {
				p := validPayload()
				p.CallRoomID = "  " + validCallRoomID + "  "
				return p
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := callcreatewebrtcvalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.CreateWebRtcPayload)
		contains []string
	}{
		{"empty_call_room_id", func(p *call.CreateWebRtcPayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"whitespace_only_call_room_id", func(p *call.CreateWebRtcPayload) { p.CallRoomID = "   " }, []string{"callRoomId: required"}},
		{"invalid_call_room_id", func(p *call.CreateWebRtcPayload) { p.CallRoomID = "not-uuid" }, []string{"callRoomId: must be a valid uuidv7"}},
		{"uuid_v4_rejected", func(p *call.CreateWebRtcPayload) {
			p.CallRoomID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"legacy_opaque_room_id_rejected", func(p *call.CreateWebRtcPayload) {
			p.CallRoomID = "room-1"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"empty_direction", func(p *call.CreateWebRtcPayload) { p.Direction = "" }, []string{"direction: required"}},
		{"invalid_direction_enum", func(p *call.CreateWebRtcPayload) { p.Direction = "sideways" }, []string{"direction: invalid-enum"}},
		{"uppercase_direction_is_invalid_enum", func(p *call.CreateWebRtcPayload) { p.Direction = "SEND" }, []string{"direction: invalid-enum"}},
		{
			name: "all_fields_invalid",
			mutate: func(p *call.CreateWebRtcPayload) {
				p.CallRoomID = ""
				p.Direction = "x"
			},
			contains: []string{"callRoomId: required", "direction: invalid-enum"},
		},
		{
			name: "invalid_room_id_and_direction",
			mutate: func(p *call.CreateWebRtcPayload) {
				p.CallRoomID = "room-1"
				p.Direction = "SEND"
			},
			contains: []string{"callRoomId: must be a valid uuidv7", "direction: invalid-enum"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
