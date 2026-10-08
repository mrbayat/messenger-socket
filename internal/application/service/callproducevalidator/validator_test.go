package callproducevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callproducevalidator"
	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomID = "018f1234-5678-7890-abcd-ef1234567890"

func validPayload() call.ProducePayload {
	return call.ProducePayload{
		TransportID:   "transport-1",
		CallRoomID:    validCallRoomID,
		Kind:          call.MediaKindAudio,
		RtpParameters: "{\"codecs\":[]}",
	}
}

// Only the canonical lowercase form matches the stored call room key.
func TestUnit_UppercaseCallRoomID_Rejected(t *testing.T) {
	p := validPayload()
	p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := callproducevalidator.NewService().Validate(p)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callproducevalidator.NewService()

	cases := []struct {
		name    string
		payload call.ProducePayload
	}{
		{"baseline_audio", validPayload()},
		{
			name: "video_kind",
			payload: func() call.ProducePayload {
				p := validPayload()
				p.Kind = call.MediaKindVideo
				return p
			}(),
		},
		{
			name: "padded_whitespace_room_id",
			payload: func() call.ProducePayload {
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
	svc := callproducevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.ProducePayload)
		contains []string
	}{
		{"empty_transport_id", func(p *call.ProducePayload) { p.TransportID = "" }, []string{"transportId: required"}},
		{"whitespace_only_transport_id", func(p *call.ProducePayload) { p.TransportID = "   " }, []string{"transportId: required"}},
		{"empty_call_room_id", func(p *call.ProducePayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"whitespace_only_call_room_id", func(p *call.ProducePayload) { p.CallRoomID = "   " }, []string{"callRoomId: required"}},
		{"invalid_call_room_id", func(p *call.ProducePayload) { p.CallRoomID = "not-uuid" }, []string{"callRoomId: must be a valid uuidv7"}},
		{"uuid_v4_rejected", func(p *call.ProducePayload) {
			p.CallRoomID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"legacy_opaque_room_id_rejected", func(p *call.ProducePayload) {
			p.CallRoomID = "room-1"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"empty_kind", func(p *call.ProducePayload) { p.Kind = "" }, []string{"kind: required"}},
		{"invalid_kind_enum", func(p *call.ProducePayload) { p.Kind = "hologram" }, []string{"kind: invalid-enum"}},
		{"uppercase_kind_is_invalid_enum", func(p *call.ProducePayload) { p.Kind = "AUDIO" }, []string{"kind: invalid-enum"}},
		{"empty_rtp_parameters", func(p *call.ProducePayload) { p.RtpParameters = "" }, []string{"rtpParameters: required"}},
		{"whitespace_only_rtp_parameters", func(p *call.ProducePayload) { p.RtpParameters = "   " }, []string{"rtpParameters: required"}},
		{
			name: "all_fields_invalid",
			mutate: func(p *call.ProducePayload) {
				p.TransportID = ""
				p.CallRoomID = ""
				p.Kind = "x"
				p.RtpParameters = ""
			},
			contains: []string{"transportId: required", "callRoomId: required", "kind: invalid-enum", "rtpParameters: required"},
		},
		{
			name: "invalid_room_id_and_empty_transport",
			mutate: func(p *call.ProducePayload) {
				p.CallRoomID = "room-1"
				p.TransportID = ""
			},
			contains: []string{"callRoomId: must be a valid uuidv7", "transportId: required"},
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
