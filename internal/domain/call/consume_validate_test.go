package call_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomIDConsume = "018f1234-5678-7890-abcd-ef1234567890"

func validPayloadConsume() call.ConsumePayload {
	return call.ConsumePayload{
		ProducerID:      "producer-1",
		CallRoomID:      validCallRoomIDConsume,
		RtpCapabilities: "{\"codecs\":[]}",
	}
}

// Only the canonical lowercase form matches the stored call room key.
func TestConsume_Unit_UppercaseCallRoomID_Rejected(t *testing.T) {
	p := validPayloadConsume()
	p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := p.Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestConsume_Unit_ValidPayloads_ReturnNil(t *testing.T) {

	for _, tc := range []struct {
		name    string
		payload call.ConsumePayload
	}{
		{"baseline", validPayloadConsume()},
		{"padded_whitespace_room_id", func() call.ConsumePayload {
			p := validPayloadConsume()
			p.CallRoomID = "  " + validCallRoomIDConsume + "  "
			return p
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, tc.payload.Validate())
		})
	}
}

func TestConsume_Unit_InvalidPayloads_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		mutate   func(*call.ConsumePayload)
		contains []string
	}{
		{"empty_producer_id", func(p *call.ConsumePayload) { p.ProducerID = "" }, []string{"producerId: required"}},
		{"whitespace_only_producer_id", func(p *call.ConsumePayload) { p.ProducerID = "   " }, []string{"producerId: required"}},
		{"empty_call_room_id", func(p *call.ConsumePayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"whitespace_only_call_room_id", func(p *call.ConsumePayload) { p.CallRoomID = "   " }, []string{"callRoomId: required"}},
		{"invalid_call_room_id", func(p *call.ConsumePayload) { p.CallRoomID = "not-uuid" }, []string{"callRoomId: must be a valid uuidv7"}},
		{"uuid_v4_rejected", func(p *call.ConsumePayload) {
			p.CallRoomID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"legacy_opaque_room_id_rejected", func(p *call.ConsumePayload) {
			p.CallRoomID = "room-1"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"empty_rtp_capabilities", func(p *call.ConsumePayload) { p.RtpCapabilities = "" }, []string{"rtpCapabilities: required"}},
		{"whitespace_only_rtp_capabilities", func(p *call.ConsumePayload) { p.RtpCapabilities = "   " }, []string{"rtpCapabilities: required"}},
		{
			name: "all_fields_missing",
			mutate: func(p *call.ConsumePayload) {
				p.ProducerID = ""
				p.CallRoomID = ""
				p.RtpCapabilities = ""
			},
			contains: []string{"producerId: required", "callRoomId: required", "rtpCapabilities: required"},
		},
		{
			name: "invalid_room_id_and_empty_producer",
			mutate: func(p *call.ConsumePayload) {
				p.CallRoomID = "room-1"
				p.ProducerID = ""
			},
			contains: []string{"callRoomId: must be a valid uuidv7", "producerId: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayloadConsume()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
