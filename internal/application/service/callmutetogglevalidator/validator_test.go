package callmutetogglevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callmutetogglevalidator"
	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomID = "018f1234-5678-7890-abcd-ef1234567890"

func boolPtr(v bool) *bool { return &v }

func validPayload(muted bool) call.MuteTogglePayload {
	return call.MuteTogglePayload{
		ProducerID: "producer-1",
		CallRoomID: validCallRoomID,
		Muted:      boolPtr(muted),
	}
}

// Only the canonical lowercase form matches the stored call room key.
func TestUnit_UppercaseCallRoomID_Rejected(t *testing.T) {
	p := validPayload(true)
	p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := callmutetogglevalidator.NewService().Validate(p)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callmutetogglevalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.MuteTogglePayload
	}{
		{"muted_true", validPayload(true)},
		{"muted_false", validPayload(false)},
		{"kind_omitted_defaults_ok", validPayload(true)},
		{"kind_audio", func() call.MuteTogglePayload {
			p := validPayload(true)
			p.Kind = call.MediaKindAudio
			return p
		}()},
		{"kind_video", func() call.MuteTogglePayload {
			p := validPayload(false)
			p.Kind = call.MediaKindVideo
			return p
		}()},
		{"kind_whitespace_only_defaults_ok", func() call.MuteTogglePayload {
			p := validPayload(true)
			p.Kind = "   "
			return p
		}()},
		{"padded_whitespace_room_id", func() call.MuteTogglePayload {
			p := validPayload(false)
			p.CallRoomID = "  " + validCallRoomID + "  "
			return p
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := callmutetogglevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.MuteTogglePayload)
		contains []string
	}{
		{"empty_producer_id", func(p *call.MuteTogglePayload) { p.ProducerID = "" }, []string{"producerId: required"}},
		{"whitespace_only_producer_id", func(p *call.MuteTogglePayload) { p.ProducerID = "   " }, []string{"producerId: required"}},
		{"empty_call_room_id", func(p *call.MuteTogglePayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"whitespace_only_call_room_id", func(p *call.MuteTogglePayload) { p.CallRoomID = "   " }, []string{"callRoomId: required"}},
		{"invalid_call_room_id", func(p *call.MuteTogglePayload) { p.CallRoomID = "not-uuid" }, []string{"callRoomId: must be a valid uuidv7"}},
		{"uuid_v4_rejected", func(p *call.MuteTogglePayload) {
			p.CallRoomID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"legacy_opaque_room_id_rejected", func(p *call.MuteTogglePayload) {
			p.CallRoomID = "room-1"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"missing_muted", func(p *call.MuteTogglePayload) { p.Muted = nil }, []string{"muted: required"}},
		{"invalid_kind_screen", func(p *call.MuteTogglePayload) { p.Kind = "screen" }, []string{"kind: invalid-enum"}},
		{"invalid_kind_uppercase", func(p *call.MuteTogglePayload) { p.Kind = "AUDIO" }, []string{"kind: invalid-enum"}},
		{
			name: "all_fields_missing",
			mutate: func(p *call.MuteTogglePayload) {
				p.ProducerID = ""
				p.CallRoomID = ""
				p.Muted = nil
			},
			contains: []string{"producerId: required", "callRoomId: required", "muted: required"},
		},
		{
			name: "invalid_room_id_and_empty_producer",
			mutate: func(p *call.MuteTogglePayload) {
				p.CallRoomID = "room-1"
				p.ProducerID = ""
			},
			contains: []string{"callRoomId: must be a valid uuidv7", "producerId: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload(true)
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
