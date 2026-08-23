package callmutetogglevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callmutetogglevalidator"
	"socket-gateway-service/internal/domain/call"
)

func boolPtr(v bool) *bool { return &v }

func validPayload(muted bool) call.MuteTogglePayload {
	return call.MuteTogglePayload{
		ProducerID: "producer-1",
		CallRoomID: "room-1",
		Muted:      boolPtr(muted),
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callmutetogglevalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.MuteTogglePayload
	}{
		{"muted_true", validPayload(true)},
		{"muted_false", validPayload(false)},
		{"unicode_ids", call.MuteTogglePayload{
			ProducerID: "تولید-🎙",
			CallRoomID: "اتاق-🚀",
			Muted:      boolPtr(true),
		}},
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
		{"empty_call_room_id", func(p *call.MuteTogglePayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"missing_muted", func(p *call.MuteTogglePayload) { p.Muted = nil }, []string{"muted: required"}},
		{
			name: "all_fields_missing",
			mutate: func(p *call.MuteTogglePayload) {
				p.ProducerID = ""
				p.CallRoomID = ""
				p.Muted = nil
			},
			contains: []string{"producerId: required", "callRoomId: required", "muted: required"},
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
