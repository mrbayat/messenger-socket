package callconsumevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callconsumevalidator"
	"socket-gateway-service/internal/domain/call"
)

func validPayload() call.ConsumePayload {
	return call.ConsumePayload{
		ProducerID:      "producer-1",
		CallRoomID:      "room-1",
		RtpCapabilities: "{\"codecs\":[]}",
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callconsumevalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.ConsumePayload
	}{
		{"baseline", validPayload()},
		{"unicode_ids", call.ConsumePayload{ProducerID: "تولید", CallRoomID: "اتاق", RtpCapabilities: "🎛"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := callconsumevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.ConsumePayload)
		contains []string
	}{
		{"empty_producer_id", func(p *call.ConsumePayload) { p.ProducerID = "" }, []string{"producerId: required"}},
		{"empty_call_room_id", func(p *call.ConsumePayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"empty_rtp_capabilities", func(p *call.ConsumePayload) { p.RtpCapabilities = "" }, []string{"rtpCapabilities: required"}},
		{
			name: "all_fields_missing",
			mutate: func(p *call.ConsumePayload) {
				p.ProducerID = ""
				p.CallRoomID = ""
				p.RtpCapabilities = ""
			},
			contains: []string{"producerId: required", "callRoomId: required", "rtpCapabilities: required"},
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
