package callproducevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callproducevalidator"
	"socket-gateway-service/internal/domain/call"
)

func validPayload() call.ProducePayload {
	return call.ProducePayload{
		TransportID:   "transport-1",
		CallRoomID:    "room-1",
		Kind:          call.MediaKindAudio,
		RtpParameters: "{\"codecs\":[]}",
	}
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
			name: "unicode_ids",
			payload: func() call.ProducePayload {
				p := validPayload()
				p.TransportID = "حمل-🚚"
				p.CallRoomID = "اتاق-🚀"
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
		{"empty_call_room_id", func(p *call.ProducePayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"empty_kind", func(p *call.ProducePayload) { p.Kind = "" }, []string{"kind: required"}},
		{"invalid_kind_enum", func(p *call.ProducePayload) { p.Kind = "hologram" }, []string{"kind: invalid-enum"}},
		{"uppercase_kind_is_invalid_enum", func(p *call.ProducePayload) { p.Kind = "AUDIO" }, []string{"kind: invalid-enum"}},
		{"empty_rtp_parameters", func(p *call.ProducePayload) { p.RtpParameters = "" }, []string{"rtpParameters: required"}},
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
