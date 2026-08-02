package callcreatewebrtcvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callcreatewebrtcvalidator"
	"socket-gateway-service/internal/domain/call"
)

func validPayload() call.CreateWebRtcPayload {
	return call.CreateWebRtcPayload{
		CallRoomID: "room-1",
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
			name: "unicode_room_id",
			payload: func() call.CreateWebRtcPayload {
				p := validPayload()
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
	svc := callcreatewebrtcvalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.CreateWebRtcPayload)
		contains []string
	}{
		{"empty_call_room_id", func(p *call.CreateWebRtcPayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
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
