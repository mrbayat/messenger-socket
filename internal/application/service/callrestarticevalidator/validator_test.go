package callrestarticevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callrestarticevalidator"
	"socket-gateway-service/internal/domain/call"
)

const validCallRoomID = "018f1234-5678-7890-abcd-ef1234567890"

func validPayload() call.RestartIcePayload {
	return call.RestartIcePayload{
		CallRoomID:  validCallRoomID,
		TransportID: "transport-1",
	}
}

// Only the canonical lowercase form matches the stored call room key.
func TestUnit_UppercaseCallRoomID_Rejected(t *testing.T) {
	p := validPayload()
	p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := callrestarticevalidator.NewService().Validate(p)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callrestarticevalidator.NewService()

	cases := []struct {
		name    string
		payload call.RestartIcePayload
	}{
		{"baseline", validPayload()},
		{
			name: "padded_whitespace",
			payload: func() call.RestartIcePayload {
				p := validPayload()
				p.CallRoomID = "  " + validCallRoomID + "  "
				p.TransportID = "  transport-1  "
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
	svc := callrestarticevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.RestartIcePayload)
		contains []string
	}{
		{"empty_call_room_id", func(p *call.RestartIcePayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"whitespace_only_call_room_id", func(p *call.RestartIcePayload) { p.CallRoomID = "   " }, []string{"callRoomId: required"}},
		{"invalid_call_room_id", func(p *call.RestartIcePayload) { p.CallRoomID = "not-uuid" }, []string{"callRoomId: must be a valid uuidv7"}},
		{"uuid_v4_rejected", func(p *call.RestartIcePayload) {
			p.CallRoomID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"empty_transport_id", func(p *call.RestartIcePayload) { p.TransportID = "" }, []string{"transportId: required"}},
		{"whitespace_only_transport_id", func(p *call.RestartIcePayload) { p.TransportID = "   " }, []string{"transportId: required"}},
		{
			name: "both_invalid",
			mutate: func(p *call.RestartIcePayload) {
				p.CallRoomID = ""
				p.TransportID = ""
			},
			contains: []string{"callRoomId: required", "transportId: required"},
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
