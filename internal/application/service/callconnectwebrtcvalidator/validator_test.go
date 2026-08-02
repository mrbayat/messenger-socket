package callconnectwebrtcvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callconnectwebrtcvalidator"
	"socket-gateway-service/internal/domain/call"
)

func validPayload() call.ConnectWebRtcPayload {
	return call.ConnectWebRtcPayload{
		TransportID:    "transport-1",
		CallRoomID:     "room-1",
		DtlsParameters: "{\"fingerprints\":[]}",
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callconnectwebrtcvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.ConnectWebRtcPayload
	}{
		{"baseline", validPayload()},
		{"unicode_ids", call.ConnectWebRtcPayload{TransportID: "حمل", CallRoomID: "اتاق", DtlsParameters: "🔑"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := callconnectwebrtcvalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.ConnectWebRtcPayload)
		contains []string
	}{
		{"empty_transport_id", func(p *call.ConnectWebRtcPayload) { p.TransportID = "" }, []string{"transportId: required"}},
		{"empty_call_room_id", func(p *call.ConnectWebRtcPayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"empty_dtls_parameters", func(p *call.ConnectWebRtcPayload) { p.DtlsParameters = "" }, []string{"dtlsParameters: required"}},
		{
			name: "all_fields_missing",
			mutate: func(p *call.ConnectWebRtcPayload) {
				p.TransportID = ""
				p.CallRoomID = ""
				p.DtlsParameters = ""
			},
			contains: []string{"transportId: required", "callRoomId: required", "dtlsParameters: required"},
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
