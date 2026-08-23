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
		CallRoomID: "room-1",
		Transports: []call.ConnectWebRtcTransportItem{
			{TransportID: "send-1", DtlsParameters: "{\"fingerprints\":[]}"},
			{TransportID: "recv-1", DtlsParameters: "{\"fingerprints\":[]}"},
		},
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callconnectwebrtcvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.ConnectWebRtcPayload
	}{
		{"baseline", validPayload()},
		{"unicode_ids", call.ConnectWebRtcPayload{
			CallRoomID: "اتاق",
			Transports: []call.ConnectWebRtcTransportItem{
				{TransportID: "ارسال", DtlsParameters: "🔑"},
				{TransportID: "دریافت", DtlsParameters: "🔑"},
			},
		}},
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
		{"empty_call_room_id", func(p *call.ConnectWebRtcPayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"empty_transports", func(p *call.ConnectWebRtcPayload) { p.Transports = nil }, []string{"transports: must contain exactly 2 items"}},
		{"one_transport", func(p *call.ConnectWebRtcPayload) {
			p.Transports = p.Transports[:1]
		}, []string{"transports: must contain exactly 2 items"}},
		{"three_transports", func(p *call.ConnectWebRtcPayload) {
			p.Transports = append(p.Transports, call.ConnectWebRtcTransportItem{
				TransportID: "extra", DtlsParameters: "{}",
			})
		}, []string{"transports: must contain exactly 2 items"}},
		{"empty_transport_id", func(p *call.ConnectWebRtcPayload) {
			p.Transports[0].TransportID = ""
		}, []string{"transports[0].transportId: required"}},
		{"empty_dtls_parameters", func(p *call.ConnectWebRtcPayload) {
			p.Transports[1].DtlsParameters = ""
		}, []string{"transports[1].dtlsParameters: required"}},
		{"duplicate_transport_id", func(p *call.ConnectWebRtcPayload) {
			p.Transports[1].TransportID = p.Transports[0].TransportID
		}, []string{"transports[1].transportId: duplicate"}},
		{
			name: "all_fields_missing",
			mutate: func(p *call.ConnectWebRtcPayload) {
				p.CallRoomID = ""
				p.Transports = nil
			},
			contains: []string{"callRoomId: required", "transports: must contain exactly 2 items"},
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
