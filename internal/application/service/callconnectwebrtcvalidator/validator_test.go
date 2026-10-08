package callconnectwebrtcvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callconnectwebrtcvalidator"
	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomID = "018f1234-5678-7890-abcd-ef1234567890"

func validPayload() call.ConnectWebRtcPayload {
	return call.ConnectWebRtcPayload{
		CallRoomID: validCallRoomID,
		Transports: []call.ConnectWebRtcTransportItem{
			{TransportID: "send-1", DtlsParameters: "{\"fingerprints\":[]}"},
			{TransportID: "recv-1", DtlsParameters: "{\"fingerprints\":[]}"},
		},
	}
}

// Only the canonical lowercase form matches the stored call room key.
func TestUnit_UppercaseCallRoomID_Rejected(t *testing.T) {
	p := validPayload()
	p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := callconnectwebrtcvalidator.NewService().Validate(p)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callconnectwebrtcvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.ConnectWebRtcPayload
	}{
		{"baseline", validPayload()},
		{"padded_whitespace_room_id", func() call.ConnectWebRtcPayload {
			p := validPayload()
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
	svc := callconnectwebrtcvalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.ConnectWebRtcPayload)
		contains []string
	}{
		{"empty_call_room_id", func(p *call.ConnectWebRtcPayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"whitespace_only_call_room_id", func(p *call.ConnectWebRtcPayload) { p.CallRoomID = "   " }, []string{"callRoomId: required"}},
		{"invalid_call_room_id", func(p *call.ConnectWebRtcPayload) { p.CallRoomID = "not-uuid" }, []string{"callRoomId: must be a valid uuidv7"}},
		{"uuid_v4_rejected", func(p *call.ConnectWebRtcPayload) {
			p.CallRoomID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"legacy_opaque_room_id_rejected", func(p *call.ConnectWebRtcPayload) {
			p.CallRoomID = "room-1"
		}, []string{"callRoomId: must be a valid uuidv7"}},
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
		{"whitespace_only_transport_id", func(p *call.ConnectWebRtcPayload) {
			p.Transports[0].TransportID = "   "
		}, []string{"transports[0].transportId: required"}},
		{"empty_dtls_parameters", func(p *call.ConnectWebRtcPayload) {
			p.Transports[1].DtlsParameters = ""
		}, []string{"transports[1].dtlsParameters: required"}},
		{"whitespace_only_dtls_parameters", func(p *call.ConnectWebRtcPayload) {
			p.Transports[1].DtlsParameters = "   "
		}, []string{"transports[1].dtlsParameters: required"}},
		{"duplicate_transport_id", func(p *call.ConnectWebRtcPayload) {
			p.Transports[1].TransportID = p.Transports[0].TransportID
		}, []string{"transports[1].transportId: duplicate"}},
		{"duplicate_transport_id_after_trim", func(p *call.ConnectWebRtcPayload) {
			p.Transports[1].TransportID = "  " + p.Transports[0].TransportID + "  "
		}, []string{"transports[1].transportId: duplicate"}},
		{
			name: "all_fields_missing",
			mutate: func(p *call.ConnectWebRtcPayload) {
				p.CallRoomID = ""
				p.Transports = nil
			},
			contains: []string{"callRoomId: required", "transports: must contain exactly 2 items"},
		},
		{
			name: "invalid_room_id_and_empty_transport",
			mutate: func(p *call.ConnectWebRtcPayload) {
				p.CallRoomID = "room-1"
				p.Transports[0].TransportID = ""
			},
			contains: []string{"callRoomId: must be a valid uuidv7", "transports[0].transportId: required"},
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
