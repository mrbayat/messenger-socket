package call_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomIDSetPreferredLayers = "018f1234-5678-7890-abcd-ef1234567890"

func int32PtrSetPreferredLayers(v int32) *int32 { return &v }

func validPayloadSetPreferredLayers() call.SetPreferredLayersPayload {
	return call.SetPreferredLayersPayload{
		CallRoomID:   validCallRoomIDSetPreferredLayers,
		ConsumerID:   "consumer-1",
		SpatialLayer: int32PtrSetPreferredLayers(1),
	}
}

// Only the canonical lowercase form matches the stored call room key.
func TestSetPreferredLayers_Unit_UppercaseCallRoomID_Rejected(t *testing.T) {
	p := validPayloadSetPreferredLayers()
	p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := p.Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestSetPreferredLayers_Unit_ValidPayloads_ReturnNil(t *testing.T) {

	for _, tc := range []struct {
		name    string
		payload call.SetPreferredLayersPayload
	}{
		{"baseline", validPayloadSetPreferredLayers()},
		{"spatial_layer_zero", func() call.SetPreferredLayersPayload {
			p := validPayloadSetPreferredLayers()
			p.SpatialLayer = int32PtrSetPreferredLayers(0)
			return p
		}()},
		{"with_temporal_layer_zero", func() call.SetPreferredLayersPayload {
			p := validPayloadSetPreferredLayers()
			p.TemporalLayer = int32PtrSetPreferredLayers(0)
			return p
		}()},
		{"with_temporal_layer", func() call.SetPreferredLayersPayload {
			p := validPayloadSetPreferredLayers()
			p.SpatialLayer = int32PtrSetPreferredLayers(2)
			p.TemporalLayer = int32PtrSetPreferredLayers(1)
			return p
		}()},
		{"padded_whitespace_room_id", func() call.SetPreferredLayersPayload {
			p := validPayloadSetPreferredLayers()
			p.CallRoomID = "  " + validCallRoomIDSetPreferredLayers + "  "
			return p
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, tc.payload.Validate())
		})
	}
}

func TestSetPreferredLayers_Unit_InvalidPayloads_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		mutate   func(*call.SetPreferredLayersPayload)
		contains []string
	}{
		{"empty_call_room_id", func(p *call.SetPreferredLayersPayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{"whitespace_only_call_room_id", func(p *call.SetPreferredLayersPayload) { p.CallRoomID = "   " }, []string{"callRoomId: required"}},
		{"invalid_call_room_id", func(p *call.SetPreferredLayersPayload) { p.CallRoomID = "not-uuid" }, []string{"callRoomId: must be a valid uuidv7"}},
		{"uuid_v4_rejected", func(p *call.SetPreferredLayersPayload) {
			p.CallRoomID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"legacy_opaque_room_id_rejected", func(p *call.SetPreferredLayersPayload) {
			p.CallRoomID = "room-1"
		}, []string{"callRoomId: must be a valid uuidv7"}},
		{"empty_consumer_id", func(p *call.SetPreferredLayersPayload) { p.ConsumerID = "" }, []string{"consumerId: required"}},
		{"whitespace_only_consumer_id", func(p *call.SetPreferredLayersPayload) { p.ConsumerID = "   " }, []string{"consumerId: required"}},
		{"missing_spatial_layer", func(p *call.SetPreferredLayersPayload) { p.SpatialLayer = nil }, []string{"spatialLayer: required"}},
		{
			name: "all_required_missing",
			mutate: func(p *call.SetPreferredLayersPayload) {
				p.CallRoomID = ""
				p.ConsumerID = ""
				p.SpatialLayer = nil
			},
			contains: []string{"callRoomId: required", "consumerId: required", "spatialLayer: required"},
		},
		{
			name: "invalid_room_id_and_empty_consumer",
			mutate: func(p *call.SetPreferredLayersPayload) {
				p.CallRoomID = "room-1"
				p.ConsumerID = ""
			},
			contains: []string{"callRoomId: must be a valid uuidv7", "consumerId: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayloadSetPreferredLayers()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
