package callsetpreferredlayersvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callsetpreferredlayersvalidator"
	"socket-gateway-service/internal/domain/call"
)

// Canonical UUIDv7 (version nibble 7, RFC 4122 variant). Matches the
// server-side NewCallRoomID generator's hyphenated 8-4-4-4-12 form.
const validCallRoomID = "018f1234-5678-7890-abcd-ef1234567890"

func int32Ptr(v int32) *int32 { return &v }

func validPayload() call.SetPreferredLayersPayload {
	return call.SetPreferredLayersPayload{
		CallRoomID:   validCallRoomID,
		ConsumerID:   "consumer-1",
		SpatialLayer: int32Ptr(1),
	}
}

// Only the canonical lowercase form matches the stored call room key.
func TestUnit_UppercaseCallRoomID_Rejected(t *testing.T) {
	p := validPayload()
	p.CallRoomID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := callsetpreferredlayersvalidator.NewService().Validate(p)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "callRoomId")
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callsetpreferredlayersvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.SetPreferredLayersPayload
	}{
		{"baseline", validPayload()},
		{"spatial_layer_zero", func() call.SetPreferredLayersPayload {
			p := validPayload()
			p.SpatialLayer = int32Ptr(0)
			return p
		}()},
		{"with_temporal_layer_zero", func() call.SetPreferredLayersPayload {
			p := validPayload()
			p.TemporalLayer = int32Ptr(0)
			return p
		}()},
		{"with_temporal_layer", func() call.SetPreferredLayersPayload {
			p := validPayload()
			p.SpatialLayer = int32Ptr(2)
			p.TemporalLayer = int32Ptr(1)
			return p
		}()},
		{"padded_whitespace_room_id", func() call.SetPreferredLayersPayload {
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
	svc := callsetpreferredlayersvalidator.NewService()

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
