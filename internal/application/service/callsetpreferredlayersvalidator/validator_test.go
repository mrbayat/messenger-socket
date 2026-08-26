package callsetpreferredlayersvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callsetpreferredlayersvalidator"
	"socket-gateway-service/internal/domain/call"
)

func int32Ptr(v int32) *int32 { return &v }

func validPayload() call.SetPreferredLayersPayload {
	return call.SetPreferredLayersPayload{
		CallRoomID:   "room-1",
		ConsumerID:   "consumer-1",
		SpatialLayer: int32Ptr(1),
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callsetpreferredlayersvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.SetPreferredLayersPayload
	}{
		{"baseline", validPayload()},
		{"spatial_layer_zero", call.SetPreferredLayersPayload{
			CallRoomID: "room-1", ConsumerID: "consumer-1", SpatialLayer: int32Ptr(0),
		}},
		{"with_temporal_layer_zero", call.SetPreferredLayersPayload{
			CallRoomID: "room-1", ConsumerID: "consumer-1",
			SpatialLayer: int32Ptr(1), TemporalLayer: int32Ptr(0),
		}},
		{"with_temporal_layer", call.SetPreferredLayersPayload{
			CallRoomID: "room-1", ConsumerID: "consumer-1",
			SpatialLayer: int32Ptr(2), TemporalLayer: int32Ptr(1),
		}},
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
		{"empty_consumer_id", func(p *call.SetPreferredLayersPayload) { p.ConsumerID = "" }, []string{"consumerId: required"}},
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
