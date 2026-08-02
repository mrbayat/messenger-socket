package callmutevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callmutevalidator"
	"socket-gateway-service/internal/domain/call"
)

func validPayload() call.MuteProducerPayload {
	return call.MuteProducerPayload{ProducerID: "producer-1", CallRoomID: "room-1"}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callmutevalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.MuteProducerPayload
	}{
		{"baseline", validPayload()},
		{"unicode_ids", call.MuteProducerPayload{ProducerID: "تولید-🎙", CallRoomID: "اتاق-🚀"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := callmutevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.MuteProducerPayload)
		contains []string
	}{
		{"empty_producer_id", func(p *call.MuteProducerPayload) { p.ProducerID = "" }, []string{"producerId: required"}},
		{"empty_call_room_id", func(p *call.MuteProducerPayload) { p.CallRoomID = "" }, []string{"callRoomId: required"}},
		{
			name:     "both_missing",
			mutate:   func(p *call.MuteProducerPayload) { p.ProducerID = ""; p.CallRoomID = "" },
			contains: []string{"producerId: required", "callRoomId: required"},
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
