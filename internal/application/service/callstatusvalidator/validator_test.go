package callstatusvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callstatusvalidator"
	"socket-gateway-service/internal/domain/call"
)

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callstatusvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.CallStatusPayload
	}{
		{"baseline", call.CallStatusPayload{CallRoomID: "room-1"}},
		{"unicode_room_id", call.CallStatusPayload{CallRoomID: "اتاق-🚀"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyCallRoomID_ReturnError(t *testing.T) {
	svc := callstatusvalidator.NewService()

	err := svc.Validate(call.CallStatusPayload{})
	require.Error(t, err)
	assert.ErrorContains(t, err, "callRoomId: required")
}
