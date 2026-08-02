package callrejectvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callrejectvalidator"
	"socket-gateway-service/internal/domain/call"
)

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callrejectvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.RejectCallPayload
	}{
		{"baseline", call.RejectCallPayload{CallRoomID: "room-1"}},
		{"unicode_room_id", call.RejectCallPayload{CallRoomID: "اتاق-🚀"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyCallRoomID_ReturnError(t *testing.T) {
	svc := callrejectvalidator.NewService()

	err := svc.Validate(call.RejectCallPayload{})
	require.Error(t, err)
	assert.ErrorContains(t, err, "callRoomId: required")
}
