package calljoinvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/calljoinvalidator"
	"socket-gateway-service/internal/domain/call"
)

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := calljoinvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.JoinCallPayload
	}{
		{"baseline", call.JoinCallPayload{CallRoomID: "room-1"}},
		{"unicode_room_id", call.JoinCallPayload{CallRoomID: "اتاق-🚀"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyCallRoomID_ReturnError(t *testing.T) {
	svc := calljoinvalidator.NewService()

	err := svc.Validate(call.JoinCallPayload{})
	require.Error(t, err)
	assert.ErrorContains(t, err, "callRoomId: required")
}
