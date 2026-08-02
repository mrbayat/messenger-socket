package callacceptvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callacceptvalidator"
	"socket-gateway-service/internal/domain/call"
)

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callacceptvalidator.NewService()

	for _, tc := range []struct {
		name    string
		payload call.AcceptCallPayload
	}{
		{"baseline", call.AcceptCallPayload{CallRoomID: "room-1"}},
		{"unicode_room_id", call.AcceptCallPayload{CallRoomID: "اتاق-🚀"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyCallRoomID_ReturnError(t *testing.T) {
	svc := callacceptvalidator.NewService()

	err := svc.Validate(call.AcceptCallPayload{})
	require.Error(t, err)
	assert.ErrorContains(t, err, "callRoomId: required")
}
