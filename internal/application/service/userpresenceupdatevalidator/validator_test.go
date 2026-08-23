package userpresenceupdatevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/userpresenceupdatevalidator"
)

const validUserID = "018f1234-5678-7890-abcd-ef1234567890"

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	svc := userpresenceupdatevalidator.NewService()
	err := svc.Validate(userpresenceupdatevalidator.Payload{UserID: validUserID})
	assert.NoError(t, err)
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := userpresenceupdatevalidator.NewService()

	cases := []struct {
		name     string
		payload  userpresenceupdatevalidator.Payload
		contains string
	}{
		{
			name:     "missing_user_id",
			payload:  userpresenceupdatevalidator.Payload{},
			contains: "userId: required",
		},
		{
			name:     "invalid_user_id",
			payload:  userpresenceupdatevalidator.Payload{UserID: "not-uuid"},
			contains: "userId: must be a valid uuidv7",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.payload)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
