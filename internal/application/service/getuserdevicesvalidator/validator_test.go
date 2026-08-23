package getuserdevicesvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/getuserdevicesvalidator"
)

const validUserID = "018f1234-5678-7890-abcd-ef1234567890"

func TestValidate_Valid(t *testing.T) {
	svc := getuserdevicesvalidator.NewService()
	require.NoError(t, svc.Validate(validUserID))
	require.NoError(t, svc.Validate("  "+validUserID+"  "))
}

func TestValidate_Invalid(t *testing.T) {
	svc := getuserdevicesvalidator.NewService()

	cases := []struct {
		name     string
		userID   string
		contains string
	}{
		{"empty", "", "userId: required"},
		{"whitespace", "   ", "userId: required"},
		{"invalid_uuid", "not-uuid", "userId: must be a valid uuidv7"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.userID)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
