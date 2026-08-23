package userpresencecontactsvalidator_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/userpresencecontactsvalidator"
)

const validUserID = "018f1234-5678-7890-abcd-ef1234567890"

func uuidv7(t *testing.T) string {
	t.Helper()
	id, err := uuid.NewV7()
	require.NoError(t, err)
	return id.String()
}

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	svc := userpresencecontactsvalidator.NewService()
	err := svc.Validate(userpresencecontactsvalidator.Payload{
		UserIDs: []string{validUserID},
	})
	assert.NoError(t, err)
}

func TestUnit_EmptyOrNilUserIDs_ReturnError(t *testing.T) {
	svc := userpresencecontactsvalidator.NewService()

	for _, tc := range []struct {
		name string
		p    userpresencecontactsvalidator.Payload
	}{
		{"nil", userpresencecontactsvalidator.Payload{}},
		{"empty", userpresencecontactsvalidator.Payload{UserIDs: []string{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.p)
			require.Error(t, err)
			assert.ErrorContains(t, err, "userIds: required and must be a non-empty array")
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := userpresencecontactsvalidator.NewService()

	overMax := make([]string, userpresencecontactsvalidator.MaxUserIDs+1)
	for i := range overMax {
		overMax[i] = validUserID
	}

	cases := []struct {
		name     string
		payload  userpresencecontactsvalidator.Payload
		contains []string
	}{
		{
			name:     "over_max_items",
			payload:  userpresencecontactsvalidator.Payload{UserIDs: overMax},
			contains: []string{"userIds: count exceeds maximum of 20"},
		},
		{
			name:     "invalid_user_id",
			payload:  userpresencecontactsvalidator.Payload{UserIDs: []string{"not-uuid"}},
			contains: []string{"userIds[0]: must be a valid uuidv7"},
		},
		{
			name:     "empty_user_id_entry",
			payload:  userpresencecontactsvalidator.Payload{UserIDs: []string{""}},
			contains: []string{"userIds[0]: required"},
		},
		{
			name: "over_cap_and_invalid_together",
			payload: func() userpresencecontactsvalidator.Payload {
				p := overMax
				p[1] = ""
				return userpresencecontactsvalidator.Payload{UserIDs: p}
			}(),
			contains: []string{
				"userIds: count exceeds maximum of 20",
				"userIds[1]: required",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.payload)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_MaxBoundary_ReturnNil(t *testing.T) {
	svc := userpresencecontactsvalidator.NewService()
	ids := make([]string, userpresencecontactsvalidator.MaxUserIDs)
	for i := range ids {
		ids[i] = uuidv7(t)
	}
	assert.NoError(t, svc.Validate(userpresencecontactsvalidator.Payload{UserIDs: ids}))
}
