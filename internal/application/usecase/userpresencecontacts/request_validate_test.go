package userpresencecontacts_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/usecase/userpresencecontacts"
)

const validUserID = "018f1234-5678-7890-abcd-ef1234567890"

func uuidv7(t *testing.T) string {
	t.Helper()
	id, err := uuid.NewV7()
	require.NoError(t, err)
	return id.String()
}

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	err := (userpresencecontacts.Request{
		UserIDs: []string{validUserID},
	}).Validate()
	assert.NoError(t, err)
}

func TestUnit_EmptyOrNilUserIDs_ReturnError(t *testing.T) {

	for _, tc := range []struct {
		name string
		p    userpresencecontacts.Request
	}{
		{"nil", userpresencecontacts.Request{}},
		{"empty", userpresencecontacts.Request{UserIDs: []string{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.p.Validate()
			require.Error(t, err)
			assert.ErrorContains(t, err, "userIds: required and must be a non-empty array")
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {

	overMax := make([]string, userpresencecontacts.MaxUserIDs+1)
	for i := range overMax {
		overMax[i] = validUserID
	}

	cases := []struct {
		name     string
		payload  userpresencecontacts.Request
		contains []string
	}{
		{
			name:     "over_max_items",
			payload:  userpresencecontacts.Request{UserIDs: overMax},
			contains: []string{"userIds: count exceeds maximum of 20"},
		},
		{
			name:     "invalid_user_id",
			payload:  userpresencecontacts.Request{UserIDs: []string{"not-uuid"}},
			contains: []string{"userIds[0]: must be a valid uuidv7"},
		},
		{
			name:     "empty_user_id_entry",
			payload:  userpresencecontacts.Request{UserIDs: []string{""}},
			contains: []string{"userIds[0]: required"},
		},
		{
			name: "over_cap_and_invalid_together",
			payload: func() userpresencecontacts.Request {
				p := overMax
				p[1] = ""
				return userpresencecontacts.Request{UserIDs: p}
			}(),
			contains: []string{
				"userIds: count exceeds maximum of 20",
				"userIds[1]: required",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.payload.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_MaxBoundary_ReturnNil(t *testing.T) {
	ids := make([]string, userpresencecontacts.MaxUserIDs)
	for i := range ids {
		ids[i] = uuidv7(t)
	}
	assert.NoError(t, (userpresencecontacts.Request{UserIDs: ids}).Validate())
}
