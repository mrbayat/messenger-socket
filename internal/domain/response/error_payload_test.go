package response

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestErrorPayloadConstants(t *testing.T) {
	tests := []struct {
		name    string
		payload ErrorPayload
		code    string
		message string
	}{
		{name: "bad_request", payload: ErrBadRequest, code: "BAD_REQUEST", message: "The request was invalid."},
		{name: "access_denied", payload: ErrAccessDenied, code: "ACCESS_DENIED", message: "You do not have permission to perform this action."},
		{name: "internal", payload: ErrInternalServerError, code: "INTERNAL_SERVER_ERROR", message: "An unexpected error occurred."},
		{name: "not_found", payload: ErrNotFound, code: "NOT_FOUND", message: "The requested event is not registered."},
		{name: "token_expired", payload: ErrAccessTokenExpired, code: "ACCESS_TOKEN_EXPIRED", message: "Your access token has expired."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.code, tt.payload.Code)
			assert.Equal(t, tt.message, tt.payload.Message)
			assert.Nil(t, tt.payload.Details, "standard errors carry no details")
		})
	}
}

func TestErrorPayloadJSONOmitsNilDetails(t *testing.T) {
	raw, err := json.Marshal(ErrBadRequest)
	require.NoError(t, err)
	s := string(raw)
	assert.Contains(t, s, `"code":"BAD_REQUEST"`)
	assert.Contains(t, s, `"message":"The request was invalid."`)
	assert.NotContains(t, s, "details")
}

func TestErrorPayloadJSONEmitsDetailsWhenPresent(t *testing.T) {
	p := ErrorPayload{Code: "X", Message: "m", Details: map[string]any{"field": "email"}}
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"details"`)
}
