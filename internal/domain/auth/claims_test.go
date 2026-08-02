package auth

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestAccessTokenClaimsHoldsAllFields(t *testing.T) {
	exp := time.Date(2030, 6, 1, 12, 0, 0, 0, time.UTC)
	c := AccessTokenClaims{
		UserID:      "u1",
		DeviceID:    "d1",
		Platform:    "ios",
		Role:        "user.mobile",
		DisplayName: "Alice",
		ExpiresAt:   exp,
	}
	assert.Equal(t, "u1", c.UserID)
	assert.Equal(t, "d1", c.DeviceID)
	assert.Equal(t, "ios", c.Platform)
	assert.Equal(t, "user.mobile", c.Role)
	assert.Equal(t, "Alice", c.DisplayName)
	assert.Equal(t, exp, c.ExpiresAt)
}

func TestAccessTokenClaimsZeroValue(t *testing.T) {
	var c AccessTokenClaims
	assert.Empty(t, c.UserID)
	assert.Empty(t, c.DeviceID)
	assert.True(t, c.ExpiresAt.IsZero())
}
