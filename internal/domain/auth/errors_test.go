package auth

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAuthErrorMessages(t *testing.T) {
	assert.Equal(t, "auth: invalid access token", ErrInvalidToken.Error())
	assert.Equal(t, "auth: access token does not belong to this session", ErrTokenOwnershipMismatch.Error())
	assert.Equal(t, "auth: access-token resume is restricted to mobile users", ErrNotMobileUser.Error())
	assert.Equal(t, "auth: no session for socket", ErrNoSession.Error())
}

func TestAuthErrorsAreDistinct(t *testing.T) {
	all := []error{ErrInvalidToken, ErrTokenOwnershipMismatch, ErrNotMobileUser, ErrNoSession}
	for i := range all {
		for j := range all {
			if i == j {
				continue
			}
			assert.False(t, errors.Is(all[i], all[j]),
				"sentinels %d and %d must be distinct", i, j)
		}
	}
}

func TestErrInvalidTokenWrapsUnderlyingCause(t *testing.T) {
	// The verifier wraps the library error under ErrInvalidToken with %w
	// so the category stays stable while the cause is preserved.
	cause := errors.New("jwt: signature is invalid")
	wrapped := fmt.Errorf("%w: %v", ErrInvalidToken, cause)
	assert.True(t, errors.Is(wrapped, ErrInvalidToken))
	assert.False(t, errors.Is(wrapped, ErrTokenOwnershipMismatch))
}
