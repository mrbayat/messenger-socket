package presence

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPresenceErrorMessages(t *testing.T) {
	assert.Equal(t, "presence: empty user id", ErrEmptyUserID.Error())
}

func TestPresenceErrorsMatchThroughWrapping(t *testing.T) {
	wrapped := fmt.Errorf("presence op: %w", ErrEmptyUserID)
	assert.True(t, errors.Is(wrapped, ErrEmptyUserID))
}
