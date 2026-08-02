package presence

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPresenceErrorMessages(t *testing.T) {
	assert.Equal(t, "presence: empty user id", ErrEmptyUserID.Error())
	assert.Equal(t, "presence: empty chat id", ErrEmptyChatID.Error())
}

func TestPresenceErrorsAreDistinct(t *testing.T) {
	assert.False(t, errors.Is(ErrEmptyUserID, ErrEmptyChatID))
	assert.False(t, errors.Is(ErrEmptyChatID, ErrEmptyUserID))
}

func TestPresenceErrorsMatchThroughWrapping(t *testing.T) {
	wrapped := fmt.Errorf("presence op: %w", ErrEmptyUserID)
	assert.True(t, errors.Is(wrapped, ErrEmptyUserID))
	assert.False(t, errors.Is(wrapped, ErrEmptyChatID))
}
