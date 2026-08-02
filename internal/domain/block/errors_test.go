package block

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBlockErrorMessages(t *testing.T) {
	assert.Equal(t, "block: empty user id", ErrEmptyUserID.Error())
	assert.Equal(t, "block: empty blocked id", ErrEmptyBlockedID.Error())
}

func TestBlockErrorsAreDistinct(t *testing.T) {
	assert.False(t, errors.Is(ErrEmptyUserID, ErrEmptyBlockedID))
	assert.False(t, errors.Is(ErrEmptyBlockedID, ErrEmptyUserID))
}

func TestBlockErrorsMatchThroughWrapping(t *testing.T) {
	wrapped := fmt.Errorf("block op: %w", ErrEmptyBlockedID)
	assert.True(t, errors.Is(wrapped, ErrEmptyBlockedID))
	assert.False(t, errors.Is(wrapped, ErrEmptyUserID))
}
