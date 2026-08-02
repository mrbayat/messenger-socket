package call

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCallErrorsAreDistinctSentinels(t *testing.T) {
	assert.NotNil(t, ErrCallNotFound)
	assert.NotNil(t, ErrNotCallMember)
	assert.NotEqual(t, ErrCallNotFound, ErrNotCallMember)
	assert.False(t, errors.Is(ErrCallNotFound, ErrNotCallMember))
	assert.False(t, errors.Is(ErrNotCallMember, ErrCallNotFound))
}

func TestCallErrorsMatchThroughWrapping(t *testing.T) {
	wrapped := fmt.Errorf("get call: %w", ErrCallNotFound)
	assert.True(t, errors.Is(wrapped, ErrCallNotFound))
	assert.False(t, errors.Is(wrapped, ErrNotCallMember))

	wrappedMember := fmt.Errorf("check member: %w", ErrNotCallMember)
	assert.True(t, errors.Is(wrappedMember, ErrNotCallMember))
}

func TestCallErrorMessages(t *testing.T) {
	assert.Equal(t, "call: call room not found", ErrCallNotFound.Error())
	assert.Equal(t, "call: device is not a call member", ErrNotCallMember.Error())
}
