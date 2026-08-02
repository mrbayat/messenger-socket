package contact

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestContactErrorMessages(t *testing.T) {
	assert.Equal(t, "contact: empty user id", ErrEmptyUserID.Error())
	assert.Equal(t, "contact: empty target user id", ErrEmptyTargetUserID.Error())
	assert.Equal(t, "contact: invalid contact type", ErrInvalidContactType.Error())
}

func TestContactErrorsAreDistinct(t *testing.T) {
	all := []error{ErrEmptyUserID, ErrEmptyTargetUserID, ErrInvalidContactType}
	for i := range all {
		for j := range all {
			if i == j {
				continue
			}
			assert.False(t, errors.Is(all[i], all[j]))
		}
	}
}

func TestContactErrorsMatchThroughWrapping(t *testing.T) {
	wrapped := fmt.Errorf("contact op: %w", ErrEmptyTargetUserID)
	assert.True(t, errors.Is(wrapped, ErrEmptyTargetUserID))
	assert.False(t, errors.Is(wrapped, ErrEmptyUserID))
}
