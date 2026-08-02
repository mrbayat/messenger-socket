package response

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStatusTypeConstants(t *testing.T) {
	assert.Equal(t, StatusType("success"), StatusSuccess)
	assert.Equal(t, StatusType("error"), StatusError)
	assert.Equal(t, StatusType("warning"), StatusWarning)
	assert.Equal(t, StatusType("info"), StatusInfo)
}

func TestStatusTypesAreDistinct(t *testing.T) {
	all := []StatusType{StatusSuccess, StatusError, StatusWarning, StatusInfo}
	seen := make(map[StatusType]struct{}, len(all))
	for _, s := range all {
		_, dup := seen[s]
		assert.False(t, dup, "duplicate status value: %s", s)
		seen[s] = struct{}{}
	}
}
