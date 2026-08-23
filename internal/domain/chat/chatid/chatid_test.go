package chatid

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidate_Valid(t *testing.T) {
	cases := []string{
		strings.Repeat("a", MinLen),
		strings.Repeat("b", MaxLen),
		"01234567890123456789",
	}

	for _, s := range cases {
		assert.NoError(t, Validate(s))
	}
}

func TestValidate_Invalid(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		contains string
	}{
		{"empty", "", "required"},
		{"below_min", strings.Repeat("a", MinLen-1), "below minimum length of 20"},
		{"over_max", strings.Repeat("a", MaxLen+1), "exceeds maximum length of 100"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(tc.input)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
