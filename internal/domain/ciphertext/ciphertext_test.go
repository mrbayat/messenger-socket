package ciphertext

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidate_Valid(t *testing.T) {
	raw := make([]byte, (MaxLen/4)*3)
	ct := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(ct), MaxLen)

	cases := []string{
		"YQ==",
		"YWJj",
		ct,
	}

	for _, s := range cases {
		assert.NoError(t, Validate(s))
	}
}

func TestValidate_Invalid(t *testing.T) {
	overMax := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", MaxLen)))

	cases := []struct {
		name     string
		input    string
		contains string
	}{
		{"empty", "", "required"},
		{"invalid_base64", "@@@", "invalid-base64"},
		{"over_max_length", overMax, "exceeds maximum length of 65536"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(tc.input)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
