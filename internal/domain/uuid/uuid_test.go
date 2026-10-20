package uuid

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

const (
	v7Low  = "01920c6a-8b2e-7c3d-9e4f-0a1b2c3d4e5f"
	v7High = "01920c6a-8b2f-7000-8000-000000000000"
	v1     = "c232ab00-9414-11ec-b3c8-9f6bdeced846"
)

func TestIsValidV7(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want bool
	}{
		{"canonical", v7Low, true},
		{"empty", "", false},
		{"uppercase", strings.ToUpper(v7Low), false},
		{"mixed_case", "01920C6A-8b2e-7c3d-9e4f-0a1b2c3d4e5f", false},
		{"urn", "urn:uuid:" + v7Low, false},
		{"braced", "{" + v7Low + "}", false},
		{"unhyphenated", strings.ReplaceAll(v7Low, "-", ""), false},
		{"v4", "8f14e45f-ceea-467f-a8f1-0b2c3d4e5f60", false},
		{"garbage_36", strings.Repeat("z", 36), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsValidV7(tt.in))
		})
	}
}

func TestIsValidV1(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want bool
	}{
		{"canonical", v1, true},
		{"empty", "", false},
		{"uppercase", strings.ToUpper(v1), false},
		{"mixed_case", "C232ab00-9414-11ec-b3c8-9f6bdeced846", false},
		{"urn", "urn:uuid:" + v1, false},
		{"braced", "{" + v1 + "}", false},
		{"unhyphenated", strings.ReplaceAll(v1, "-", ""), false},
		{"v4", "8f14e45f-ceea-467f-a8f1-0b2c3d4e5f60", false},
		{"v7", v7Low, false},
		{"garbage_36", strings.Repeat("z", 36), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsValidV1(tt.in))
		})
	}
}

func TestCompareV7_Canonical(t *testing.T) {
	assert.Equal(t, -1, CompareV7(v7Low, v7High))
	assert.Equal(t, 1, CompareV7(v7High, v7Low))
	assert.Equal(t, 0, CompareV7(v7Low, v7Low))
}

func TestCompareV7_NonCanonicalComparesByValue(t *testing.T) {
	forms := []string{
		strings.ToUpper(v7Low),
		"urn:uuid:" + v7Low,
		"{" + v7Low + "}",
		strings.ReplaceAll(v7Low, "-", ""),
	}
	for _, f := range forms {
		assert.Equalf(t, 0, CompareV7(f, v7Low), "same id in form %q", f)
		assert.Equalf(t, -1, CompareV7(f, v7High), "older id in form %q must stay older", f)
		assert.Equalf(t, 1, CompareV7(v7High, f), "newer cursor must advance past stored %q", f)
	}
}

func TestCompareV7_UnparseableFallsBackToStringOrder(t *testing.T) {
	assert.Equal(t, -1, CompareV7("a", "b"))
	assert.Equal(t, 0, CompareV7("x", "x"))
	assert.Equal(t, -1, CompareV7(v7Low, "garbage"))
}
