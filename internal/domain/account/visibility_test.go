package account

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestVisibilityIsKnown(t *testing.T) {
	tests := []struct {
		name string
		in   Visibility
		want bool
	}{
		{name: "everyone", in: VisibilityEveryone, want: true},
		{name: "contacts", in: VisibilityContacts, want: true},
		{name: "nobody", in: VisibilityNobody, want: true},
		{name: "empty_unknown", in: Visibility(""), want: false},
		{name: "arbitrary_unknown", in: Visibility("friends"), want: false},
		{name: "uppercase_unknown", in: Visibility("EVERYONE"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsKnown())
		})
	}
}

func TestVisibilityIsVisible(t *testing.T) {
	tests := []struct {
		name string
		in   Visibility
		want bool
	}{
		{name: "everyone_visible", in: VisibilityEveryone, want: true},
		{name: "contacts_visible", in: VisibilityContacts, want: true},
		{name: "nobody_not_visible", in: VisibilityNobody, want: false},
		{name: "empty_not_visible", in: Visibility(""), want: false},
		{name: "unknown_not_visible", in: Visibility("friends"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsVisible())
		})
	}
}

func TestVisibilityWireConstants(t *testing.T) {
	assert.Equal(t, Visibility("everyone"), VisibilityEveryone)
	assert.Equal(t, Visibility("contacts"), VisibilityContacts)
	assert.Equal(t, Visibility("nobody"), VisibilityNobody)
}
