package contact

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestContactTypeIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   ContactType
		want bool
	}{
		{name: "all", in: ContactTypeAll, want: true},
		{name: "outgoing", in: ContactTypeOutgoing, want: true},
		{name: "empty_invalid", in: ContactType(""), want: false},
		{name: "incoming_not_yet_supported", in: ContactType("incoming"), want: false},
		{name: "uppercase_invalid", in: ContactType("ALL"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestContactTypeWireConstants(t *testing.T) {
	assert.Equal(t, ContactType("all"), ContactTypeAll)
	assert.Equal(t, ContactType("outgoing"), ContactTypeOutgoing)
}
