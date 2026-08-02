package chat

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestChatTypeIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   ChatType
		want bool
	}{
		{name: "direct", in: ChatTypeDirect, want: true},
		{name: "group", in: ChatTypeGroup, want: true},
		{name: "channel", in: ChatTypeChannel, want: true},
		{name: "empty_invalid", in: ChatType(""), want: false},
		{name: "lowercase_invalid", in: ChatType("direct"), want: false},
		{name: "unknown_invalid", in: ChatType("BROADCAST"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestChatTypeWireConstants(t *testing.T) {
	assert.Equal(t, ChatType("DIRECT"), ChatTypeDirect)
	assert.Equal(t, ChatType("GROUP"), ChatTypeGroup)
	assert.Equal(t, ChatType("CHANNEL"), ChatTypeChannel)
}
