package chat

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMessageStatusIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   MessageStatus
		want bool
	}{
		{name: "sent", in: MessageStatusSent, want: true},
		{name: "delivered", in: MessageStatusDelivered, want: true},
		{name: "read", in: MessageStatusRead, want: true},
		{name: "empty_invalid", in: MessageStatus(""), want: false},
		{name: "unknown_invalid", in: MessageStatus("SEEN"), want: false},
		{name: "lowercase_invalid", in: MessageStatus("read"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestMessageStatusWireConstants(t *testing.T) {
	assert.Equal(t, MessageStatus("SENT"), MessageStatusSent)
	assert.Equal(t, MessageStatus("DELIVERED"), MessageStatusDelivered)
	assert.Equal(t, MessageStatus("READ"), MessageStatusRead)
}
