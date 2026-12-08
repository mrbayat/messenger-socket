package notification

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNotificationTypeConstants(t *testing.T) {
	assert.Equal(t, "chat:direct:new", TypeChatDirectNew)
	assert.Equal(t, "chat:group:new", TypeChatGroupNew)
	assert.Equal(t, "call:incoming", TypeCallIncoming)
	assert.Equal(t, "call:ended", TypeCallEnded)
}

func TestIsSupported(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{name: "chat_direct_new_supported", input: TypeChatDirectNew, want: true},
		{name: "chat_group_new_supported", input: TypeChatGroupNew, want: true},
		{name: "call_incoming_supported", input: TypeCallIncoming, want: true},
		{name: "call_ended_supported", input: TypeCallEnded, want: true},
		{name: "empty_not_supported", input: "", want: false},
		{name: "unknown_not_supported", input: "chat:direct:deleted", want: false},
		{name: "case_sensitive", input: "CHAT:DIRECT:NEW", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsSupported(tt.input))
		})
	}
}
