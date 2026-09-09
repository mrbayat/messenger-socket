package chat

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMessageTypeIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   MessageType
		want bool
	}{
		{name: "text", in: MessageTypeText, want: true},
		{name: "image", in: MessageTypeImage, want: true},
		{name: "video", in: MessageTypeVideo, want: true},
		{name: "audio", in: MessageTypeAudio, want: true},
		{name: "document", in: MessageTypeDocument, want: true},
		{name: "voice", in: MessageTypeVoice, want: true},
		{name: "location", in: MessageTypeLocation, want: true},
		{name: "camera_video", in: MessageTypeCameraVideo, want: true},
		{name: "call", in: MessageTypeCall, want: true},
		{name: "empty_invalid", in: MessageType(""), want: false},
		{name: "unknown_invalid", in: MessageType("sticker"), want: false},
		{name: "uppercase_invalid", in: MessageType("TEXT"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestMessageTypeOrDefault(t *testing.T) {
	tests := []struct {
		name string
		in   MessageType
		want MessageType
	}{
		{name: "empty_becomes_text", in: MessageType(""), want: MessageTypeText},
		{name: "valid_preserved", in: MessageTypeImage, want: MessageTypeImage},
		{name: "unknown_nonempty_preserved", in: MessageType("sticker"), want: MessageType("sticker")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.OrDefault())
		})
	}
}

func TestMessageTypeWireConstants(t *testing.T) {
	assert.Equal(t, MessageType("text"), MessageTypeText)
	assert.Equal(t, MessageType("image"), MessageTypeImage)
	assert.Equal(t, MessageType("camera_video"), MessageTypeCameraVideo)
	assert.Equal(t, MessageType("call"), MessageTypeCall)
}
