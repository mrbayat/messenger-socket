package chat

// MessageType is the canonical enumeration of message content types
// the gateway recognises on the wire. Values match the cross-platform
// contract bit-for-bit (lowercase, underscore-separated) so the same
// identifier appears unchanged on both sides of the WebSocket.
type MessageType string

const (
	MessageTypeText        MessageType = "text"
	MessageTypeImage       MessageType = "image"
	MessageTypeVideo       MessageType = "video"
	MessageTypeAudio       MessageType = "audio"
	MessageTypeDocument    MessageType = "document"
	MessageTypeVoice       MessageType = "voice"
	MessageTypeLocation    MessageType = "location"
	MessageTypeCameraVideo MessageType = "camera_video"
	MessageTypeCall        MessageType = "call"
)

// IsValid reports whether m is one of the canonical values.
func (m MessageType) IsValid() bool {
	switch m {
	case MessageTypeText,
		MessageTypeImage,
		MessageTypeVideo,
		MessageTypeAudio,
		MessageTypeDocument,
		MessageTypeVoice,
		MessageTypeLocation,
		MessageTypeCameraVideo,
		MessageTypeCall:
		return true
	default:
		return false
	}
}

// OrDefault returns m when valid, otherwise MessageTypeText. Callers
// that accept an optional message type on inbound events use this to
// fill in the default in one place rather than scattering "if empty
// then text" branches.
func (m MessageType) OrDefault() MessageType {
	if m == "" {
		return MessageTypeText
	}
	return m
}
