package syncdevicebootstrapbatch

import "socket-gateway-service/internal/domain/chat"

// directRules is the contract of a DIRECT (one-to-one) conversation.
// It is also what a conversation without chatType is held to.
var directRules = chatRules{
	// The peer is part of the conversation's identity on web.
	receiverUserID:        required,
	receiverUnreadMessage: required,

	messageID: uuidV7IDs,
	// A word: text, image, video, audio, document, voice, location,
	// camera_video, call.
	messageType: func(v string) bool { return chat.MessageType(v).IsValid() },
	// GROUP-only field: ignored and stripped here, never an error.
	systemPayload: systemPayloadNotProcessed,
}
