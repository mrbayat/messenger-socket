// Package directmessageresponse is the application-layer assembler
// for the DIRECT_MESSAGE_SEND success acknowledgment. It maps the
// validated payload and the server messageId (fixed per
// (sender, clientMessageId) by directmessageid) into the envelope the
// handler emits back to the originating socket.
//
// Onion: depends only on the domain (directmessage DTOs, event-name
// constants).
package directmessageresponse

import (
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
)

// Service implements directmessage.DirectMessageSendResponseBuilder.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService returns the builder.
func NewService() *Service {
	return &Service{}
}

// Build assembles the success-path envelope from the validated
// inbound payload and the server messageId the caller already fixed
// for this send. It generates nothing, so a resend that gets the same
// messageID gets the same envelope.
//
// Field-mapping invariants (also documented on
// DirectMessageSendResponseData):
//   - Data.MessageID       ← messageID     (server's UUIDv7)
//   - Data.ClientMessageID ← p.MessageID   (client's original)
//   - Data.ChatID          ← p.ChatID      (passthrough)
//   - Data.CanSeen         ← true          (the handler clears it on block)
func (s *Service) Build(p directmessage.DirectChatMessagePayload, messageID string) directmessage.DirectMessageSendResponseEnvelope {
	return directmessage.DirectMessageSendResponseEnvelope{
		Event:  event.DirectMessageSendResponse,
		Status: directmessage.StatusSuccess,
		Data: directmessage.DirectMessageSendResponseData{
			ChatID:          p.ChatID,
			MessageID:       messageID,
			ClientMessageID: p.MessageID,
			CanSeen:         true,
		},
	}
}

// Compile-time assertion.
var _ directmessage.DirectMessageSendResponseBuilder = (*Service)(nil)
