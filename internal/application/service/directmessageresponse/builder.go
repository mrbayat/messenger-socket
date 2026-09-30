// Package directmessageresponse is the application-layer assembler
// for the DIRECT_MESSAGE_SEND success acknowledgment. It composes
// one small primitive (MessageIDGenerator) into the envelope the
// handler emits back to the originating socket.
//
// Onion: depends only on the domain (directmessage interfaces +
// DTOs, event-name constants). The UUID library lives behind the
// infrastructure-side MessageIDGenerator implementation; this
// package never imports it directly.
package directmessageresponse

import (
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
)

// Service implements directmessage.DirectMessageSendResponseBuilder.
// Stateless once constructed; safe for concurrent use.
type Service struct {
	ids directmessage.MessageIDGenerator
}

// NewService wires the builder from its single dependency.
func NewService(ids directmessage.MessageIDGenerator) *Service {
	return &Service{ids: ids}
}

// Build assembles the success-path envelope from the validated
// inbound payload. Generates the messageId EXACTLY ONCE per call —
// the handler must call this method once per request and reuse the
// returned envelope for the single emit.
//
// Field-mapping invariants (also documented on
// DirectMessageSendResponseData):
//   - Data.MessageID       ← s.ids.NewMessageID()  (server's UUIDv7)
//   - Data.ClientMessageID ← p.MessageID           (client's original)
//   - Data.ChatID          ← p.ChatID              (passthrough)
//   - Data.CanSeen         ← true                  (the handler clears it on block)
func (s *Service) Build(p directmessage.DirectChatMessagePayload) directmessage.DirectMessageSendResponseEnvelope {
	return directmessage.DirectMessageSendResponseEnvelope{
		Event:  event.DirectMessageSendResponse,
		Status: directmessage.StatusSuccess,
		Data: directmessage.DirectMessageSendResponseData{
			ChatID:          p.ChatID,
			MessageID:       s.ids.NewMessageID(),
			ClientMessageID: p.MessageID,
			CanSeen:         true,
		},
	}
}

// Compile-time assertion.
var _ directmessage.DirectMessageSendResponseBuilder = (*Service)(nil)
