package chatleave

import "socket-gateway-service/internal/domain/chat"

// Request is the CHAT_LEAVE use case's strongly-typed input. The
// Socket.IO handler decodes the inbound JSON payload into this shape;
// the use case Validates it before any I/O.
//
// JSON tags use camelCase to match the cross-platform contract. The
// chatId identifies the membership being torn down; receiverId and
// chatType mirror the CHAT_JOIN payload's fields (same types/tags) and
// feed the presence-subscription teardown (the user / device come from
// the authenticated session). receiverId/chatType are optional on the
// wire — older clients that omit them keep the prior CHAT_LEAVE
// behaviour (the presence SREM is simply skipped when receiverId is
// absent).
type Request struct {
	ChatID     string        `json:"chatId"`
	ReceiverID string        `json:"receiverId"`
	ChatType   chat.ChatType `json:"chatType"`
}

// Validate enforces the inbound shape. Returns chat-domain error
// sentinels so handlers / callers branch via errors.Is.
func (r Request) Validate() error {
	if r.ChatID == "" {
		return chat.ErrEmptyChatID
	}
	return nil
}
