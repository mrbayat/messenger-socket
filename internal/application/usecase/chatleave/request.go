package chatleave

import "github.com/matfa/api-gateway-websocket/internal/domain/chat"

// Request is the CHAT_LEAVE use case's strongly-typed input. The
// Socket.IO handler decodes the inbound JSON payload into this shape;
// the use case Validates it before any I/O.
//
// JSON tags use camelCase to match the cross-platform contract. The
// payload is intentionally minimal — a chatId is all the client needs
// to identify the membership being torn down (the user / device come
// from the authenticated session once auth lands).
type Request struct {
	ChatID string `json:"chatId"`
}

// Validate enforces the inbound shape. Returns chat-domain error
// sentinels so handlers / callers branch via errors.Is.
func (r Request) Validate() error {
	if r.ChatID == "" {
		return chat.ErrEmptyChatID
	}
	return nil
}
