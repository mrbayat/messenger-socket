// Package chattypingend contains the Socket.IO event handler for
// CHAT_TYPING_END. The handler is intentionally thin — it decodes
// the inbound payload into a DTO and delegates to the use case. All
// orchestration (validate → resolve users → build rooms → broadcast)
// lives in the shared TypingBroadcaster via the application layer.
package chattypingend

import (
	"context"
	"encoding/json"

	"github.com/zishang520/socket.io/v2/socket"

	chattypingenduc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chattypingend"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// Handler binds the application-level CHAT_TYPING_END event on every
// new socket and forwards each payload to the use case.
type Handler struct {
	uc chattypingenduc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc chattypingenduc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.ChatTypingEnd }

// Bind installs the listener on s. Errors from the use case are
// intentionally swallowed: CHAT_TYPING_END is fire-and-forget from
// the client's perspective (no ACK).
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		req, ok := decode(args)
		if !ok {
			// Fall through into the use case with an empty DTO; its
			// Validate() returns ErrEmptyChatID and the use case
			// silently drops the event.
		}
		_ = h.uc.Handle(context.Background(), socketID, req)
	})
}

func decode(args []any) (chattypingenduc.Request, bool) {
	var req chattypingenduc.Request
	if len(args) == 0 {
		return req, false
	}
	raw, err := json.Marshal(args[0])
	if err != nil {
		return req, false
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return req, false
	}
	return req, true
}
