// Package chattypingstart contains the Socket.IO event handler for
// CHAT_TYPING_START. The handler is intentionally thin — it decodes
// the inbound payload into a DTO and delegates to the use case. All
// orchestration (validate, list active users, build rooms, broadcast)
// lives in the application layer.
package chattypingstart

import (
	"context"
	"encoding/json"

	"github.com/zishang520/socket.io/v2/socket"

	chattypingstartuc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chattypingstart"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// Handler binds the application-level CHAT_TYPING_START event on
// every new socket and forwards each payload to the use case.
type Handler struct {
	uc chattypingstartuc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc chattypingstartuc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.ChatTypingStart }

// Bind installs the listener on s. Errors from the use case are
// intentionally swallowed: CHAT_TYPING_START is fire-and-forget from
// the client's perspective (no ACK), and a future observability
// phase wires structured logging here.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		req, ok := decode(args)
		if !ok {
			// Fall through into the use case with an empty DTO; its
			// own Validate() returns ErrEmptyChatID and the use case
			// silently drops the event. Matches the chatjoin handler's
			// "let the use case decide" pattern.
		}
		_ = h.uc.Handle(context.Background(), socketID, req)
	})
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the use case's Request type. Clients
// emit `socket.emit("CHAT_TYPING_START", { chatId, receiverId,
// chatType, messageType? })`.
func decode(args []any) (chattypingstartuc.Request, bool) {
	var req chattypingstartuc.Request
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
