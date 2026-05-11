// Package chatleave contains the Socket.IO event handler for
// CHAT_LEAVE. The handler is intentionally thin — it decodes the
// inbound payload into a DTO and delegates to the chat-leave use
// case. All orchestration (room leave, active-chat deactivate) lives
// in the application layer.
package chatleave

import (
	"context"
	"encoding/json"

	"github.com/zishang520/socket.io/v2/socket"

	chatleaveuc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chatleave"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// Handler binds the application-level CHAT_LEAVE event on every new
// socket and forwards each payload to the use case.
type Handler struct {
	uc chatleaveuc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc chatleaveuc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.ChatLeave }

// Bind installs the listener on s. The handler captures the socket id
// once at bind time so the per-event closure stays minimal.
//
// Errors from the use case are intentionally swallowed: CHAT_LEAVE is
// fire-and-forget from the client's perspective (no ACK), and the use
// case's own background scheduling absorbs Redis failures. A future
// observability phase wires structured logging here.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		req, ok := decode(args)
		if !ok {
			// Fall through into the use case with an empty DTO; its
			// own Validate() returns ErrEmptyChatID and the use case
			// returns it. Matches the chatjoin handler's "let the
			// use case decide" pattern.
		}
		_ = h.uc.Handle(context.Background(), socketID, req)
	})
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the use case's Request type. Clients
// emit `socket.emit("CHAT_LEAVE", { chatId })` — args[0] is the JS
// object already decoded by the library; round-trip through json so
// it lands strongly-typed in Request.
func decode(args []any) (chatleaveuc.Request, bool) {
	var req chatleaveuc.Request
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
