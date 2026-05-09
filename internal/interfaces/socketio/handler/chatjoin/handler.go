// Package chatjoin contains the Socket.IO event handler for
// CHAT_JOIN. The handler is intentionally thin — it decodes the
// inbound payload into a DTO and delegates to the chat-join use case.
// All orchestration (room join, privacy gate, presence, ACK, async
// background ops) lives in the application layer.
package chatjoin

import (
	"context"
	"encoding/json"

	"github.com/zishang520/socket.io/v2/socket"

	chatjoinuc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chatjoin"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// Handler binds the application-level CHAT_JOIN event on every new
// socket and forwards each payload to the use case. Holds a single
// dependency — the use case — keeping the handler trivial.
type Handler struct {
	uc chatjoinuc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc chatjoinuc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.ChatJoin }

// Bind installs the listener on s. The handler captures the socket
// id once at bind time so the per-event closure stays minimal.
//
// Errors from the use case are intentionally swallowed in Phase 16
// (no logger yet); the use case has already emitted an Error ACK to
// the socket on every fail path it controls. Phase 17+ wires the
// structured logger here.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		req, ok := decode(args)
		if !ok {
			// Fall through into the use case with an empty DTO; its
			// own Validate() returns ErrEmptyChatID and the use case
			// emits the standard Error ACK. This keeps malformed-
			// payload handling in one place (the use case) rather
			// than splitting it between handler and service.
		}
		_ = h.uc.Handle(context.Background(), socketID, req)
	})
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the use case's Request type. Socket.IO
// clients emit `socket.emit("CHAT_JOIN", { chatId, chatType,
// receiverId })`, so args[0] is the JS object — already decoded by
// the library into a Go map / struct via JSON. We round-trip through
// json.Marshal to land it in the strongly-typed Request.
func decode(args []any) (chatjoinuc.Request, bool) {
	var req chatjoinuc.Request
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
