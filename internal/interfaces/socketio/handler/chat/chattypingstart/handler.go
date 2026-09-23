// Package chattypingstart contains the Socket.IO event handler for
// CHAT_TYPING_START. The handler is intentionally thin — it decodes
// the inbound payload into a DTO and delegates to the use case. All
// orchestration (validate, list active users, build rooms, broadcast)
// lives in the application layer.
package chattypingstart

import (
	"context"
	"encoding/json"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	chattypingstartuc "socket-gateway-service/internal/application/usecase/chattypingstart"
	"socket-gateway-service/internal/domain/event"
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
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			req, ok := decode(args)
			if !ok {
				// Fall through into the use case with an empty DTO; its
				// own Validate() returns ErrEmptyChatID and the use case
				// silently drops the event. Matches the chatjoin handler's
				// "let the use case decide" pattern.
			}
			return h.uc.Handle(ctx, socketID, req)
		}, wskit.WithConnectionID(socketID))
	})
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the use case's Request type. Clients
// may send a plain object or JSON.stringify({ chatId, receiverId,
// chatType, messageType? }).
func decode(args []any) (chattypingstartuc.Request, bool) {
	var req chattypingstartuc.Request
	if len(args) == 0 {
		return req, false
	}
	switch v := args[0].(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &req); err != nil {
			return req, false
		}
		return req, true
	case []byte:
		if err := json.Unmarshal(v, &req); err != nil {
			return req, false
		}
		return req, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return req, false
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return req, false
		}
		return req, true
	}
}
