// Package chatleave contains the Socket.IO event handler for
// CHAT_LEAVE. The handler is intentionally thin — it decodes the
// inbound payload into a DTO and delegates to the chat-leave use
// case. All orchestration (room leave, active-chat deactivate) lives
// in the application layer.
package chatleave

import (
	"context"
	"encoding/json"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	chatleaveuc "socket-gateway-service/internal/application/usecase/chatleave"
	"socket-gateway-service/internal/domain/event"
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
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			req, ok := decode(args)
			if !ok {
				// Fall through into the use case with an empty DTO; its
				// own Validate() returns ErrEmptyChatID and the use case
				// returns it. Matches the chatjoin handler's "let the
				// use case decide" pattern.
			}
			return h.uc.Handle(ctx, socketID, req)
		}, wskit.WithConnectionID(socketID))
	})
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the use case's Request type.
//
// Clients may send a plain object or JSON.stringify({ ... }). When
// args[0] is string ([]byte or string), json.Unmarshal into Request;
// otherwise round-trip through json.Marshal (JS object as map tree).
func decode(args []any) (chatleaveuc.Request, bool) {
	var req chatleaveuc.Request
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
