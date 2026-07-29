// Package userpresenceupdate contains the Socket.IO event handler
// for user:presence:update. The handler is intentionally thin — it
// decodes the inbound payload into the use case's Request and
// delegates. Same shape as Phase 16's chatjoin handler.
package userpresenceupdate

import (
	"context"
	"encoding/json"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	userpresenceupdateuc "socket-gateway-service/internal/application/usecase/userpresenceupdate"
	"socket-gateway-service/internal/domain/event"
)

// Handler binds the application-level user:presence:update event on
// every new socket and forwards each payload to the use case.
type Handler struct {
	uc userpresenceupdateuc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc userpresenceupdateuc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.UserPresenceUpdate }

// Bind installs the listener on s. The handler captures the socket
// id once at bind time so the per-event closure stays minimal.
//
// Errors from the use case are intentionally swallowed in Phase 17
// (no logger yet); the use case has already emitted an Error event
// to the socket on every fail path it controls.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			req, _ := decode(args)
			// On a malformed payload we still call Handle with the empty
			// Request; its Validate() returns ErrEmptyUserID and the use
			// case emits the standard error response. Keeps malformed-
			// payload handling in one place.
			return h.uc.Handle(ctx, socketID, req)
		}, wskit.WithConnectionID(socketID))
	})
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the use case's Request type. Supports
// JSON objects or JSON.stringify (string / []byte), same as chatjoin.
func decode(args []any) (userpresenceupdateuc.Request, bool) {
	var req userpresenceupdateuc.Request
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
