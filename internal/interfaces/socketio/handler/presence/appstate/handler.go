// Package appstate contains the Socket.IO event handler for app:state.
// The handler is intentionally thin — it decodes the inbound payload
// into the use case's Request and delegates.
package appstate

import (
	"context"
	"encoding/json"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	appstateuc "socket-gateway-service/internal/application/usecase/appstate"
	"socket-gateway-service/internal/domain/event"
)

// Handler binds the application-level app:state event on every new
// socket and forwards each payload to the use case.
type Handler struct {
	uc appstateuc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc appstateuc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.AppState }

// Bind installs the listener on s.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			req, _ := decode(args)
			// On a malformed / missing payload we still call Handle with
			// the empty Request; Validate fails and the use case emits
			// BAD_REQUEST. Keeps malformed-payload handling in one place.
			return h.uc.Handle(ctx, socketID, req)
		}, wskit.WithConnectionID(socketID))
	})
}

func decode(args []any) (appstateuc.Request, bool) {
	var req appstateuc.Request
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
