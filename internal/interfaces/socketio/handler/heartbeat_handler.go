package handler

import (
	"context"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/usecase/heartbeat"
	"socket-gateway-service/internal/domain/event"
)

// HeartbeatHandler binds the application-level HEARTBEAT event on every
// new socket and forwards it to the heartbeat use case. Holds a single
// dependency — the use case — keeping the handler trivial.
type HeartbeatHandler struct {
	uc *heartbeat.UseCase
}

// NewHeartbeatHandler wires the handler from its use case.
func NewHeartbeatHandler(uc *heartbeat.UseCase) *HeartbeatHandler {
	return &HeartbeatHandler{uc: uc}
}

// Event returns the event-name constant this handler binds to.
func (HeartbeatHandler) Event() string { return event.Heartbeat }

// Bind installs the listener on s. Errors from the use case are
// intentionally swallowed in Phase 4 (no logger yet); Phase 5+ wires
// them into the structured logger.
func (h *HeartbeatHandler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(_ ...any) {
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return h.uc.Handle(ctx, socketID)
		}, wskit.WithConnectionID(socketID))
	})
}
