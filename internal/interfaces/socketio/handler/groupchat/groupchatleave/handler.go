// Package groupchatleave binds the group:chat:leave Socket.IO event —
// the group counterpart of CHAT_LEAVE / close of group:chat:join.
// Decode {groupId} → use case. No leave ack.
package groupchatleave

import (
	"context"
	"encoding/json"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	groupchatleaveuc "socket-gateway-service/internal/application/usecase/groupchatleave"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:chat:leave.
type Handler struct {
	uc groupchatleaveuc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc groupchatleaveuc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.GroupLeave }

// Bind installs the listener on s. Malformed payloads fall through as
// an empty DTO so Validate() in the use case owns BAD_REQUEST.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			req, _ := decode(args)
			return h.uc.Handle(ctx, socketID, req)
		}, wskit.WithConnectionID(socketID))
	})
}

func decode(args []any) (groupmessaging.GroupChatLeavePayload, bool) {
	var p groupmessaging.GroupChatLeavePayload
	if len(args) == 0 || args[0] == nil {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if v == "" {
			return p, false
		}
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if len(v) == 0 {
			return p, false
		}
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
		return p, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
		return p, true
	}
}

var _ socketiohandler.Registrar = (*Handler)(nil)
