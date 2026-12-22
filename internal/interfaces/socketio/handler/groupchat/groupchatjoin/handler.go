// Package groupchatjoin binds the group:chat:join Socket.IO event — the
// group counterpart of CHAT_JOIN. Decode {groupId} → use case. The use
// case owns every outcome: group:notfound when the caller is not a
// member (or the group is unknown), group:members:online otherwise
// when applicable. There is no join ack.
package groupchatjoin

import (
	"context"
	"encoding/json"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	groupchatjoinuc "socket-gateway-service/internal/application/usecase/groupchatjoin"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:chat:join.
type Handler struct {
	uc groupchatjoinuc.UseCase
}

// NewHandler wires the handler from its use case.
func NewHandler(uc groupchatjoinuc.UseCase) *Handler {
	return &Handler{uc: uc}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.GroupJoin }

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

func decode(args []any) (groupmessaging.GroupChatJoinPayload, bool) {
	var p groupmessaging.GroupChatJoinPayload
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
