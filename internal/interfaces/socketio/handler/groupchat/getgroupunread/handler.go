// Package getgroupunread binds the group:unread:get Socket.IO event:
// session user + 1..30 client-named groups → GMS GetGroupUnread →
// group:unread:get:ack {items}. A group the user is not an active
// member of is absent from items rather than an error, so there is no
// ACCESS_DENIED and no group:notfound — absence is the enumeration-safe
// answer for both "not a member" and "no such group". Read-only;
// originating socket only.
package getgroupunread

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	getgroupunreaduc "socket-gateway-service/internal/application/usecase/getgroupunread"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// MaxUnreadGroups is the configured cap for distinct groupIds on
// group:unread:get (config group_messaging.max_unread_groups).
type MaxUnreadGroups int

// Handler implements socketiohandler.Registrar for group:unread:get.
type Handler struct {
	sessions        socketsession.SocketSessionStore
	uc              getgroupunreaduc.UseCase
	dispatch        dispatcher.Dispatcher
	errors          domainsocketio.SocketErrorResponder
	maxUnreadGroups MaxUnreadGroups
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	uc getgroupunreaduc.UseCase,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	maxUnreadGroups MaxUnreadGroups,
) *Handler {
	return &Handler{
		sessions:        sessions,
		uc:              uc,
		dispatch:        dispatch,
		errors:          errors,
		maxUnreadGroups: maxUnreadGroups,
	}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.GetGroupUnread }

// Bind installs the listener on s. WithErrorRecovery translates a
// panic / non-nil return into INTERNAL_SERVER_ERROR.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		if session, ok := h.sessions.Get(socketID); ok && session.UserID != "" {
			_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
				return wrapped(ctx, socketID, args)
			}, wskit.WithConnectionID(socketID), wskit.WithUserID(session.UserID))
			return
		}
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return wrapped(ctx, socketID, args)
		}, wskit.WithConnectionID(socketID))
	})
}

func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("get-group-unread: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	payload, decodeOK := decode(args)
	if !decodeOK {
		slog.WarnContext(ctx, "bad request: invalid payload",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if err := payload.Validate(int(h.maxUnreadGroups)); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	result, err := h.uc.Execute(ctx, getgroupunreaduc.Command{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
		GroupIDs: payload.GroupIDs,
	})
	if err != nil {
		if errors.Is(err, port.ErrGRPCInvalidArgument) {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			return nil
		}
		return err
	}

	ack := response.Success(event.GetGroupUnreadAck, groupmessaging.ToUnreadAckData(result.Items))
	if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
		slog.Warn("get-group-unread: ack emit failed",
			"socket_id", socketID,
			"err", emitErr)
	}
	return nil
}

// decode mirrors listgroupmessages: string / []byte / default marshal.
func decode(args []any) (groupmessaging.UnreadPayload, bool) {
	var p groupmessaging.UnreadPayload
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
