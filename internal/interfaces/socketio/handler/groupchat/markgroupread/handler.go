// Package markgroupread binds the group:read:mark Socket.IO event (read
// watermark): session user → GMS MarkGroupRead → when the mark took,
// group:read:mark:sync {groupId, lastReadMessageId, lastReadAtMs,
// deviceId} to every live session of the user (including the originator).
// deviceId is the session that produced the mark so each client can tell
// whether it was its own request. There is no separate ack. There is no
// owner, fence, or existence check, so no ACCESS_DENIED or not-found
// reply. Other group members are not pushed.
package markgroupread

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
	markgroupreaduc "socket-gateway-service/internal/application/usecase/markgroupread"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:read:mark.
type Handler struct {
	sessions socketsession.SocketSessionStore
	uc       markgroupreaduc.UseCase
	dispatch dispatcher.Dispatcher
	errors   domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its four dependencies.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	uc markgroupreaduc.UseCase,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		sessions: sessions,
		uc:       uc,
		dispatch: dispatch,
		errors:   errors,
	}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.MarkGroupRead }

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
		slog.Warn("group-read-mark: malformed session (missing userId or deviceId)",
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
	if err := payload.Validate(); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	result, err := h.uc.Execute(ctx, markgroupreaduc.Command{
		UserID:            session.UserID,
		GroupID:           payload.GroupID,
		LastReadMessageID: payload.LastReadMessageID,
	})
	if err != nil {
		if errors.Is(err, port.ErrGRPCInvalidArgument) {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			return nil
		}
		return err
	}

	// GMS echoes the stored watermark, which can differ from the
	// submission when this id was not newer. Sync only when the echo
	// equals the submission — otherwise this request moved nothing
	// and other devices already hold a newer mark. No separate ack:
	// RouteToUser includes the originator; clients use deviceId to
	// recognize their own request.
	if result.LastReadMessageID != payload.LastReadMessageID {
		return nil
	}
	data := groupmessaging.MarkReadAckData{
		GroupID:           payload.GroupID,
		LastReadMessageID: result.LastReadMessageID,
		LastReadAtMs:      result.LastReadAtMs,
		DeviceID:          session.DeviceID,
	}
	if routeErr := h.dispatch.RouteToUser(ctx, session.UserID,
		response.Success(event.MarkGroupReadSync, data)); routeErr != nil {
		slog.Error("group-read-mark: sync fanout failed (best-effort; mark is durable)",
			"group_id", payload.GroupID,
			"user_id", session.UserID,
			"err", routeErr)
	}
	return nil
}

// decode mirrors getgroupfence: string / []byte / default marshal.
func decode(args []any) (groupmessaging.MarkReadPayload, bool) {
	var p groupmessaging.MarkReadPayload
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
